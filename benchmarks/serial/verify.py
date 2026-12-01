"""两种生产者共用的隔离环境准备、持久化设置检查及逐行对账。"""
import hashlib
from collections import Counter

import pika

from fixture import EXCHANGE, queue_name
from producer import mysql_connection, publish, rabbit_connection

QUORUM = {"x-queue-type": "quorum", "x-quorum-initial-group-size": 1,
          "x-single-active-consumer": True, "x-max-length": 10000,
          "x-max-length-bytes": 128 << 20, "x-overflow": "reject-publish"}

TABLES = {
    "wp3_unit": ("id, manifest_id, plan_digest", lambda c, b: (
        c["execution_unit_id"], c["manifest_id"], c["plan_digest"])),
    "wp3_attempt": ("id, unit_id, attempt_no, executor_id, session_epoch", lambda c, b: (
        c["attempt_id"], c["execution_unit_id"], 1, c["executor_id"], c["executor_session_epoch"])),
    "wp3_command": ("message_id, attempt_id, command_kind, envelope", lambda c, b: (
        c["message_id"], c["attempt_id"], c["command_kind"], b)),
}


def settings():
    with mysql_connection() as db, db.cursor() as cur:
        cur.execute("SELECT @@version, @@innodb_flush_log_at_trx_commit, @@log_bin, @@sync_binlog,"
                    " @@transaction_isolation, @@autocommit")
        values = cur.fetchone()
        cur.execute("SELECT table_name, ENGINE FROM information_schema.tables WHERE table_schema=DATABASE()"
                    " AND table_name IN ('wp3_unit', 'wp3_attempt', 'wp3_command')")
        engines = dict(cur.fetchall())
        if values[1:] != (1, 1, 1, "REPEATABLE-READ", 1) or engines != dict.fromkeys(TABLES, "InnoDB"):
            raise ValueError(f"unexpected MySQL settings: {values}, {engines}")
    with rabbit_connection() as conn:
        version = conn._impl.server_properties["version"]
    return dict(zip(("mysql", "innodb_flush_log_at_trx_commit", "log_bin", "sync_binlog",
                     "transaction_isolation", "autocommit"), values), engines=engines, rabbitmq=version)


def prepare(rows):
    counts = Counter(command["executor_id"] for command, _ in rows)
    if any(n > 10000 for n in counts.values()):
        raise ValueError("fixture exceeds queue length limit")
    with mysql_connection() as conn, conn.cursor() as cur:
        # 三个专用表只由隔离矩阵入口重置，删除顺序遵守外键。
        for table in reversed(TABLES):
            cur.execute(f"DELETE FROM {table}")
        for table in TABLES:
            cur.execute(f"SELECT COUNT(*) FROM {table}")
            if cur.fetchone()[0]:
                raise ValueError(f"{table} is not empty")
    with rabbit_connection() as conn:
        channel = conn.channel()
        channel.exchange_declare(EXCHANGE, "direct", durable=True)
        for key in sorted(counts):
            name = queue_name(key)
            declare = channel.queue_declare(name, durable=True, arguments=QUORUM)
            if declare.method.message_count or declare.method.consumer_count:
                raise ValueError(f"queue {name} is not empty or is in use")
            channel.queue_bind(name, EXCHANGE, key)


def check_return():
    with rabbit_connection() as conn:
        channel = conn.channel()
        channel.confirm_delivery()
        try:
            publish(conn, channel, "wp3-unbound", "wp3-return-check", b"{}")
        except pika.exceptions.UnroutableError as error:
            if len(error.messages) == 1 and error.messages[0].properties.message_id == "wp3-return-check":
                return "pika mandatory Return matched wp3-return-check"
            raise
        raise ValueError("unroutable message was accepted as routed")


def verify(rows):
    expected = {c["message_id"]: (c["executor_id"], body) for c, body in rows}
    result = {"rows": {}, "ready": {}, "consumed": 0, "duplicate_business_ids": 0,
              "duplicate_message_ids": 0, "missing_messages": 0, "extra_messages": 0,
              "message_mismatches": 0, "missing_db_rows": 0, "extra_db_rows": 0, "db_mismatches": 0}
    with mysql_connection() as db, db.cursor() as cur:
        for table, (columns, values) in TABLES.items():
            cur.execute(f"SELECT {columns} FROM {table}")
            records = cur.fetchall()
            actual = {record[0]: record for record in records}
            wanted = {record[0]: record for c, body in rows if (record := values(c, body))}
            result["rows"][table] = len(records)
            result["duplicate_business_ids"] += len(records) - len(actual)
            result["missing_db_rows"] += len(wanted.keys() - actual.keys())
            result["extra_db_rows"] += len(actual.keys() - wanted.keys())
            result["db_mismatches"] += sum(actual[key] != wanted[key] for key in actual.keys() & wanted.keys())
    seen = set()
    actual_hash = hashlib.sha256()
    with rabbit_connection() as conn:
        channel = conn.channel()
        for key in sorted({key for key, _ in expected.values()}):
            name = queue_name(key)
            result["ready"][key] = channel.queue_declare(name, passive=True).method.message_count
            deliveries = channel.consume(name, auto_ack=False, inactivity_timeout=5)
            for _ in range(result["ready"][key]):
                delivery, prop, body = next(deliveries)
                if delivery is None:
                    raise TimeoutError(f"missing delivery on {name}")
                message_id = prop.message_id
                result["consumed"] += 1
                result["duplicate_message_ids"] += message_id in seen
                seen.add(message_id)
                result["extra_messages"] += message_id not in expected
                if (expected.get(message_id) != (key, body) or delivery.routing_key != key or
                        delivery.exchange != EXCHANGE or prop.delivery_mode != 2 or
                        prop.content_type != "application/json" or delivery.redelivered):
                    result["message_mismatches"] += 1
                actual_hash.update(body + b"\n")
                channel.basic_ack(delivery.delivery_tag)
            channel.cancel()
            if channel.queue_declare(name, passive=True).method.message_count:
                raise ValueError(f"queue not empty after verification: {name}")
    result["missing_messages"] = len(expected.keys() - seen)
    result["received_sha256_by_queue"] = actual_hash.hexdigest()
    keys = [k for k in result if k.startswith(("missing_", "extra_", "duplicate_")) or k.endswith("mismatches")]
    result["ok"] = (all(result[k] == 0 for k in keys) and result["consumed"] == len(rows) and
                    sum(result["ready"].values()) == len(rows) and len(expected) == len(rows))
    return result
