"""WP3 的单线程、单在途 Python 生产者。"""
import argparse
import contextlib
import json
import os
import re
from pathlib import Path
from time import perf_counter_ns, time_ns

import pika
import pymysql

from fixture import EXCHANGE, load


def mysql_connection():
    host, port = os.environ["TASKMESH_MYSQL_ADDR"].rsplit(":", 1)
    return pymysql.connect(
        host=host, port=int(port), user=os.environ["TASKMESH_MYSQL_USER"],
        password=os.environ["TASKMESH_MYSQL_PASSWORD"], database=os.environ["TASKMESH_MYSQL_DATABASE"],
        autocommit=True, charset="utf8mb4", connect_timeout=3, read_timeout=3, write_timeout=3,
    )


def rabbit_connection():
    host, port = os.environ["TASKMESH_AMQP_ADDR"].rsplit(":", 1)
    return pika.BlockingConnection(pika.ConnectionParameters(
        host=host, port=int(port), credentials=pika.PlainCredentials(
            os.environ["TASKMESH_AMQP_USER"], os.environ["TASKMESH_AMQP_PASSWORD"]),
        heartbeat=5, socket_timeout=5, stack_timeout=5, blocked_connection_timeout=5,
    ))


def sql_statements():
    path = Path(__file__).resolve().parents[2] / "sql/mysql/serial.sql"
    return {
        name: statement.strip().replace("?", "%s")
        for name, statement in re.findall(r"-- name: (\w+) :exec\s+([^;]+);", path.read_text(encoding="utf-8"))
    }


def publish(connection, channel, key, message_id, body):
    def expire():
        raise TimeoutError("publisher confirmation deadline exceeded")

    # pika 1.4.4 的公开 BlockingConnection timer 会等阻塞调用退出后才派发。
    # 注册底层 IOLoop timer，让同步 flush 的 process_timeouts 可以直接中止本轮。
    deadline = perf_counter_ns() + 5_000_000_000
    loop = connection._impl.ioloop
    timer = loop.call_later(5, expire)
    try:
        channel.basic_publish(EXCHANGE, key, body, mandatory=True, properties=pika.BasicProperties(
            message_id=message_id, content_type="application/json", delivery_mode=2))
        if perf_counter_ns() >= deadline:
            expire()
    finally:
        loop.remove_timeout(timer)


def session_counters(cursor):
    cursor.execute("SHOW SESSION STATUS WHERE Variable_name IN ('Com_begin','Com_insert','Com_commit',"
                   " 'Com_stmt_prepare','Com_stmt_execute','Com_stmt_close')")
    counters = {name: int(value) for name, value in cursor.fetchall()}
    if len(counters) != 6:
        raise ValueError("incomplete MySQL session counters")
    return counters


def produce(input_path, result):
    rows = load(input_path)
    result["input"] = len(rows)
    sql = sql_statements()
    with contextlib.ExitStack() as stack:
        db = stack.enter_context(mysql_connection())
        cur = stack.enter_context(db.cursor())
        mq = stack.enter_context(rabbit_connection())
        channel = mq.channel()
        channel.confirm_delivery()
        before = session_counters(cur)
        result["begin_unix_ns"] = time_ns()
        start = perf_counter_ns()
        try:
            for command, body in rows:
                result["failed_id"] = command["execution_unit_id"]
                db_start = perf_counter_ns()
                try:
                    db.begin()
                    for name, values in (
                        ("InsertBenchUnit", (command["execution_unit_id"], command["manifest_id"], command["plan_digest"])),
                        ("InsertBenchAttempt", (command["attempt_id"], command["execution_unit_id"], 1,
                                                command["executor_id"], command["executor_session_epoch"])),
                        ("InsertBenchCommand", (command["message_id"], command["attempt_id"], command["command_kind"], body)),
                    ):
                        result["insert_sql_attempts"] += 1
                        cur.execute(sql[name], values)
                    db.commit()
                finally:
                    result["db_samples_ns"].append(perf_counter_ns() - db_start)
                result["commits"] += 1
                result["last_commit_ns"] = perf_counter_ns() - start
                result["failed_id"] = command["message_id"]
                mq_start = perf_counter_ns()
                result["attempts"] += 1
                try:
                    publish(mq, channel, command["executor_id"], command["message_id"], body)
                except (pika.exceptions.NackError, pika.exceptions.UnroutableError) as error:
                    result["nack"] += isinstance(error, pika.exceptions.NackError)
                    if error.messages and all(msg.properties.message_id == command["message_id"] for msg in error.messages):
                        result["return"] += 1
                    elif error.messages or isinstance(error, pika.exceptions.UnroutableError):
                        result["unknown"] += 1
                    raise
                except (TimeoutError, pika.exceptions.ConnectionBlockedTimeout):
                    result["timeout"] += 1
                    result["unknown"] += 1
                    raise
                except (OSError, pika.exceptions.AMQPError):
                    result["connection_errors"] += 1
                    result["unknown"] += 1
                    raise
                finally:
                    result["mq_samples_ns"].append(perf_counter_ns() - mq_start)
                result["confirmed"] += 1
                del result["failed_id"]
        finally:
            result["wall_ns"] = perf_counter_ns() - start
            result["end_unix_ns"] = time_ns()
        after = session_counters(cur)
        result["mysql_session_delta"] = {key: value - before[key] for key, value in after.items()}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = dict.fromkeys(("input", "insert_sql_attempts", "commits", "attempts", "confirmed", "nack", "return",
                            "timeout", "unknown", "connection_errors", "wall_ns"), 0)
    result.update(status="FAILED", db_samples_ns=[], mq_samples_ns=[])
    try:
        produce(args.input, result)
        result["status"] = "PRODUCED"
    except Exception as error:
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        result["db_ns"] = sum(result["db_samples_ns"])
        result["mq_ns"] = sum(result["mq_samples_ns"])
        args.output.write_text(json.dumps(result), encoding="utf-8")
    raise SystemExit(result["status"] != "PRODUCED")


if __name__ == "__main__":
    main()
