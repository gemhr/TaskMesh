"""生成固定种子、逐行规范化的模型 A 子集输入。"""
import argparse
import hashlib
import json
import random
from pathlib import Path

SEED = 20261202
VERSION = "wp3-a-v1"
SIZES = (768, 1024, 1280)
EXCHANGE = "taskmesh.execution.v1"


def queue_name(key):
    return f"taskmesh.executor.{key}.commands.v1"


def canonical(data):
    return json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def generate(count, path):
    randomizer = random.Random(SEED)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="ascii", newline="\n") as file:
        for n in range(1, count + 1):
            token = randomizer.getrandbits(128).to_bytes(16, "big")
            record = {
                "protocol_version": 1,
                "command_kind": "execute",
                "message_id": f"m{n:07d}",
                "execution_unit_id": f"u{n:07d}",
                "attempt_id": f"a{n:07d}",
                "executor_id": f"wp3-{(n - 1) % 16:02d}",
                "executor_session_epoch": 1,
                "manifest_id": "wp3-a-v1-manifest",
                "plan_ref": f"mock://wp3/{n:07d}",
                "plan_digest": hashlib.sha256(token).hexdigest(),
                "mock_args": "",
            }
            size = SIZES[randomizer.randrange(len(SIZES))]
            record["mock_args"] = "x" * (size - len(canonical(record)))
            body = canonical(record)
            file.write(canonical({"body": body}) + "\n")


def load(path):
    with path.open(encoding="ascii") as file:
        messages = [json.loads(line)["body"].encode("ascii") for line in file]
    return [(json.loads(body), body) for body in messages]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("count", type=int, choices=(100, 1000, 10000, 105000))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    generate(args.count, args.output)
