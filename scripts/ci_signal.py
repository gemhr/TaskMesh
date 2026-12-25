#!/usr/local/bin/python3
"""受控合成信号测试。只加载内容寻址的整数增益配置，禁止动态代码。"""
import hashlib
import json
from pathlib import Path
import re
import sys


def execute(root, digest, cases):
    if not re.fullmatch("[0-9a-f]{64}", digest) or not 1 <= len(cases) <= 100:
        raise ValueError("invalid input")
    with (root / (digest + ".json")).open("rb") as stream:
        raw = stream.read(1025)
    if len(raw) > 1024 or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("build mismatch")
    config = json.loads(raw)
    if set(config) != {"rx", "tx"} or any(type(v) is not int or abs(v) > 99 for v in config.values()):
        raise ValueError("initialization failed")
    outcomes, errors = [], []
    for name in cases:
        match = re.fullmatch(r"(rx|tx)/(gain|offset)/([0-9]{1,2})", name)
        if not match:
            raise ValueError("unknown signal vector")
        channel, function, value = match.groups()
        sample = int(value)
        actual = sample * config[channel] if function == "gain" else sample + config[channel]
        expected = sample * 2 if function == "gain" else sample + 2
        errors.append(actual - expected)
        outcomes.append("PASS" if actual == expected else "FAIL")
    config.clear()
    return outcomes, {"Build": digest, "Delta": errors, "Cleaned": True}


if __name__ == "__main__":
    results, evidence = execute(Path(__file__).resolve().parent, sys.argv[1], sys.argv[2:])
    Path("ci-signal.json").write_text(json.dumps(evidence))
    Path("case-results.json").write_text(json.dumps(results))
