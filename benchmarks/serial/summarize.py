"""汇总通过完整性校验的正式轮次，保留异常轮次在原始目录中。"""
import argparse
import json
import math
import re
from pathlib import Path
from statistics import median


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def pctl(values, quantile):
    return sorted(values)[math.ceil(len(values) * quantile) - 1] / 1e6


def memory_mib(text):
    quantity, unit = re.fullmatch(r"([0-9.]+)\s*(B|KiB|MiB|GiB)", text.split("/")[0].strip()).groups()
    return float(quantity) * {"B": 2**-20, "KiB": 2**-10, "MiB": 1, "GiB": 1024}[unit]


def summarize(path):
    results = []
    for directory in sorted(p for p in path.iterdir() if p.is_dir()):
        row = read(directory / "round.json")
        if row["status"] != "PASS" or row["warmup"]:
            continue
        raw = read(directory / "producer.json")
        resources = read(directory / "resources.json")
        begin, end = raw["begin_unix_ns"], raw["end_unix_ns"]
        samples = [p for p in resources["producer"] if begin <= p["unix_ns"] <= end]
        observed_cpu = samples[-1]["cpu_seconds"] - samples[0]["cpu_seconds"] if len(samples) > 1 else None
        result = {
            "round": directory.name, "language": row["language"], "size": row["size"],
            "effective_per_second": row["effective_per_second"],
            "wall_seconds": raw["wall_ns"] / 1e9, "db_seconds": raw["db_ns"] / 1e9,
            "mq_seconds": raw["mq_ns"] / 1e9,
            "unattributed_seconds": (raw["wall_ns"] - raw["db_ns"] - raw["mq_ns"]) / 1e9,
            "db_p50_ms": pctl(raw["db_samples_ns"], 0.5), "db_p95_ms": pctl(raw["db_samples_ns"], 0.95),
            "mq_p50_ms": pctl(raw["mq_samples_ns"], 0.5), "mq_p95_ms": pctl(raw["mq_samples_ns"], 0.95),
            "producer_observed_cpu_seconds": observed_cpu,
            "producer_cpu_percent_of_one_core": observed_cpu * 1e11 / (samples[-1]["unix_ns"] - samples[0]["unix_ns"])
            if observed_cpu is not None else None,
            "producer_max_observed_rss_mib": max((p["rss_bytes"] / 2**20 for p in samples), default=None),
            "producer_samples": len(samples), "containers": {},
        }
        for service in ("mysql", "rabbitmq"):
            observed = [container for sample in resources["containers"]
                        if sample["start_unix_ns"] <= end and sample["end_unix_ns"] >= begin
                        for container in sample.get("containers", []) if container["Name"].endswith(f"-{service}-1")]
            if observed:
                result["containers"][service] = {
                    "cpu_percent_median": median(float(c["CPUPerc"].rstrip("%")) for c in observed),
                    "max_observed_memory_mib": max(memory_mib(c["MemUsage"]) for c in observed),
                    "samples": len(observed),
                }
        results.append(result)
    groups = []
    for size, language in sorted({(r["size"], r["language"]) for r in results}):
        rows = [r for r in results if r["size"] == size and r["language"] == language]
        keys = ("effective_per_second", "wall_seconds", "db_seconds", "mq_seconds", "unattributed_seconds")
        groups.append({"size": size, "language": language, "rounds": len(rows),
                       **{key: {"median": median(r[key] for r in rows), "min": min(r[key] for r in rows),
                                "max": max(r[key] for r in rows)} for key in keys}})
    return {"rounds": results, "groups": groups}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(args.directory), indent=2))
