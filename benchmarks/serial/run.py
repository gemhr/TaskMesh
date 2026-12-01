"""从隔离 Compose 项目串行启动生产者并采集共同证据。"""
import argparse
from collections import Counter
from importlib.metadata import version
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
from threading import Event, Thread
from time import time_ns

import psutil

from fixture import SEED, VERSION, generate, load
from verify import check_return, prepare, settings, verify


def write(path, data):
    path.write_text(json.dumps(data, ensure_ascii=True, indent=2) + "\n", encoding="utf-8")


def docker_samples(ids, stop, samples):
    while not stop.is_set():
        start = time_ns()
        try:
            output = subprocess.check_output(["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids],
                                             text=True, stderr=subprocess.STDOUT, timeout=10)
            samples.append({"start_unix_ns": start, "end_unix_ns": time_ns(),
                            "containers": [json.loads(line) for line in output.splitlines() if line.strip()]})
        except (subprocess.SubprocessError, ValueError) as error:
            samples.append({"start_unix_ns": start, "end_unix_ns": time_ns(), "error": str(error)})
        stop.wait(0.2)


def measure(command, directory, ids):
    stop = Event()
    containers = []
    producer = []
    sampler = Thread(target=docker_samples, args=(ids, stop, containers))
    sampler.start()
    try:
        with (directory / "producer.log").open("w", encoding="utf-8") as log:
            with subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT) as child:
                proc = psutil.Process(child.pid)
                deadline = time_ns() + 1_200 * 10**9
                while child.poll() is None:
                    try:
                        processes = [proc, *proc.children(recursive=True)]
                        cpu_seconds, rss_bytes, pids = 0.0, 0, []
                        for member in processes:
                            try:
                                cpu = member.cpu_times()
                                rss = member.memory_info().rss
                            except psutil.NoSuchProcess:
                                continue
                            cpu_seconds += cpu.user + cpu.system
                            rss_bytes += rss
                            pids.append(member.pid)
                        producer.append({"unix_ns": time_ns(), "cpu_seconds": cpu_seconds,
                                         "rss_bytes": rss_bytes, "pids": pids})
                    except psutil.NoSuchProcess:
                        break
                    if time_ns() >= deadline:
                        child.kill()
                        log.write("\nProducer deadline exceeded\n")
                        break
                    stop.wait(0.1)
                exit_code = child.wait()
    finally:
        stop.set()
        sampler.join()
        write(directory / "resources.json", {"producer": producer, "containers": containers})
    return exit_code


def require_isolation(project, ids):
    if not re.fullmatch(r"taskmesh-wp3-[0-9a-f]{12}", project):
        raise ValueError("use the isolated benchmark-wp3.ps1 entry point")
    containers = json.loads(subprocess.check_output(["docker", "inspect", *ids], text=True))
    services = {
        "mysql": ("3306/tcp", "TASKMESH_MYSQL_ADDR"),
        "rabbitmq": ("5672/tcp", "TASKMESH_AMQP_ADDR"),
    }
    for container in containers:
        labels = container["Config"]["Labels"]
        if labels.get("com.docker.compose.project") != project:
            raise ValueError("benchmark container belongs to another Compose project")
        port, variable = services.pop(labels["com.docker.compose.service"])
        mapping = container["NetworkSettings"]["Ports"][port]
        if len(mapping) != 1 or mapping[0]["HostIp"] != "127.0.0.1" or (
                os.environ.get(variable) != "127.0.0.1:" + mapping[0]["HostPort"]):
            raise ValueError(f"{variable} does not refer to the isolated container")
    if services or os.environ.get("TASKMESH_MYSQL_DATABASE") != "taskmesh":
        raise ValueError("isolated MySQL and RabbitMQ are required")


def run_matrix(output, go_exe, ids, pilot, verification):
    require_isolation(output.name, ids)
    output.mkdir(parents=True, exist_ok=False)
    bare = settings()
    write(output / "environment.json", {
        "contract": VERSION, "seed": SEED, "platform": platform.platform(),
        "processor": platform.processor(), "logical_cpus": psutil.cpu_count(),
        "memory_bytes": psutil.virtual_memory().total, "host_before_cpu_percent": psutil.cpu_percent(interval=0.25),
        "host_before_available_bytes": psutil.virtual_memory().available,
        "python": sys.version, "python_packages": {k: version(k) for k in ("PyMySQL", "pika", "psutil")},
        "go": subprocess.check_output(["go", "version"], text=True).strip(),
        "git_head": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "git_status": subprocess.check_output(["git", "status", "--short", "--untracked-files=all"], text=True).splitlines(),
        "docker": subprocess.check_output(["docker", "info", "--format", "{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}"], text=True).strip(),
        "containers": subprocess.check_output(["docker", "inspect", "--format",
            "{{.Name}} {{.Config.Image}} cpus={{.HostConfig.NanoCpus}} memory={{.HostConfig.Memory}}", *ids],
            text=True).splitlines(),
        "network": "Windows loopback published ports -> Docker Desktop Linux bridge",
        "resource_scope": "producer process tree including the Windows virtualenv launcher",
        "producer_sample_interval_seconds": 0.1,
        "mysql_address": os.environ["TASKMESH_MYSQL_ADDR"], "amqp_address": os.environ["TASKMESH_AMQP_ADDR"],
        "settings": bare,
    })
    plan = [(100, "python"), (100, "go")]
    if verification:
        plan.extend(((1000, "python"), (1000, "go")))
    elif not pilot:
        for size in (1000, 10000):
            for languages in (("python", "go"), ("go", "python"), ("python", "go")):
                plan.extend((size, name) for name in languages)
    fixtures = {}
    first = True
    for sequence, (size, language) in enumerate(plan, 1):
        if size not in fixtures:
            path = output / f"input-{size}.jsonl"
            generate(size, path)
            rows = load(path)
            fixtures[size] = path, rows, hashlib.sha256(path.read_bytes()).hexdigest()
        path, rows, digest = fixtures[size]
        directory = output / f"{sequence:02d}-{size}-{language}"
        directory.mkdir()
        metadata = {"size": size, "language": language, "warmup": size == 100, "fixture_sha256": digest,
                    "message_size_bytes": dict(Counter(len(body) for _, body in rows))}
        write(directory / "round.json", dict(metadata, status="STARTED"))
        try:
            if settings() != bare:
                raise ValueError("infrastructure settings changed between rounds")
            prepare(rows)
            if first:
                (output / "mandatory-return.txt").write_text(check_return() + "\n", encoding="utf-8")
                first = False
            raw = directory / "producer.json"
            command = ([sys.executable, str(Path(__file__).with_name("producer.py"))] if language == "python" else [str(go_exe)])
            command += [str(path), str(raw)]
            metadata["command"] = command
            exit_code = measure(command, directory, ids)
            result = json.loads(raw.read_text(encoding="utf-8")) if raw.exists() else {}
            audit = verify(rows)
            write(directory / "verification.json", audit)
            counters = result.get("mysql_session_delta") or {}
            passed = (counters.get("Com_begin") == counters.get("Com_commit") == size and
                      counters.get("Com_insert") == 3 * size and exit_code == 0 and result["input"] == result["commits"] == result["attempts"] ==
                      result["confirmed"] == size and result["insert_sql_attempts"] == 3 * size and audit["ok"])
            metadata.update(status="PASS" if passed else "FAILED", exit_code=exit_code,
                            committed_logical_rows=3 * result.get("commits", 0),
                            failure_records=result.get("input", size) - result.get("confirmed", 0),
                            effective_per_second=result["confirmed"] * 1e9 / result["wall_ns"]
                            if result.get("wall_ns") else None)
            write(directory / "round.json", metadata)
            print(f"{directory.name} {metadata['status']} {metadata['effective_per_second']} units/s", flush=True)
            if not passed:
                raise ValueError(f"round failed: {directory}")
        except Exception as error:
            write(directory / "round.json", dict(metadata, status="FAILED", error=str(error)))
            raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("go_executable", type=Path)
    parser.add_argument("containers", nargs=2)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--pilot", action="store_true")
    mode.add_argument("--verification", action="store_true")
    args = parser.parse_args()
    run_matrix(args.output.resolve(), args.go_executable.resolve(), args.containers, args.pilot, args.verification)
