#!/usr/bin/env python3
"""Record independent Release benchmark runs; run from any directory."""

import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import platform
import queue
import re
import secrets
import signal
import sqlite3
import plistlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = ROOT / "benchmarks/results/baseline"
PREFIX = "SPOOL_BENCH "
RUST_TESTS = (
    "benchmark_single_message_commits",
    "benchmark_transactional_publishing",
    "benchmark_publish_payload_sizes",
    "benchmark_receive_batch_and_settlement",
    "benchmark_receive_with_large_backlog",
    "benchmark_actor_publish_concurrency",
    "benchmark_actor_mixed_workload",
    "benchmark_http_publish_authentication",
    "benchmark_http_rate_limit_saturation",
)


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def system_info(dotnet):
    os_name = platform.system()
    file_system = None
    if os_name == "Darwin":
        cpu = command("sysctl", "-n", "machdep.cpu.brand_string")
        memory = int(command("sysctl", "-n", "hw.memsize"))
        os_version = command("sw_vers", "-productVersion")
        disk = command("df", "-P", os.getenv("TMPDIR", "/tmp")).splitlines()[-1].split()[0]
        info = plistlib.loads(subprocess.check_output(("diskutil", "info", "-plist", disk)))
        file_system = info.get("FilesystemType")
    else:
        cpuinfo = Path("/proc/cpuinfo").read_text()
        cpu = next((line.partition(":")[2].strip() for line in cpuinfo.splitlines() if line.startswith("model name")), platform.machine())
        memory = int(Path("/proc/meminfo").read_text().splitlines()[0].split()[1]) * 1024
        os_version = platform.release()
        file_system = command("stat", "-f", "-c", "%T", os.getenv("TMPDIR", "/tmp"))
    return {
        "measuredAtUtc": datetime.now(timezone.utc).isoformat(),
        "gitCommit": command("git", "rev-parse", "HEAD"),
        "hardware": {"cpu": cpu, "logicalCpuCount": os.cpu_count(), "ramBytes": memory},
        "os": {"name": os_name, "version": os_version, "architecture": platform.machine()},
        "rust": command("rustc", "--version"),
        "dotnet": command(dotnet, "--version"),
        "temporaryFilesystem": file_system,
        "build": "release",
        "tokio": "current_thread",
        "journalMode": "wal",
        "synchronous": "full",
        "checkpoint": "SQLite automatic default",
    }


def save(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    temporary.replace(path)


def rust_runs(args, environment):
    for repetition in range(1, args.runs + 1):
        destination = args.output / f"rust-run-{repetition}.json"
        record = {"run": repetition, "environment": environment, "completed": False, "results": []}
        for workload in args.test or RUST_TESTS:
            invocation = ["cargo", "test", "--release", "--locked", workload,
                          "--", "--ignored", "--nocapture", "--test-threads=1"]
            print(f"Rust run {repetition}: {workload}", flush=True)
            with subprocess.Popen(invocation, cwd=ROOT, stdout=subprocess.PIPE, text=True) as proc:
                for line in proc.stdout:
                    if PREFIX in line:
                        result = json.loads(line.partition(PREFIX)[2])
                        record["results"].append(result)
                        save(destination, record)
                        print(f"  {result['scenario']} {result['configuration']}", flush=True)
                    elif line.strip():
                        print(line.rstrip(), flush=True)
                if proc.wait() != 0:
                    raise subprocess.CalledProcessError(proc.returncode, invocation)
        record["completed"] = True
        save(destination, record)


SDK_PROJECT = ROOT / "sdk/dotnet/Spool.Client.Benchmarks"
SDK_DLL = SDK_PROJECT / "bin/Release/net10.0/Spool.Client.Benchmarks.dll"
SDK_WORKLOADS = (
    ("SDK-A", 1, 1, 1, 1024),
    ("SDK-B", 1, 1, 16, 1024),
    ("SDK-C", 4, 2, 16, 1024),
    ("SDK-D", 4, 2, 16, 65_536),
)
HTTP_PATH = "/v1/namespaces/benchmark/publish"
JSON_CLIENT = build_opener(ProxyHandler({}))


def clean_environment():
    return {key: value for key, value in os.environ.items()
            if not key.startswith(("SPOOL_", "OTEL_"))}


@contextmanager
def running(invocation, environment):
    proc = subprocess.Popen(invocation, cwd=ROOT, env=environment, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, text=True, start_new_session=True)
    messages = queue.Queue()

    def read_lines():
        for line in proc.stdout:
            messages.put(line.rstrip())
        messages.put(None)

    thread = threading.Thread(target=read_lines, daemon=True)
    thread.start()
    try:
        yield proc, messages
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        thread.join(timeout=5)
        proc.stdout.close()


def next_line(messages, deadline, name):
    try:
        line = messages.get(timeout=max(0, deadline - time.monotonic()))
    except queue.Empty:
        raise RuntimeError(f"{name} timed out.") from None
    if line is None:
        raise RuntimeError(f"{name} exited before its expected output.")
    return line


def line_with(messages, search, name):
    deadline = time.monotonic() + 20
    while True:
        if match := search.search(next_line(messages, deadline, name)):
            return match.group(1)


def stop(process, name):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
    if process.wait(timeout=20) != 0:
        raise RuntimeError(f"{name} failed to shut down cleanly.")


def broker_address(messages):
    address = line_with(messages, re.compile(r"broker listening.*?(127\.0\.0\.1:\d+)"), "Broker")
    return "http://" + address


def post(address, path, token, body):
    request = Request(address + path, data=json.dumps(body).encode(),
                      headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"})
    try:
        with JSON_CLIENT.open(request, timeout=10) as response:
            if response.status != 201:
                raise RuntimeError(f"Unexpected setup status {response.status}.")
            return json.load(response)
    except HTTPError as error:
        raise RuntimeError(f"Setup request failed with HTTP {error.code}.") from None


def database_sizes(database):
    return {
        "sqliteBytes": database.stat().st_size if database.exists() else 0,
        "walBytes": wal.stat().st_size if (wal := Path(str(database) + "-wal")).exists() else 0,
    }


def snapshot(database):
    with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=5)) as connection:
        values = connection.execute("""
            SELECT (SELECT count(*) FROM messages), count(*) FILTER (WHERE state = 'available'),
                count(*) FILTER (WHERE state = 'leased'), count(*) FILTER (WHERE state = 'completed'),
                count(*) FILTER (WHERE state = 'dead_lettered') FROM deliveries
        """).fetchone()
    return dict(zip(("messages", "available", "leased", "completed", "deadLettered"), values)) | database_sizes(database)


class Samples:
    def __init__(self, pid, database):
        self.pid = pid
        self.database = database
        self.origin = time.monotonic()
        self.phase = "setup"
        self.rows = []
        self.stopped = threading.Event()

    def sample(self):
        output = subprocess.run(("ps", "-p", str(self.pid), "-o", "%cpu=,rss="),
                                capture_output=True, text=True, check=True).stdout.split()
        cpu, rss = output
        self.rows.append({"seconds": time.monotonic() - self.origin, "phase": self.phase,
                          "cpuPercent": float(cpu), "rssKiB": int(rss)} | database_sizes(self.database))

    def run(self):
        while not self.stopped.wait(1):
            try:
                self.sample()
            except (OSError, ValueError, subprocess.CalledProcessError) as error:
                self.error = type(error).__name__
                break

    @contextmanager
    def capture(self):
        self.error = None
        self.sample()
        thread = threading.Thread(target=self.run, daemon=True)
        thread.start()
        try:
            yield self
        finally:
            self.stopped.set()
            thread.join(timeout=5)
            self.sample()
        if self.error:
            raise RuntimeError(f"Broker process sampling failed ({self.error}).")


def sdk_workload(args, address, credentials, samples, database, workload):
    label, producers, consumers, batch, payload, settlement = workload
    invocation = [args.dotnet, str(SDK_DLL), "--address", address, "--producers", str(producers),
                  "--consumers", str(consumers), "--batch", str(batch), "--payload-bytes", str(payload),
                  "--seconds", str(args.seconds), "--settlement-mode", settlement]
    environment = clean_environment() | {
        "SPOOL_BENCH_PRODUCER_API_KEY": credentials[0], "SPOOL_BENCH_CONSUMER_API_KEY": credentials[1],
    }
    snapshots = {}
    with running(invocation, environment) as (process, lines):
        deadline = time.monotonic() + args.seconds + 75
        while True:
            line = next_line(lines, deadline, "SDK generator")
            if line.startswith("SPOOL_PHASE "):
                samples.phase = line.removeprefix("SPOOL_PHASE ")
                if samples.phase == "drain":
                    snapshots["afterMeasurement"] = snapshot(database)
            if line.startswith(PREFIX):
                record = json.loads(line.removeprefix(PREFIX))
                break
        if process.wait(timeout=5) != 0:
            raise RuntimeError("The SDK benchmark failed.")
    record["configuration"]["workload"] = label
    snapshots["afterDrain"] = snapshot(database)
    result = record["result"]
    warmup = record["configuration"]["warmupOperations"]
    assert result["publish"]["measured"] + result["publish"]["drain"] + warmup <= snapshots["afterDrain"]["messages"]
    assert result["completedDeliveries"] + warmup <= snapshots["afterDrain"]["completed"]
    return record, snapshots


def latency_summary(samples):
    if not samples:
        return None
    samples.sort()
    return {"samples": len(samples), "min": samples[0], "mean": sum(samples) / len(samples),
            **{f"p{rank}": samples[(len(samples) * rank + 99) // 100 - 1] for rank in (50, 95, 99)},
            "max": samples[-1]}


def http_process_workload(args, address, credentials, samples, database):
    rate = 100
    maximum_pending = 32
    target = urlsplit(address)
    publication = json.dumps({"target": {"kind": "queue", "name": "jobs"}, "subject": "work.started",
                              "contentType": "application/octet-stream",
                              "payloadBase64": base64.b64encode(bytes(1024)).decode()}).encode()
    local = threading.local()
    connects = []
    accepted, rejected = [], []
    codes = {}
    counts = {key: 0 for key in ("submitted", "created", "failed", "droppedLate", "droppedCapacity")}
    scheduled = rate * args.seconds

    def send(credential, arrival):
        if not hasattr(local, "connection"):
            local.connection = http.client.HTTPConnection(target.hostname, target.port, timeout=10)
            connects.append(local.connection)
        conn = local.connection
        try:
            conn.request("POST", HTTP_PATH, body=publication,
                         headers={"Authorization": "Bearer " + credential, "Content-Type": "application/json"})
            response = conn.getresponse()
            data = json.loads(response.read(16385))
            status = response.status
            finished = time.monotonic()
            if status == 201 and data["outcome"] == "created" and data["deliveryCount"] == 1:
                return "created", arrival, finished
            if status == 429 and data["code"] in ("rate_limited", "authentication_capacity_exhausted",
                                                  "request_capacity_exhausted", "consumer_capacity_exhausted"):
                return data["code"], arrival, finished
            return "failed", arrival, finished
        except (OSError, http.client.HTTPException, ValueError, KeyError):
            conn.close()
            return "failed", arrival, time.monotonic()

    def collect(finished):
        for task in finished:
            code, arrival, ended = task.result()
            latency = (ended - arrival) * 1_000_000
            if code in ("created", "failed"):
                counts[code] += 1
                if code == "created":
                    accepted.append(latency)
            else:
                codes[code] = codes.get(code, 0) + 1
                rejected.append(latency)

    try:
        with ThreadPoolExecutor(max_workers=maximum_pending) as workers:
            for index, credential in enumerate(credentials):
                arrival = time.monotonic()
                result = workers.submit(send, credential, arrival).result()
                if result[0] != "created":
                    raise RuntimeError(f"Process HTTP warm-up failed for application {index}.")
            time.sleep(2)
            baseline = snapshot(database)
            samples.phase = "measurement"
            started = time.monotonic()
            pending = set()
            for index in range(scheduled):
                arrival = started + index / rate
                time.sleep(max(0, arrival - time.monotonic()))
                finished = {task for task in pending if task.done()}
                collect(finished)
                pending -= finished
                if time.monotonic() >= started + (index + 1) / rate:
                    counts["droppedLate"] += 1
                elif len(pending) == maximum_pending:
                    counts["droppedCapacity"] += 1
                else:
                    counts["submitted"] += 1
                    pending.add(workers.submit(send, credentials[index % len(credentials)], arrival))
            end = started + args.seconds
            time.sleep(max(0, end - time.monotonic()))
            samples.phase = "drain"
            after_measurement = snapshot(database)
            collect(pending)
            drain_ms = max(0, time.monotonic() - end) * 1000
    finally:
        for conn in connects:
            conn.close()

    after_drain = snapshot(database)
    assert scheduled == counts["submitted"] + counts["droppedLate"] + counts["droppedCapacity"]
    assert counts["submitted"] == counts["created"] + counts["failed"] + sum(codes.values())
    persisted = after_drain["messages"] - baseline["messages"]
    assert counts["created"] <= persisted <= counts["created"] + counts["failed"]
    return ({
        "chapter": 56, "scenario": "http-process-publish",
        "configuration": {"profile": "standard", "offeredPerSecond": rate, "applications": len(credentials),
                          "durationSeconds": args.seconds, "maxInFlight": maximum_pending, "payloadBytes": 1024,
                          "warmupOperations": len(credentials)},
        "result": {"counts": counts | {"scheduled": scheduled, "rateLimited": codes},
                   "createdPerSecond": counts["created"] / args.seconds,
                   "drainMs": drain_ms, "persistedMessages": persisted,
                   "createdLatencyUs": latency_summary(accepted), "rejectedLatencyUs": latency_summary(rejected)},
    }, {"afterWarmup": baseline, "afterMeasurement": after_measurement, "afterDrain": after_drain})


def process_runs(args, environment):
    versions = {result["sqliteVersion"] for path in (args.sqlite_results or args.output).glob("rust-run-*.json")
                for result in json.loads(path.read_text())["results"]}
    if len(versions) != 1:
        raise RuntimeError("Run the Rust benchmarks first to record the bundled SQLite version.")
    sqlite_version = versions.pop()
    subprocess.run(("cargo", "build", "--release", "--locked"), cwd=ROOT, check=True)
    subprocess.run((args.dotnet, "build", str(SDK_PROJECT), "--configuration", "Release", "--disable-build-servers"),
                   cwd=ROOT, check=True)
    binary = ROOT / "target/release/spool"
    telemetry = "off" if args.telemetry == "off" else (
        "local OpenTelemetry Collector" if args.otlp_endpoint else "local loopback Kestrel h2c OTLP responder"
    )
    environment = environment | {"telemetry": f"{telemetry}, RUST_LOG=spool=info"}
    collector_context = (
        running([args.dotnet, str(SDK_DLL), "--collector"], clean_environment())
        if args.telemetry == "otlp" and not args.otlp_endpoint else nullcontext((None, None))
    )
    with collector_context as (collector, output):
        collector_address = args.otlp_endpoint
        if collector is not None:
            collector_address = line_with(output, re.compile(r"^SPOOL_COLLECTOR (http://127\.0\.0\.1:\d+)$"), "Collector")
        sdk_workloads = tuple(
            (*workload, settlement) for workload in SDK_WORKLOADS
            if (not args.compare_settlement or workload[0] != "SDK-A")
            and (args.sdk_workload is None or workload[0] == args.sdk_workload)
            for settlement in (("single", "batch") if args.compare_settlement else (args.sdk_settlement_mode,))
        )
        for repetition in range(1, args.runs + 1):
            for layer, workloads in (("sdk", sdk_workloads), ("http-process", (("HTTP-PROCESS",),))):
                if args.layer not in (layer, "process"):
                    continue
                destination = args.output / f"{layer}-run-{repetition}.json"
                record = {"run": repetition, "environment": environment, "completed": False, "results": []}
                for workload in workloads:
                    label = workload[0]
                    mode = f" ({workload[-1]})" if layer == "sdk" else ""
                    print(f"{label}{mode} run {repetition}", flush=True)
                    result = run_process_case(args, binary, collector_address, layer, workload)
                    result["sqliteVersion"] = sqlite_version
                    record["results"].append(result)
                    save(destination, record)
                record["completed"] = True
                save(destination, record)
        if collector is not None:
            stop(collector, "Collector")


def run_process_case(args, binary, collector, layer, workload):
    with tempfile.TemporaryDirectory(prefix="spool-benchmark-") as path:
        directory = Path(path)
        database = directory / "spool.db"
        token = secrets.token_hex(32)
        environment = clean_environment() | {
            "SPOOL_MODE": "broker", "SPOOL_BROKER_DB": str(database), "SPOOL_BIND_ADDR": "127.0.0.1:0",
            "SPOOL_API_TOKEN": token, "SPOOL_TELEMETRY": args.telemetry,
            "RUST_LOG": "spool=info", "NO_COLOR": "1",
        }
        if collector is not None:
            environment["OTEL_EXPORTER_OTLP_ENDPOINT"] = collector
            if args.otlp_endpoint:
                environment["OTEL_METRIC_EXPORT_INTERVAL"] = "1000"
        identities = {"producer": "publish", "consumer": "consume"} if layer == "sdk" else {
            f"producer-{index}": "publish" for index in range(6)}
        with running([str(binary)], environment) as (process, output):
            address = broker_address(output)
            post(address, "/v1/namespaces", token, {"name": "benchmark"})
            post(address, "/v1/namespaces/benchmark/queues", token, {"name": "jobs"})
            keys = [post(address, "/v1/namespaces/benchmark/api-keys", token, {"application": identity})["apiKey"]
                    for identity in identities]
            stop(process, "Setup broker")

        policy = directory / "authorization.toml"
        policy.write_text("\n".join(
            f'[[applications]]\nnamespace = "benchmark"\napplication = "{identity}"\n'
            f'{access} = ["queue:jobs"]\n' for identity, access in identities.items()
        ))
        environment["SPOOL_AUTHORIZATION_CONFIG"] = str(policy)
        with running([str(binary)], environment) as (process, output):
            address = broker_address(output)
            before = snapshot(database)
            assert before["messages"] == before["available"] == before["leased"] == 0
            sampler = Samples(process.pid, database)
            with sampler.capture():
                if layer == "sdk":
                    record, snapshots = sdk_workload(args, address, keys, sampler, database, workload)
                else:
                    record, snapshots = http_process_workload(args, address, keys, sampler, database)
            stop(process, "Benchmark broker")
        record["resources"] = {"intervalSeconds": 1, "samples": sampler.rows,
                               "before": before, **snapshots, "afterShutdown": database_sizes(database)}
        return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("layer", choices=["rust", "sdk", "http-process", "process"])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--test", action="append", choices=RUST_TESTS + (
        "benchmark_batch_complete", "benchmark_actor_publish_group_commit", "benchmark_http_batch_complete",
    ), help="select Rust benchmarks in the given order")
    parser.add_argument("--compare-settlement", action="store_true",
                        help="run SDK-B, SDK-C and SDK-D with each settlement mode")
    parser.add_argument("--sdk-workload", choices=[workload[0] for workload in SDK_WORKLOADS])
    parser.add_argument("--sdk-settlement-mode", choices=["single", "batch"], default="single")
    parser.add_argument("--telemetry", choices=["off", "otlp"], default="otlp")
    parser.add_argument("--otlp-endpoint", help="use an already running OTLP/gRPC collector")
    parser.add_argument("--sqlite-results", type=Path, help="directory with Rust results for this SQLite build")
    parser.add_argument("--seconds", type=int, default=30, help="process benchmark measurement seconds")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--dotnet", default=shutil.which("dotnet") or "dotnet")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    if args.test and args.layer != "rust":
        parser.error("--test applies to the rust layer")
    if args.compare_settlement and args.layer not in ("sdk", "process"):
        parser.error("--compare-settlement requires the sdk or process layer")
    if args.output is None:
        if args.compare_settlement:
            args.output = DEFAULT_OUTPUT.parent / "batch-complete"
        elif args.test:
            args.output = DEFAULT_OUTPUT.parent / "local"
        else:
            args.output = DEFAULT_OUTPUT
    args.output.mkdir(parents=True, exist_ok=True)
    environment = system_info(args.dotnet)
    if args.layer == "rust":
        rust_runs(args, environment)
    else:
        if args.seconds not in range(1, 301):
            parser.error("--seconds must be between 1 and 300")
        process_runs(args, environment)


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        sys.exit(f"Benchmark command failed with status {error.returncode}")
    except RuntimeError as error:
        sys.exit(str(error))
