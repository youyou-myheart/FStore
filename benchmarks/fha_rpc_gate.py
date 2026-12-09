#!/usr/bin/env python3
"""Five-process durable FHA benchmark and explicit throughput acceptance gate.

Run on an otherwise idle machine. Results preserve every round, latency,
failures and CPU throttling; this is deliberately not a timing-sensitive CTest.
"""
import argparse
import contextlib
import json
from pathlib import Path
import random
import re
import signal
import statistics
import subprocess
import tempfile
import time


# mode, concurrency, operations per thread, payload, accepted operations/s.
CASES = [
    ("head", 1, 12000, 4096, 24549),
    ("read", 1, 8000, 4096, 18401),
    ("read", 16, 2000, 4096, 51630),
    ("write", 16, 512, 4096, 9677),
    ("quorum", 8, 512, 256, 4104),
]

# The short compatibility gate often finishes a case in less than one second.
# Longer samples expose scheduler/fsync variation without crossing the 8 MiB
# per-Chunk limit (writes include 32 warm-up operations per thread).
EXTENDED_OPERATIONS = {"head": 60000, "read": 40000, "read-16": 10000,
                       "write": 2000, "quorum": 2000}


def cpu():
    path = Path("/sys/fs/cgroup/cpu.stat")
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())} if path.exists() else {}


@contextlib.contextmanager
def cluster(binary, folder):
    processes, endpoints = [], []
    with tempfile.TemporaryDirectory(prefix="data-", dir=folder) as temporary:
        try:
            for i in range(5):
                data = Path(temporary) / str(i)
                data.mkdir()
                log = folder / f"server-{i}.log"
                with log.open("w") as output:
                    process = subprocess.Popen([str(binary), str(data), "127.0.0.1:0", "16", "4096"], stdout=output, stderr=output)
                processes.append(process)
                deadline = time.monotonic() + 15
                match = None
                while time.monotonic() < deadline:
                    match = re.search(r"is serving on port=(\d+)", log.read_text())
                    if match or process.poll() is not None:
                        break
                    time.sleep(.01)
                if not match or process.poll() is not None:
                    raise RuntimeError(f"Server did not start: {log.read_text()}")
                endpoints.append("127.0.0.1:" + match.group(1))
            yield endpoints
        finally:
            for process in processes:
                if process.poll() is None:
                    process.send_signal(signal.SIGINT)
            for process in processes:
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def summarize(rows, rounds):
    results = []
    for mode, concurrency, _, size, target in CASES:
        name = f"{mode}-{concurrency}-{size}"
        result = {"case": name, "target_ops_per_second": target}
        for version in sorted({r["version"] for r in rows}):
            group = [r for r in rows if r["case"] == name and r["version"] == version]
            valid = [r for r in group if not r["returncode"] and not r.get("errors", 1)]
            values = [r["ops_per_second"] for r in valid]
            result[version] = {
                "rounds": len(group), "errors": sum(r.get("errors", 1) for r in group),
                "ops_per_second": statistics.median(values) if values else 0,
                "minimum_ops_per_second": min(values, default=0),
                "maximum_ops_per_second": max(values, default=0),
                "p50_us": statistics.median(r["p50_us"] for r in valid) if valid else None,
                "p99_us": statistics.median(r["p99_us"] for r in valid) if valid else None,
            }
            if version == "current":
                result["passed"] = len(valid) == rounds and statistics.median(values) >= target
        if "baseline" in result:
            result["throughput_ratio"] = result["current"]["ops_per_second"] / result["baseline"]["ops_per_second"] if result["baseline"]["ops_per_second"] else None
        results.append(result)
    return {"passed": all(r.get("passed", False) for r in results) and all(not r["returncode"] and not r.get("errors", 1) for r in rows),
            "rounds": rounds, "results": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("--output", type=Path, required=True, help="New output directory; never overwrites an earlier run")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--extended", action="store_true", help="Use longer samples for regression diagnosis; preserve all throughput targets")
    parser.add_argument("--baseline-server", type=Path)
    parser.add_argument("--baseline-client", type=Path)
    args = parser.parse_args()
    if args.rounds < 3 or bool(args.baseline_server) != bool(args.baseline_client):
        parser.error("At least three rounds; baseline requires both server and client binaries")
    versions = {"current": (args.build.resolve() / "chunk_server", args.build.resolve() / "fha_rpc_bench")}
    if args.baseline_server:
        versions["baseline"] = (args.baseline_server.resolve(), args.baseline_client.resolve())
    for server, client in versions.values():
        if not server.is_file() or not client.is_file():
            parser.error(f"Missing binary: {server} or {client}")
    args.output.mkdir(parents=True, exist_ok=False)
    rows = []
    for trial in range(1, args.rounds + 1):
        order = list(versions) if trial % 2 else list(reversed(versions))
        workloads = CASES.copy()
        if args.extended:
            workloads = [(mode, concurrency, EXTENDED_OPERATIONS.get(f"{mode}-{concurrency}", EXTENDED_OPERATIONS[mode]), size, target)
                         for mode, concurrency, _, size, target in workloads]
        random.Random(trial).shuffle(workloads)
        for version in order:
            server, client = versions[version]
            folder = args.output / f"{trial}-{version}"
            folder.mkdir()
            with cluster(server, folder) as endpoints:
                for mode, concurrency, operations, size, _ in workloads:
                    name = f"{mode}-{concurrency}-{size}"
                    before = cpu()
                    command = [str(client), mode, str(concurrency), str(operations), str(size), *(endpoints if mode == "quorum" else endpoints[:1])]
                    call = subprocess.run(command, capture_output=True, text=True, timeout=120)
                    after = cpu()
                    (folder / (name + ".log")).write_text(call.stdout + call.stderr)
                    try:
                        row = json.loads(call.stdout)
                    except json.JSONDecodeError:
                        row = {"errors": 1}
                    row.update(trial=trial, version=version, case=name, returncode=call.returncode,
                               cpu_delta={k: after[k] - before[k] for k in before})
                    rows.append(row)
                    (args.output / "raw.json").write_text(json.dumps(rows, indent=2) + "\n")
                    print(json.dumps(row), flush=True)
    result = summarize(rows, args.rounds)
    result["extended"] = args.extended
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
