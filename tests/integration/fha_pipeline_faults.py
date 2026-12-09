#!/usr/bin/env python3
"""Real five-server restart, lost-quorum replies, checkpoint/GC and hot-key runs.

Use --operations/--checkpoint-interval to extend the bounded-key steady run.
These are correctness checks; throughput is recorded without a CI timing gate.
"""
import argparse
import json
from pathlib import Path
import re
import select
import signal
import subprocess
import tempfile
import time


def run(build, folder, scenario, operations, interval):
    processes, endpoints, data_dirs = [], [], []

    def start(i, endpoint):
        log = folder / f"server-{i}-{len(processes)}.log"
        with log.open("w") as output:
            process = subprocess.Popen([str(build / "chunk_server"), str(data_dirs[i]), endpoint, "16", "4096"], stdout=output, stderr=output)
        processes.append(process)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            match = re.search(r"is serving on port=(\d+)", log.read_text())
            if match and process.poll() is None:
                return "127.0.0.1:" + match[1]
            if process.poll() is not None:
                break
            time.sleep(.01)
        raise RuntimeError(f"server failed: {log.read_text()}")

    client = None
    with tempfile.TemporaryDirectory(prefix="data-", dir=folder) as temporary:
        try:
            for i in range(5):
                data_dirs.append(Path(temporary) / str(i)); data_dirs[-1].mkdir()
                endpoints.append(start(i, "127.0.0.1:0"))
            fault = scenario in ("restart", "pause-quorum")
            command = [str(build / "fha_stress_bench"), "2048", str(operations), "256", str(interval), "1000",
                       "barrier" if fault else ("hot" if scenario == "hot" else "steady"), *endpoints]
            with (folder / "client.stderr").open("w") as error:
                client = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=error, text=True)
                if fault:
                    if not select.select([client.stdout], [], [], 30)[0] or client.stdout.readline().strip() != "READY":
                        raise RuntimeError("client failed before fault barrier")
                    if scenario == "pause-quorum":
                        for process in processes[:3]: process.send_signal(signal.SIGSTOP)
                    else:
                        processes[0].kill(); processes[0].wait(timeout=10)
                    client.stdin.write("GO\n"); client.stdin.flush()
                    # Timeout is a real bRPC deadline. Resume before the seal
                    # RPC deadline so the same leader can fence and replay.
                    time.sleep(1.5 if scenario == "pause-quorum" else .75)
                    if scenario == "pause-quorum":
                        for process in processes[:3]: process.send_signal(signal.SIGCONT)
                    else:
                        start(0, endpoints[0])
                    try:
                        client.stdin.write("RESTORED\n"); client.stdin.flush()
                    except BrokenPipeError:
                        raise RuntimeError((folder / "client.stderr").read_text()) from None
                output, _ = client.communicate(timeout=max(90, operations // 10000))
            (folder / "client.stdout").write_text(output)
            if client.returncode:
                raise RuntimeError(f"{scenario}: {(folder / 'client.stderr').read_text()}")
            result = json.loads(output)
            assert result["errors"] == 0 and result["last_applied"] == result["follower_applied"] == operations + 32, result
            if interval: assert result["checkpoints"] and result["reclaimed_chunks"], result
            if scenario == "pause-quorum": assert result["log_sequence"] >= 2, result
            result["scenario"] = scenario
            (folder / "result.json").write_text(json.dumps(result, indent=2) + "\n")
            print(json.dumps(result), flush=True)
            return result
        finally:
            for process in processes:
                if process.poll() is None: process.send_signal(signal.SIGCONT)
            if client and client.poll() is None:
                client.kill(); client.communicate()
            for process in processes:
                if process.poll() is None: process.send_signal(signal.SIGINT)
            for process in processes:
                try: process.wait(timeout=15)
                except subprocess.TimeoutExpired: process.kill(); process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--operations", type=int, default=32768)
    parser.add_argument("--checkpoint-interval", type=int, default=8192)
    parser.add_argument("--scenario", choices=("all", "steady", "hot", "restart", "pause-quorum"), default="all")
    args = parser.parse_args()
    def execute(folder):
        results = []
        for scenario in (["steady", "hot", "restart", "pause-quorum"] if args.scenario == "all" else [args.scenario]):
            sub = folder / scenario; sub.mkdir()
            results.append(run(args.build.resolve(), sub, scenario, args.operations, args.checkpoint_interval))
        (folder / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    if args.output:
        args.output.mkdir(parents=True, exist_ok=False); execute(args.output)
    else:
        with tempfile.TemporaryDirectory(prefix="fha-pipeline-faults-") as temporary: execute(Path(temporary))


if __name__ == "__main__": main()
