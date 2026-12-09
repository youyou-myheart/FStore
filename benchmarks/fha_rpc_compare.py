#!/usr/bin/env python3
"""Persistent-server ABBA diagnosis, including a same-client placebo control.

Both clients must support FHA_BENCH_NAMESPACE. Namespace selection preserves
the original metadata buckets for the manifest and first log, outside timing.
Every block has two runs per label; confidence intervals resample whole blocks.
This is diagnostic evidence, not a substitute for the absolute throughput gate.
"""
import argparse
import contextlib
import json
import math
import os
from pathlib import Path
import random
import statistics
import subprocess

from fha_rpc_gate import cluster, cpu


CASES = [("head", 1, 60000, 4096), ("read", 1, 40000, 4096),
         ("read", 16, 10000, 4096), ("write", 16, 2000, 4096), ("quorum", 8, 2000, 256)]


def case_key(case):
    return "read1" if case[0] == "read" and case[1] == 1 else case[0]


def estimate(values):
    rng = random.Random(712)
    bootstrap = sorted(math.exp(statistics.mean(rng.choices(values, k=len(values)))) for _ in range(10000))
    return {"ratio": math.exp(statistics.mean(values)),
            "ci95_low": bootstrap[249], "ci95_high": bootstrap[9749],
            "block_ratios": [math.exp(v) for v in values]}


def summarize(rows, workloads=None):
    if workloads is None:
        present = {row["case"] for row in rows}
        workloads = [case for case in CASES if f"{case[0]}-{case[1]}-{case[3]}" in present]
    result = {}
    for experiment in sorted({r["experiment"] for r in rows}):
        cases = {}
        for mode, threads, _, size in workloads:
            name = f"{mode}-{threads}-{size}"
            selected = [r for r in rows if r["experiment"] == experiment and r["case"] == name]
            ratios = []
            for block in sorted({r["block"] for r in selected}):
                paired = [r for r in selected if r["block"] == block]
                values = {label: [math.log(r["ops_per_second"]) for r in paired if r["label"] == label]
                          for label in ["before", "after"]}
                if len(values["before"]) != 2 or len(values["after"]) != 2:
                    raise RuntimeError("incomplete ABBA block")
                ratios.append(statistics.mean(values["after"]) - statistics.mean(values["before"]))
            measured = estimate(ratios)
            for label in ["before", "after"]:
                group = [r for r in selected if r["label"] == label]
                measured[label] = {"samples": len(group),
                    "median_ops_per_second": statistics.median(r["ops_per_second"] for r in group),
                    "median_p99_us": statistics.median(r["p99_us"] for r in group),
                    "median_client_cpu_us_per_op": statistics.median((r["client_user_us"] + r["client_system_us"]) / r["operations"] for r in group),
                    "median_client_voluntary_switches_per_op": statistics.median(r["client_voluntary_switches"] / r["operations"] for r in group)}
            cases[name] = measured
        result[experiment] = cases
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--after-server", type=Path, help="Optional second persistent cluster for server changes")
    parser.add_argument("--before", required=True, type=Path)
    parser.add_argument("--after", required=True, type=Path)
    parser.add_argument("--before-lanes", type=int, choices=range(1, 65), metavar="1..64")
    parser.add_argument("--after-lanes", type=int, choices=range(1, 65), metavar="1..64")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--blocks", type=int, default=6)
    parser.add_argument("--placebo-blocks", type=int, default=3)
    parser.add_argument("--cases", nargs="+", choices=["head", "read1", "read", "write", "quorum"], default=["read", "write", "quorum"])
    args = parser.parse_args()
    if args.blocks < 4 or args.placebo_blocks < 3:
        parser.error("Use at least four comparison and three placebo blocks")
    args.output.mkdir(parents=True, exist_ok=False)
    workloads = [case for case in CASES if case_key(case) in args.cases]
    rows = []
    (args.output / "plan.json").write_text(json.dumps({"blocks": args.blocks, "placebo_blocks": args.placebo_blocks,
        "cases": workloads, "order": "ABBA/BAAB alternating", "same_server": not bool(args.after_server),
        "server": str(args.server.resolve()), "after_server": str(args.after_server.resolve()) if args.after_server else None,
        "before": str(args.before.resolve()), "after": str(args.after.resolve()),
        "before_lanes": args.before_lanes, "after_lanes": args.after_lanes,
        "environment_lanes": os.environ.get("FHA_BENCH_CONNECTION_LANES"),
        "cpu_max": Path("/sys/fs/cgroup/cpu.max").read_text().strip(), "affinity": sorted(os.sched_getaffinity(0))}, indent=2) + "\n")
    with contextlib.ExitStack() as stack:
        if args.after_server:
            old_folder = args.output / "before-server"; old_folder.mkdir()
            new_folder = args.output / "after-server"; new_folder.mkdir()
            old_endpoints = stack.enter_context(cluster(args.server.resolve(), old_folder))
            new_endpoints = stack.enter_context(cluster(args.after_server.resolve(), new_folder))
        else:
            old_endpoints = new_endpoints = stack.enter_context(cluster(args.server.resolve(), args.output))
        # Interleave the same-binary controls with comparison blocks to expose
        # drift throughout the run, not only at one endpoint of the experiment.
        schedule = [("compare", i) for i in range(args.blocks)] + [("placebo", i) for i in range(args.placebo_blocks)]
        random.Random(4096).shuffle(schedule)
        for experiment, block in schedule:
            cases = workloads.copy(); random.Random(block).shuffle(cases)
            labels = ["before", "after", "after", "before"] if block % 2 == 0 else ["after", "before", "before", "after"]
            for mode, threads, operations, size in cases:
                for label in labels:
                    binary = args.after if experiment == "placebo" or label == "after" else args.before
                    endpoints = new_endpoints if experiment == "placebo" or label == "after" else old_endpoints
                    name = f"{mode}-{threads}-{size}"
                    env = os.environ.copy(); env["FHA_BENCH_NAMESPACE"] = f"r{len(rows)}"
                    lanes = args.after_lanes if experiment == "placebo" or label == "after" else args.before_lanes
                    if lanes is not None:
                        env["FHA_BENCH_CONNECTION_LANES"] = str(lanes)
                    before = cpu()
                    command = [str(binary.resolve()), mode, str(threads), str(operations), str(size),
                               *(endpoints if mode == "quorum" else endpoints[:1])]
                    call = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
                    after = cpu()
                    (args.output / f"sample-{len(rows):03}.log").write_text(call.stdout + call.stderr)
                    if call.returncode:
                        raise RuntimeError(f"benchmark failed: {call.stdout} {call.stderr}")
                    row = json.loads(call.stdout)
                    if lanes is not None and row.get("connection_lanes") != lanes:
                        raise RuntimeError("client did not confirm the requested connection lane count")
                    if row.get("errors") or "client_user_us" not in row:
                        raise RuntimeError("invalid sample or client lacks diagnostic counters")
                    row.update(experiment=experiment, block=block, label=label, case=name,
                               cpu_delta={key: after[key] - before[key] for key in before})
                    rows.append(row)
                    (args.output / "raw.json").write_text(json.dumps(rows, indent=2) + "\n")
                    print(json.dumps(row), flush=True)
    result = summarize(rows, workloads)
    (args.output / "summary.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2), flush=True)


if __name__ == "__main__":
    main()
