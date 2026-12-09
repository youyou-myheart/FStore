#!/usr/bin/env python3
"""Build isolated FHA RPC latency probes without changing production binaries.

Requires an up-to-date Release build generated with Unix Makefiles. Counters
include setup/warm-up. Server phase probes cover direct dispatch, not the
ordered append queue. Use fha_rpc_gate.py without probes for acceptance.
"""
import argparse
import json
import os
from pathlib import Path
import random
import shlex
import shutil
import struct
import statistics
import subprocess
import textwrap

from fha_rpc_gate import cluster, cpu


CASES = [("head", 1, 60000, 4096), ("read", 1, 40000, 4096),
         ("read", 16, 10000, 4096), ("write", 16, 2000, 4096),
         ("quorum", 8, 2000, 256)]
PHASES = ["server_queue", "server_operation", "server_reply", "client_rpc", "client_resume"]


def replace_once(source, old, new):
    if source.count(old) != 1:
        raise RuntimeError("probe anchor changed; update instrumentation: " + old[:80])
    return source.replace(old, new)


def compiler(build, language):
    key = "CMAKE_" + language + "_COMPILER:"
    for line in (build / "CMakeCache.txt").read_text().splitlines():
        if line.startswith(key):
            return line.split("=", 1)[1]
    if language == "C" and shutil.which("cc"):
        return shutil.which("cc")
    raise RuntimeError("missing compiler in CMakeCache.txt: " + key)


def build_profile(repo, build, out, diagnostics):
    out.mkdir(exist_ok=False)
    header = (repo / "src/common/rpc/async_rpc.hpp").read_text()
    patches = [
        ('#include "common/async.hpp"', '#include "common/async.hpp"\n#include "' + str(diagnostics / "latency.hpp") + '"'),
        ("    bool started_ = false, completed_ = false, attached_ = false;",
         "    std::uint64_t profile_start_=0, profile_callback_=0;\n    bool started_ = false, completed_ = false, attached_ = false;"),
        ("        launch_(this); started_ = true;",
         "        profile_start_=latency_probe::now();\n        launch_(this); started_ = true;"),
        ("        completed_ = true;",
         "        latency_probe::record(4,latency_probe::now()-profile_callback_);\n        completed_ = true;"),
        ("    void Run() override { loop_.post(resume_); }",
         "    void Run() override { profile_callback_=latency_probe::now(); latency_probe::record(3,profile_callback_-profile_start_); loop_.post(resume_); }"),
    ]
    for old, new in patches:
        header = replace_once(header, old, new)
    (out / "async_rpc.hpp").write_text(header)
    source = (repo / "src/fha/fha_storage_rpc.cpp").read_text()
    source = replace_once(source, '#include "common/rpc/async_rpc.hpp"', '#include "' + str(out / "async_rpc.hpp") + '"')
    source = replace_once(source, "brpc::Controller* call; Worker* worker; };",
                          "brpc::Controller* call; Worker* worker; std::uint64_t enqueued; };")
    source = replace_once(source, "Command{operation, response, done, call, &worker}",
                          "Command{operation, response, done, call, &worker, latency_probe::now()}")
    old = """
        auto& worker = *command->worker;
        {
            brpc::ClosureGuard guard(command->done);
            try { storage_result(*command->response, command->operation); }
            catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }
        }
        std::destroy_at(command); worker.release(job);
    """
    new = """
        auto& worker = *command->worker;
        const auto began=latency_probe::now();
        latency_probe::record(0,began-command->enqueued);
        const auto cpu_begin=latency_probe::cpu();
        std::uint64_t replied=0;
        {
            brpc::ClosureGuard guard(command->done);
            try { storage_result(*command->response, command->operation); }
            catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }
            const auto cpu_end=latency_probe::cpu();
            replied=latency_probe::now();
            latency_probe::record(1,replied-began,cpu_end-cpu_begin);
        }
        latency_probe::record(2,latency_probe::now()-replied);
        std::destroy_at(command); worker.release(job);
    """
    old, new = [textwrap.indent(textwrap.dedent(part).strip(), " " * 16) for part in (old, new)]
    source = replace_once(source, old, new)
    path = out / "fha_storage_rpc.cpp"
    path.write_text(source)
    flags = {}
    for line in (build / "src/fha/CMakeFiles/fha_storage_rpc.dir/flags.make").read_text().splitlines():
        if " = " in line:
            key, value = line.split(" = ", 1)
            flags[key] = shlex.split(value)
    obj = out / "fha_storage_rpc.cpp.o"
    subprocess.run([compiler(build, "CXX"), *flags.get("CXX_DEFINES", []),
                    *flags["CXX_INCLUDES"], *flags["CXX_FLAGS"], "-Wall", "-Wextra", "-Werror",
                    "-c", str(path), "-o", str(obj)], check=True)
    lib = out / "libfha_storage_rpc.a"
    shutil.copy2(build / "src/fha/libfha_storage_rpc.a", lib)
    subprocess.run(["ar", "r", str(lib), str(obj)], check=True)
    for folder, target in [("src/fserver", "chunk_server"), ("benchmarks", "fha_rpc_bench")]:
        command = shlex.split((build / folder / f"CMakeFiles/{target}.dir/link.txt").read_text())
        command = [part for part in command if not part.startswith("-Wl,--dependency-file=")]
        command[command.index("-o") + 1] = str(out / target)
        command = [str(lib) if part.endswith("/libfha_storage_rpc.a") else part for part in command]
        subprocess.run(command, cwd=build / folder, check=True)
        print("BUILT", target, flush=True)


def snapshot(counters):
    rpc, sync = [[0] * 4 for _ in range(9)], [0] * 16
    for path in counters.glob("*.bin"):
        data = path.read_bytes()
        count = struct.unpack_from("Q", data, 8)[0]
        if path.name.endswith("-rpc.bin"):
            if count > 256:
                raise RuntimeError("RPC probe exhausted its thread slots")
            for slot in range(count):
                for index in range(9):
                    values = struct.unpack_from("4Q", data, 512 + slot * 512 + 8 + index * 32)
                    for field in range(4):
                        rpc[index][field] += values[field]
        else:
            if count > 128:
                raise RuntimeError("sync probe exhausted its thread slots")
            for slot in range(count):
                values = struct.unpack_from("16Q", data, 128 + slot * 128)
                for field in range(16):
                    sync[field] += values[field]
    return rpc, sync


def phase_summary(before, after):
    rpc = [[x - y for x, y in zip(a, b)] for a, b in zip(after[0], before[0])]
    sync = [a - b for a, b in zip(after[1], before[1])]
    if not rpc[3][0] or not rpc[1][0]:
        raise RuntimeError("missing probe counters; measurement is invalid")
    phases = {}
    for index, name in enumerate(PHASES):
        count, ns, cpu_ns, _ = rpc[index]
        phases[name] = {"calls": count, "mean_us": ns / count / 1000 if count else None,
                        "cpu_us": cpu_ns / count / 1000 if count and index == 1 else None}
    for index, name in [(0, "fdatasync"), (6, "fsync")]:
        count = sync[index]
        phases[name] = {
            "calls": count, "mean_us": sync[index + 1] / count / 1000 if count else None,
            "cpu_us": sync[index + 2] / count / 1000 if count else None,
            "runqueue_us": sync[index + 3] / count / 1000 if count and not sync[13] else None,
            "voluntary_per_call": sync[index + 4] / count if count else None,
            "involuntary_per_call": sync[index + 5] / count if count else None,
        }
    return phases, sync[12], sync[13]


def summarize(rows):
    result = {}
    for mode, threads, _, size in CASES:
        samples = [row for row in rows if row["mode"] == mode and row["threads"] == threads and row["bytes"] == size]
        if not samples:
            continue
        phases = {}
        for name in samples[0]["phases"]:
            phases[name] = {}
            for field in ["mean_us", "cpu_us", "runqueue_us"]:
                values = [row["phases"][name].get(field) for row in samples]
                values = [value for value in values if value is not None]
                phases[name]["median_" + field] = statistics.median(values) if values else None
        result[f"{mode}-{threads}-{size}"] = {
            "samples": len(samples), "phases": phases,
            "median_ops_per_second": statistics.median(row["ops_per_second"] for row in samples),
            "median_request_mean_us": statistics.median(row["mean_us"] for row in samples),
            "sync_errors": sum(row.get("sync_errors", 0) for row in samples),
            "runqueue_measurement_errors": sum(row.get("runqueue_measurement_errors", 0) for row in samples),
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build", type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--cases", nargs="+", choices=["head", "read1", "read", "write", "quorum"],
                        default=["head", "read1", "read", "write", "quorum"])
    args = parser.parse_args()
    if args.rounds < 1:
        parser.error("rounds must be positive")
    build, out = args.build.resolve(), args.output.resolve()
    repo, diagnostics = Path(__file__).resolve().parents[1], Path(__file__).resolve().parent / "diagnostics"
    if not (build / "src/fha/CMakeFiles/fha_storage_rpc.dir/flags.make").exists():
        parser.error("requires an up-to-date Unix Makefiles build")
    out.mkdir(parents=True, exist_ok=False)
    profile_build = out / "profile-build"
    build_profile(repo, build, profile_build, diagnostics)
    subprocess.run([compiler(build, "C"), "-shared", "-fPIC", "-O2", "-Wall", "-Wextra", "-Werror",
                    str(diagnostics / "sync_probe.c"), "-o", str(out / "sync_probe.so"), "-ldl"], check=True)
    counters = out / "counters"
    counters.mkdir()
    os.environ["FSTORE_RPC_PROFILE_DIR"] = str(counters)
    server = out / "server"
    server.write_text("#!/bin/sh\nexport LD_PRELOAD=" + shlex.quote(str(out / "sync_probe.so")) +
                      "\nexec " + shlex.quote(str(profile_build / "chunk_server")) + ' "$@" --disk-min-free-mib=64\n')
    server.chmod(0o755)
    plan = {"build": str(build), "rounds": args.rounds, "cases": args.cases,
            "source_head": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=repo, text=True).strip(),
            "source_dirty": subprocess.check_output(["git", "status", "--short"], cwd=repo, text=True),
            "cpu_max": Path("/sys/fs/cgroup/cpu.max").read_text().strip(), "affinity": sorted(os.sched_getaffinity(0)),
            "environment_lanes": os.environ.get("FHA_BENCH_CONNECTION_LANES"),
            "profile_includes_setup_and_warmup": True, "server_phases_direct_dispatch_only": True}
    (out / "plan.json").write_text(json.dumps(plan, indent=2) + "\n")
    rows = []
    with cluster(server, out) as endpoints:
        for trial in range(args.rounds):
            cases = [case for case in CASES if ("read1" if case[0] == "read" and case[1] == 1 else case[0]) in args.cases]
            random.Random(trial).shuffle(cases)
            for mode, threads, operations, size in cases:
                env = os.environ.copy()
                env["FHA_BENCH_NAMESPACE"] = "probe" + str(len(rows))
                before, cpu_before = snapshot(counters), cpu()
                command = [str(profile_build / "fha_rpc_bench"), mode, str(threads), str(operations), str(size),
                           *(endpoints if mode == "quorum" else endpoints[:1])]
                call = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
                cpu_after, after = cpu(), snapshot(counters)
                log = out / f"sample-{len(rows):03}.log"
                log.write_text(call.stdout + call.stderr)
                if call.returncode:
                    (out / "failure.json").write_text(json.dumps({"command": command, "returncode": call.returncode, "log": str(log)}, indent=2) + "\n")
                    raise RuntimeError("benchmark failed: " + str(log))
                row = json.loads(call.stdout)
                if row.get("errors"):
                    raise RuntimeError("benchmark reported errors: " + str(log))
                phases, sync_errors, scheduler_errors = phase_summary(before, after)
                row.update(trial=trial, sync_errors=sync_errors, runqueue_measurement_errors=scheduler_errors,
                           server_phases_direct_dispatch_only=True, phases=phases,
                           cpu_delta={key: cpu_after[key] - cpu_before[key] for key in cpu_before},
                           profile_includes_setup_and_warmup=True)
                rows.append(row)
                (out / "raw.json").write_text(json.dumps(rows, indent=2) + "\n")
                print(json.dumps(row), flush=True)
    (out / "summary.json").write_text(json.dumps(summarize(rows), indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
