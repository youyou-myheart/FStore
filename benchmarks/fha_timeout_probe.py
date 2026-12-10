#!/usr/bin/env python3
"""Correlate intermittent FHA RPC timeouts in an isolated named-space onebox.

No production source/binary is changed. Requires a current Unix Makefiles build.
Use tmpfs for live trace rings: filesystem-backed first-touch faults can themselves
cause millisecond stalls. Traces are copied to the output after servers stop.
This is a diagnostic run, not a performance acceptance benchmark.
"""
import argparse
import collections
import hashlib
import importlib
import json
import mmap
import os
from pathlib import Path
import shlex
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
import traceback

from fha_latency_probe import replace_once, compiler

MAGIC = 0x4653545452414345
CAPACITY = 16384
THREADS = 64
SLOT_BYTES = 64 + CAPACITY * 64
TRACE_BYTES = 64 + THREADS * SLOT_BYTES


def build_profile(repo, build, out):
    out.mkdir(parents=True, exist_ok=False)
    trace=repo/'benchmarks/diagnostics/timeout_trace.hpp'
    h=(repo/'src/common/rpc/async_rpc.hpp').read_text()
    h=replace_once(h,'#include "common/async.hpp"','#include "common/async.hpp"\n#include "'+str(trace)+'"')
    h=replace_once(h,'        launch_(this); started_ = true;','        controller_.set_log_id(timeout_trace::fresh()); timeout_trace::event(controller_.log_id(),1,0,0,0,0,timeout_trace::now(CLOCK_REALTIME));\n        launch_(this); started_ = true;')
    h=replace_once(h,'        completed_ = true;','        timeout_trace::event(controller_.log_id(),3,controller_.ErrorCode());\n        completed_ = true;')
    h=replace_once(h,'    void Run() override { loop_.post(resume_); }','    void Run() override { timeout_trace::event(controller_.log_id(),2,controller_.ErrorCode(),0,0,0,timeout_trace::now(CLOCK_REALTIME)); loop_.post(resume_); }')
    (out/'async_rpc.hpp').write_text(h)
    s=(repo/'src/fha/fha_storage_rpc.cpp').read_text()
    s=replace_once(s,'#include "common/rpc/async_rpc.hpp"','#include "'+str(out/'async_rpc.hpp')+'"')
    s=replace_once(s,'    auto& call = *static_cast<brpc::Controller*>(controller);','    auto& call = *static_cast<brpc::Controller*>(controller);\n    timeout_trace::event(call.log_id(),4,key,bytes,ordered?ordered->offset():0);')
    s=replace_once(s,'        job->bytes = bytes;','        timeout_trace::event(call->log_id(),5,lane,worker.pending.load());\n        job->bytes = bytes;')
    s=replace_once(s,'                auto& worker = *command->worker;\n                {','                auto& worker = *command->worker;\n                const auto trace=command->call->log_id();timeout_trace::Scope trace_scope(trace);timeout_trace::event(trace,6);\n                {')
    s=replace_once(s,'            auto& worker = *command->worker;\n            {','            auto& worker = *command->worker;\n            const auto trace=command->call->log_id();timeout_trace::Scope trace_scope(trace);timeout_trace::event(trace,7,written);\n            {')
    s=replace_once(s,'            command->worker->order(job);','            timeout_trace::event(command->call->log_id(),6);\n            command->worker->order(job);')
    # Covers both ordinary and ordered operation completion, before reply closure.
    if s.count('catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }') != 2:
        raise RuntimeError("probe anchor changed: expected direct and ordered operation completion")
    s=s.replace('catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }','catch (...) { command->call->SetFailed("metadata I/O could not construct a response"); }\n                    timeout_trace::event(trace,8,command->response->status().code());')
    s=replace_once(s,'std::destroy_at(command); worker.release(job);','timeout_trace::event(trace,9);std::destroy_at(command); worker.release(job);')
    s=replace_once(s,'            std::destroy_at(command);\n            worker.release(job);','            timeout_trace::event(trace,9);std::destroy_at(command);\n            worker.release(job);')
    s=replace_once(s,'                            store->append_batch(first.chunk_id(), std::span(requests).first(count));','                            timeout_trace::event(0,11,count);\n                            store->append_batch(first.chunk_id(), std::span(requests).first(count));\n                            timeout_trace::event(0,12,count);')
    s=replace_once(s,'        void Run() override { done.store(true, std::memory_order_release); signal.notify(); }','        void Run() override { timeout_trace::event(call.log_id(),2,call.ErrorCode(),0,0,0,timeout_trace::now(CLOCK_REALTIME)); done.store(true, std::memory_order_release); signal.notify(); }')
    s=replace_once(s,'        void finish() override { brpc::Join(call.call_id()); owner.after(call); check_response(call, response); }','        void finish() override { timeout_trace::event(call.log_id(),3,call.ErrorCode()); brpc::Join(call.call_id()); timeout_trace::event(call.log_id(),13); owner.after(call); check_response(call, response); }')
    s=replace_once(s,'    pending->started = true;','    pending->call.set_log_id(timeout_trace::fresh());timeout_trace::event(pending->call.log_id(),1,offset,data.size(),0,0,timeout_trace::now(CLOCK_REALTIME));\n    pending->started = true;')
    p=out/'fha_storage_rpc.cpp';p.write_text(s)
    flags={}
    for line in (build/'src/fha/CMakeFiles/fha_storage_rpc.dir/flags.make').read_text().splitlines():
        if ' = ' in line:
            key, value = line.split(' = ', 1)
            flags[key] = shlex.split(value)
    base=[compiler(build,'CXX'),*flags.get('CXX_DEFINES',[]),*flags['CXX_INCLUDES'],*flags['CXX_FLAGS'],'-Wall','-Wextra','-Werror']
    obj=out/'fha_storage_rpc.cpp.o';subprocess.run(base+['-c',str(p),'-o',str(obj)],check=True)
    lib=out/'libfha_storage_rpc.a';shutil.copy2(build/'src/fha/libfha_storage_rpc.a',lib);subprocess.run(['ar','r',str(lib),str(obj)],check=True)
    sync=out/'timeout_sync.o';subprocess.run(base+['-c',str(repo/'benchmarks/diagnostics/timeout_sync.cpp'),'-o',str(sync)],check=True)
    for entry in build.iterdir():
        if entry.is_file() and entry.stat().st_mode & 0o111 and not (out/entry.name).exists():
            (out/entry.name).symlink_to(entry)
    for folder,target in [('src/fserver','chunk_server'),('src/fmeta','fmeta'),('src/fmaster','fmaster')]:
        cmd=shlex.split((build/folder/f'CMakeFiles/{target}.dir/link.txt').read_text())
        cmd=[x for x in cmd if not x.startswith('-Wl,--dependency-file=')]
        cmd[cmd.index('-o')+1]=str(out/target)
        cmd=[str(lib) if x.endswith('/libfha_storage_rpc.a') else x for x in cmd]
        cmd.insert(1,str(sync));cmd.insert(1,'-Wl,--export-dynamic')
        (out/target).unlink(missing_ok=True);subprocess.run(cmd,cwd=build/folder,check=True);print('built',target,flush=True)


def trace_slots(path, data):
    if len(data) != TRACE_BYTES:
        raise ValueError(f"invalid trace size: {path}")
    magic, slots = struct.unpack_from("2Q", data)
    if magic != MAGIC or slots > THREADS:
        raise ValueError(f"invalid trace or exhausted thread slots: {path} ({slots})")
    for index in range(slots):
        offset = 64 + index * SLOT_BYTES
        count, tid = struct.unpack_from("2Q", data, offset)
        yield offset, count, tid


def save_traces(source, destination):
    # Called after all producers exit. Keep sparse files sparse; only ring
    # headers and written records need to be copied from shared memory.
    destination.mkdir()
    for path in source.glob("*.bin"):
        with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
            with (destination / path.name).open("wb") as output:
                output.truncate(len(data))
                output.write(data[:64])
                for offset, count, _ in trace_slots(path, data):
                    output.seek(offset)
                    output.write(data[offset:offset + 64 + min(count, CAPACITY) * 64])


def analyze(root, slow_ms=10):
    calls, syncs, counts = collections.defaultdict(list), [], []
    paths = list((root / "traces").glob("*.bin"))
    if not paths:
        raise ValueError(f"no trace files in {root / 'traces'}")
    for path in paths:
        pid = int(path.stem)
        with path.open("rb") as f, mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as data:
            for offset, count, tid in trace_slots(path, data):
                counts.append({"pid": pid, "tid": tid, "events": count})
                pending = None
                for i in range(max(0, count - CAPACITY), count):
                    at, identity, kind, a, b, c, d, e = struct.unpack_from(
                        "8Q", data, offset + 64 + (i % CAPACITY) * 64)
                    row = dict(at=at, pid=pid, tid=tid, id=identity, kind=kind,
                               a=a, b=b, c=c, d=d, e=e)
                    if kind == 20:
                        pending = row
                    elif kind == 21 and pending:
                        valid_delay = d != 2**64 - 1 and pending['d'] != 2**64 - 1
                        syncs.append(dict(pid=pid, tid=tid, id=identity, at=pending['at'],
                            ms=(at - pending['at']) / 1e6, cpu_ms=(c - pending['c']) / 1e6,
                            runqueue_ms=(d - pending['d']) / 1e6 if valid_delay else None,
                            fd=a, full=bool(pending['b']), error=e if b else 0))
                        pending = None
                    elif identity:
                        calls[identity].append(row)
    slow, completed, errors = [], 0, collections.Counter()
    for identity, rows in calls.items():
        phases = {row['kind']: row for row in rows}
        if 1 not in phases or 2 not in phases:
            continue
        completed += 1
        elapsed = (phases[2]['at'] - phases[1]['at']) / 1e6
        error = phases[2]['a']
        if error:
            errors[error] += 1
        if elapsed < slow_ms and not error:
            continue
        row = dict(id=identity, pid=phases[1]['pid'], tid=phases[1]['tid'],
                   at=phases[1]['at'], rpc_ms=elapsed, error=error)
        if phases[1]['e'] and phases[2]['e']:
            row['clock_delta_ms'] = (phases[2]['e'] - phases[1]['e']) / 1e6 - elapsed
        for name, start, end in [
            ('ingress_ms', 1, 4), ('admission_ms', 4, 5), ('queue_ms', 5, 6),
            ('operation_ms', 6, 8), ('reply_ms', 8, 9), ('egress_ms', 8, 2),
            ('resume_ms', 2, 3), ('join_ms', 3, 13),
        ]:
            if start in phases and end in phases:
                row[name] = (phases[end]['at'] - phases[start]['at']) / 1e6
        # egress includes reply: callbacks can occur before the server's done
        # closure returns. resume is lazy minority draining for PendingWrite,
        # not necessarily time spent waiting by the successful quorum caller.
        row['events'] = sorted(rows, key=lambda event: event['at'])
        slow.append(row)
    slow.sort(key=lambda row: row['rpc_ms'], reverse=True)
    syncs.sort(key=lambda row: row['ms'], reverse=True)
    result = dict(calls=len(calls), completed_calls=completed, errors=dict(errors),
                  thread_counts=counts, wrapped_rings=sum(c['events'] > CAPACITY for c in counts),
                  slow_calls=slow, slow_syncs=syncs[:100], syncs=len(syncs))
    (root / 'analysis.json').write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps(dict(case=str(root), completed_calls=completed, errors=dict(errors),
                          wrapped_rings=result['wrapped_rings'],
                          max_rpc_ms=max((r['rpc_ms'] for r in slow), default=None),
                          max_sync_ms=max((r['ms'] for r in syncs), default=None))), flush=True)
    return result


def run_case(scenario, build, root, trace, writers, operations, size):
    root.mkdir()
    original_process, original_popen = scenario.Process, subprocess.Popen
    old_env = os.environ.get('FSTORE_TIMEOUT_TRACE_DIR')
    os.environ['FSTORE_TIMEOUT_TRACE_DIR'] = str(trace)
    endpoints, processes, loads, files, samples = [], [], [], [], []
    stop = threading.Event()

    class Process(original_process):
        def __init__(self, command, address, log):
            if Path(command[0]).name == 'chunk_server' and address not in endpoints:
                endpoints.append(address)
            super().__init__(command, address, log)
            processes.append(self)

    def popen(command, *args, **kwargs):
        # Normal, durable Chunk append traffic, no sleeps/fault injection.
        # Start exactly when the existing integration test starts its SDK.
        if writers and Path(command[0]).name == 'named_space_sdk_test':
            for i, address in enumerate(endpoints):
                output = (root / f'load-{i}.log').open('w')
                files.append(output)
                loads.append(original_popen([build / 'chunk_bench', 'append', str(writers),
                    str(operations), str(size), address], stdout=output, stderr=output))
        return original_popen(command, *args, **kwargs)

    def collect():
        cpu = Path('/sys/fs/cgroup/cpu.stat')
        while not stop.is_set():
            samples.append(dict(monotonic_ns=time.monotonic_ns(), realtime_ns=time.time_ns(),
                                cpu=cpu.read_text() if cpu.exists() else None))
            stop.wait(.1)

    scenario.Process, subprocess.Popen = Process, popen
    sampler = threading.Thread(target=collect)
    sampler.start()
    begin = time.monotonic()
    result = {}
    try:
        scenario.verify(root)
        result['passed'] = True
    except Exception as error:
        traceback.print_exc()
        result.update(passed=False, error=repr(error))
    finally:
        stop.set()
        sampler.join()
        scenario.Process, subprocess.Popen = original_process, original_popen
        # verify has its own finally; also stop processes created before it
        # entered that block (e.g. a failed startup).
        for process in processes:
            process.stop()
        for process in loads:
            if process.poll() is None:
                process.kill()
            process.wait()
        for output in files:
            output.close()
        if old_env is None:
            os.environ.pop('FSTORE_TIMEOUT_TRACE_DIR', None)
        else:
            os.environ['FSTORE_TIMEOUT_TRACE_DIR'] = old_env
        result.update(seconds=time.monotonic() - begin, writers_per_server=writers,
                      operations_per_writer=operations, payload_bytes=size,
                      endpoints=endpoints, load_exit_codes=[p.returncode for p in loads])
        (root / 'cpu.json').write_text(json.dumps(samples) + '\n')
        (root / 'result.json').write_text(json.dumps(result, indent=2) + '\n')
        save_traces(trace, root / 'traces')
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    build_parser = commands.add_parser('build', help='link isolated diagnostic executables')
    build_parser.add_argument('build', type=Path)
    build_parser.add_argument('--output', required=True, type=Path)
    run_parser = commands.add_parser('run', help='run the existing named-space onebox assertions')
    run_parser.add_argument('profile', type=Path)
    run_parser.add_argument('--output', required=True, type=Path)
    run_parser.add_argument('--trace-root', type=Path, default=Path('/dev/shm'))
    run_parser.add_argument('--rounds', type=int, default=1)
    run_parser.add_argument('--writers', type=int, default=0)
    run_parser.add_argument('--operations', type=int, default=8192)
    run_parser.add_argument('--bytes', type=int, default=4096)
    analysis_parser = commands.add_parser('analyze', help='analyze saved traces without running services')
    analysis_parser.add_argument('case', type=Path)
    analysis_parser.add_argument('--slow-ms', type=float, default=10)
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[1]
    if args.command == 'build':
        build, out = args.build.resolve(), args.output.resolve()
        if not (build / 'src/fha/CMakeFiles/fha_storage_rpc.dir/flags.make').exists():
            parser.error('requires an up-to-date Unix Makefiles build')
        build_profile(repo, build, out)
        inputs = [repo / 'src/common/rpc/async_rpc.hpp', repo / 'src/fha/fha_storage_rpc.cpp',
                  Path(__file__).resolve(), *(repo / 'benchmarks/diagnostics').glob('timeout*')]
        (out / 'sources.json').write_text(json.dumps({str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                                                     for p in inputs}, indent=2) + '\n')
    elif args.command == 'analyze':
        analyze(args.case.resolve(), args.slow_ms)
    else:
        if args.rounds < 1 or args.writers < 0 or args.operations < 1 or not 0 < args.bytes <= 8 * 1024**2:
            parser.error('rounds/operations/bytes must be positive; writers must be nonnegative; bytes <= 8 MiB')
        profile, out = args.profile.resolve(), args.output.resolve()
        if not (profile / 'timeout_sync.o').exists():
            parser.error('profile must be produced by this tool; regular binaries have no traces')
        out.mkdir(parents=True, exist_ok=False)
        sys.path.insert(0, str(repo / 'tests/integration'))
        saved_argv, sys.argv = sys.argv, [sys.argv[0], str(profile)]
        try:
            scenario = importlib.import_module('named_space_onebox')
        finally:
            sys.argv = saved_argv
        for i in range(args.rounds):
            root = out / f'run-{i}'
            with tempfile.TemporaryDirectory(prefix='fstore-timeout-', dir=args.trace_root) as directory:
                result = run_case(scenario, profile, root, Path(directory), args.writers, args.operations, args.bytes)
            analysis = analyze(root)
            print(json.dumps(dict(round=i, **result)), flush=True)
            # Stop and retain the first timeout even if the scenario recovered.
            if not result['passed'] or analysis['errors'].get(1008):
                return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
