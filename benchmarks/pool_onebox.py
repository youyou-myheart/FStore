#!/usr/bin/env python3
"""Disposable real Pool data-I/O benchmark. Results/logs survive; test Chunk files do not."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile
import time
from contextlib import contextmanager
from collections import Counter

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location('pool_bench_onebox', ROOT / 'tools/onebox.py')
onebox = importlib.util.module_from_spec(spec)
spec.loader.exec_module(onebox)


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + '\n')


def ready(cluster, count):
    deadline = time.monotonic() + 45
    stable = None
    since = time.monotonic()
    while time.monotonic() < deadline:
        state = json.loads(cluster.master_command('list'))
        shards = state['topology']['metadata']['shards']
        reports = {r['node_id']: r for r in state['fmetas']}
        healthy = len(shards) == count
        leaders = []
        for shard in shards:
            chosen = []
            for host in shard['fmeta_ids']:
                report = reports.get(host, {})
                healthy = healthy and report.get('online') and report.get('ready') and not report.get('error') and report.get('topology_revision') == state['topology']['revision']
                entries = [r for r in report.get('shards', []) if int(r['shard_id']) == int(shard['id'])]
                healthy = healthy and not shard.get('provisioning') and len(entries) == 1 and not entries[0].get('error') and bool(entries[0].get('manifest_id'))
                if entries and entries[0]['leader']: chosen.append((host, entries[0]['slot']))
            healthy = healthy and len(chosen) == 1
            leaders.extend(chosen)
        identity = (state['topology']['revision'], tuple(leaders)) if healthy else None
        if identity != stable or identity is None: stable = identity; since = time.monotonic()
        if stable and time.monotonic() - since >= 2: return state
        time.sleep(.1)
    raise RuntimeError('Pool Shards did not become stably ready: ' + json.dumps(state))


@contextmanager
def cluster(build, output, label, sync, servers=5):
    with tempfile.TemporaryDirectory(prefix=f'cluster-{label}-', dir=output) as temporary:
        with onebox.Cluster(Path(temporary)).locked() as c:
            c.initialize(build, servers, 1)
            for record in c.manifest['processes']:
                if 'disks' in record:
                    record['command'].append(f'--append-sync={sync}')
            c.save()
            try:
                c.up()
                save(output / f'{label}-manifest.json', c.manifest)
                yield c
            finally:
                c.down()
                logs = output / f'{label}-logs'; logs.mkdir(exist_ok=True)
                for record in c.manifest['processes']:
                    source = Path(record['log'])
                    if source.exists(): shutil.copy2(source, logs / source.name)


def create_space(c, name, capacity):
    return json.loads(c.master_command('space-create', name, 3, capacity, '--placement=single-dc', '--initial-pgs=37'))['space']


def create_pool(c, name, space, shards):
    return json.loads(c.master_command('pool-create', name, space, f'--shards={shards}'))['pool']


def hash_index(value):
    mask = (1 << 56) - 1
    value = ((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9) & mask
    value = ((value ^ (value >> 27)) * 0x94d049bb133111eb) & mask
    return value ^ (value >> 31)


def physical_check(c, report):
    replicas = 0
    nodes = {p['id']: p for p in c.manifest['processes'] if 'disks' in p}
    # User writes have finished; index metadata names once instead of walking
    # the same metadata directories for every user Chunk/replica.
    metadata_names = {name: {path.name for path in (Path(record['data_dir']) / '.meta_space').rglob('*.meta')}
                      for name, record in nodes.items()}
    voters = set(json.loads(c.master_command('list'))['topology']['metadata']['voter_endpoints'])
    system_files = 0
    for route in report['routes']:
        identifier = route['chunkId']
        assert len(identifier) == 32 and identifier == f'{int(identifier, 16):032x}'
        space_id, pg = int(identifier[16:18], 16), hash_index(int(identifier[18:], 16)) % 10000000
        assert space_id == report['space'].get('id', 0) and space_id != 255
        assert pg == route['pg'].get('id', 0) and pg < 9999800
        targets = {r['serverId'] for r in route['pg']['replicas']}
        assert len(targets) == report['space']['spec']['replicas'] == 3
        for name, record in nodes.items():
            disk = Path(record['data_dir'])
            path = disk / identifier[:2] / (identifier + '.open')
            assert path.exists() == (name in targets), (identifier, name, targets)
            if name in targets:
                assert path.stat().st_size == int(report['space']['spec']['chunkSize'])
                assert int(os.getxattr(path, 'user.chunkstore.capacity')) == path.stat().st_size
                replicas += 1
            assert identifier + '.meta' not in metadata_names[name]
    for record in nodes.values():
        directory = Path(record['data_dir']) / '.meta_space'
        assert not list(directory.glob('*.meta'))
        files = list(directory.glob('pg-*/*.meta'))
        if record['endpoint'] not in voters:
            assert not files
            continue
        assert files and all(9999800 <= int(p.parent.name[3:]) < 10000000 for p in files)
        for p in files:
            assert len(p.stem) == 32 and p.stem == f'{int(p.stem, 16):032x}' and p.stem[16:18] == 'ff'
            assert int(p.parent.name[3:]) == 9999800 + hash_index(int(p.stem[18:], 16)) % 200
        assert any(int(p.stem[:5], 16) > 0 for p in files)
        assert any(p.name == '0000000000000000ff00000000000000.meta' for p in files)
        system_files += len(files)
    return {'physical_replicas_checked': replicas, 'fha_files_in_metaspace_pgs': system_files,
            'user_data_outside_metaspace': True, 'capacity_xattrs_correct': True}


def bench(c, output, label, pool, space, threads, blobs, chunks, append_bytes, tag, timeout=240):
    command = [str(Path(c.manifest['build_dir']) / 'pool_bench'), c.record('master')['endpoint'],
               pool, space, str(threads), str(blobs), str(chunks), str(append_bytes), tag]
    begin = time.monotonic()
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, env=c.environment())
    (output / f'{label}.stderr').write_text(result.stderr)
    if result.returncode:
        save(output / f'{label}-failed-state.json', c.snapshot())
        raise RuntimeError(f'{label}: {result.stderr}')
    report = json.loads(result.stdout)
    distribution = Counter(r['pg'].get('id', 0) for r in report['routes'])
    bound = report['space']['boundPgs']
    report['pg_distribution'] = {'bound_pgs': bound, 'used_pgs': len(distribution),
        'unused_pgs': bound - len(distribution), 'chunks_per_pg': dict(sorted(distribution.items())),
        'min_chunks_per_bound_pg': 0 if len(distribution) < bound else min(distribution.values()),
        'max_chunks_per_bound_pg': max(distribution.values())}
    report['command'] = command; report['process_wall_seconds'] = time.monotonic() - begin
    report['filesystem_verification'] = physical_check(c, report)
    save(output / f'{label}.json', report)
    append = report['phases'][2]
    print(json.dumps({'run': label, 'space_id': report['space'].get('id', 0),
        'chunks': report['chunks'], 'append_mib_s': report['append_mib_per_second'],
        'append_p99_us': append['p99_us'], 'durable_e2e_mib_s': report['end_to_end_durable_mib_per_second'],
        'replicas_verified': report['filesystem_verification']['physical_replicas_checked'],
        'pgs_used': len(distribution), 'max_chunks_per_pg': max(distribution.values())}), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True, help='Must not exist')
    parser.add_argument('--rounds', type=int, default=3)
    parser.add_argument('--capacity-mib', type=int, default=64)
    parser.add_argument('--verify-only', action='store_true')
    parser.add_argument('--sync-modes', choices=['always', 'none'], nargs='+', default=['always', 'none'])
    args = parser.parse_args()
    if not 1 <= args.rounds <= 5 or not 1 <= args.capacity_mib <= 128: parser.error('rounds 1..5, capacity-mib 1..128')
    args.output.mkdir(parents=True, exist_ok=False)
    build = args.build_dir.resolve()
    save(args.output / 'environment.json', {'uname': list(os.uname()), 'cpu_count_affinity': len(os.sched_getaffinity(0)),
        'cpu_quota': Path('/sys/fs/cgroup/cpu.max').read_text().strip(),
        'memory_limit': Path('/sys/fs/cgroup/memory.max').read_text().strip(),
        'cpu_model': next(line for line in Path('/proc/cpuinfo').read_text().splitlines() if line.startswith('model name')),
        'append_bytes': 131072, 'ack_policy': 'all 3 replicas', 'fha_storage_replicas': 5,
        'network': 'loopback baidu_std', 'fserver_max_concurrency': 64,
        'fserver_rate_mib_s': 256, 'worker_poll': 'sleep', 'filesystem': 'shared host filesystem; all FServers on one host',
        'note': 'No power-loss test; sync=none append acknowledges page cache. Durable e2e includes explicit SyncChunk.'})
    checks = []
    with cluster(build, args.output, 'correctness', 'always') as c:
        zero = create_space(c, 'space-zero', 262144); other = create_space(c, 'space-other', 524288)
        assert zero['id'] == 0 and other['id'] == 1
        for pool, space in [('zero', 'space-zero'), ('shared', 'space-zero'), ('other', 'space-other')]: create_pool(c, pool, space, 1)
        save(args.output / 'correctness-topology.json', ready(c, 3))
        for pool, space in [('zero', 'space-zero'), ('shared', 'space-zero'), ('other', 'space-other')]:
            checks.append(bench(c, args.output, 'check-' + pool, pool, space, 2, 4, 3, 131072, 'same-names'))
        identifiers = [r['chunkId'] for report in checks for r in report['routes']]
        assert len(identifiers) == len(set(identifiers))
        save(args.output / 'correctness-summary.json', {'chunks': len(identifiers), 'replicas': 3 * len(identifiers),
            'space_ids': [report['space'].get('id', 0) for report in checks], 'shared_space_isolated_ids': True})
    if args.verify_only: return
    summary = []
    for mode in args.sync_modes:
        with cluster(build, args.output, mode, mode) as c:
            create_space(c, 'unused-zero', 262144)
            space = create_space(c, 'user-data', args.capacity_mib * 1048576)
            assert space['id'] == 1
            create_pool(c, 'ordinary', 'user-data', 4)
            save(args.output / f'{mode}-topology.json', ready(c, 4))
            samples = {1: [], 8: []}
            for iteration in range(args.rounds):
                for concurrency in ([1, 8] if iteration % 2 == 0 else [8, 1]):
                    label = f'{mode}-c{concurrency}-r{iteration + 1}'
                    result = bench(c, args.output, label, 'ordinary', 'user-data', concurrency, 8, 2, 131072, label)
                    result['sync_mode'] = mode; samples[concurrency].append(result)
            for concurrency, results in samples.items():
                med = lambda fn: statistics.median(fn(r) for r in results)
                summary.append({'sync': mode, 'concurrency': concurrency, 'runs': len(results),
                    'logical_mib_per_run': results[0]['logical_bytes'] / 1048576,
                    'append_mib_s_median': med(lambda r: r['append_mib_per_second']),
                    'append_mib_s_min': min(r['append_mib_per_second'] for r in results),
                    'append_mib_s_max': max(r['append_mib_per_second'] for r in results),
                    'append_ops_s_median': med(lambda r: r['phases'][2]['ops_per_second']),
                    'append_p50_us_median': med(lambda r: r['phases'][2]['p50_us']),
                    'append_p99_us_median': med(lambda r: r['phases'][2]['p99_us']),
                    'durable_e2e_mib_s_median': med(lambda r: r['end_to_end_durable_mib_per_second']),
                    'metadata_phase_ms_median': med(lambda r: r['phases'][0]['seconds'] * 1000),
                    'create_phase_ms_median': med(lambda r: r['phases'][1]['seconds'] * 1000),
                    'append_phase_ms_median': med(lambda r: r['phases'][2]['seconds'] * 1000),
                    'sync_phase_ms_median': med(lambda r: r['phases'][3]['seconds'] * 1000)})
            save(args.output / 'summary.json', summary)
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == '__main__': main()
