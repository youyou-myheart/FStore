#!/usr/bin/env python3
"""Check actual written Chunk distribution across a normal Space's PGs."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import resource
import statistics

import pool_onebox as bench


def summarize(counts, pg_ids):
    values = [counts[pg] for pg in pg_ids]
    mean = statistics.mean(values)
    return {'chunks': sum(values), 'bound_pgs': len(values),
            'used_pgs': sum(value != 0 for value in values),
            'min': min(values), 'max': max(values), 'mean': mean,
            'max_relative_deviation_percent': 100 * max(abs(value - mean) for value in values) / mean,
            'coefficient_of_variation_percent': 100 * statistics.pstdev(values) / mean,
            'histogram': dict(sorted(Counter(values).items())),
            'chunks_per_pg': {pg: counts[pg] for pg in pg_ids}}


def descriptor_snapshot(cluster):
    result = {}
    for record in cluster.manifest['processes']:
        if 'disks' not in record: continue
        process = Path('/proc') / str(record['pid'])
        result[record['id']] = {'open_descriptors': sum(1 for _ in (process / 'fd').iterdir()),
                               'limit': next(line for line in (process / 'limits').read_text().splitlines() if line.startswith('Max open files'))}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-dir', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True, help='Must not exist')
    parser.add_argument('--servers', type=int, choices=[5, 6], default=6,
                        help='6 avoids the observed per-process 16384 descriptor limit at this data size')
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    bench.save(args.output / 'environment.json', {'servers': args.servers, 'fmetas': 2, 'data_replicas': 3,
        'metaspace_replicas': 5, 'pgs': 200, 'chunk_bytes': 65536, 'threads': 8, 'append_sync': 'always',
        'nofile_soft_hard': resource.getrlimit(resource.RLIMIT_NOFILE),
        'cpu_quota': Path('/sys/fs/cgroup/cpu.max').read_text().strip(),
        'memory_limit': Path('/sys/fs/cgroup/memory.max').read_text().strip()})
    with bench.cluster(args.build_dir.resolve(), args.output, 'distribution', 'always', servers=args.servers) as c:
        bench.create_space(c, 'unused-zero', 65536)
        space = json.loads(c.master_command('space-create', 'data', 3, 65536,
                                           '--placement=single-dc', '--initial-pgs=200'))['space']
        assert space['id'] == 1
        bench.create_pool(c, 'ordinary', 'data', 4)
        bench.create_pool(c, 'shared', 'data', 2)
        before = bench.ready(c, 6)
        bench.save(args.output / 'topology-before.json', before)
        # This fresh deployment reserves PG 0..36 for unused-zero; obtain the
        # actual bound set from FMaster rather than deriving it from returned IDs.
        listing = json.loads(c.master_command('pgs', 'data', 0, 1000))
        bench.save(args.output / 'pgs-before.json', listing)
        pg_ids = {int(pg['id']) for pg in listing['pgs'] if pg['active']}
        assert len(pg_ids) == space['bound_pgs'] == 200
        pg_ids = sorted(pg_ids)
        totals = Counter()
        pool_counts = defaultdict(Counter)
        all_ids = set()
        expected_files = defaultdict(set)
        steps = []
        cases = [('ordinary-large', 'ordinary', 1024, 16),
                 ('shared-large', 'shared', 512, 16),
                 ('ordinary-small', 'ordinary', 1024, 1)]
        try:
            for label, pool, blobs, chunks in cases:
                print(f'Starting {label}: {blobs * chunks} Chunks, 8 workers, full three-replica verification', flush=True)
                report = bench.bench(c, args.output, label, pool, 'data', 8, blobs, chunks, 65536, label, timeout=600)
                for route in report['routes']:
                    identifier, pg = route['chunkId'], route['pg'].get('id', 0)
                    assert pg in pg_ids and identifier not in all_ids
                    all_ids.add(identifier); totals[pg] += 1; pool_counts[pool][pg] += 1
                    for replica in route['pg']['replicas']:
                        expected_files[replica['serverId']].add(identifier)
                step = summarize(totals, pg_ids); step['after'] = label; steps.append(step)
                bench.save(args.output / 'progress.json', steps)
                bench.save(args.output / (label + '-descriptors.json'), descriptor_snapshot(c))
                print(json.dumps({k: v for k, v in step.items() if k != 'chunks_per_pg'}), flush=True)
            # Independent disk census: each logical Chunk counts once, while
            # every one of its three routed physical files must be present.
            actual_copies = Counter()
            on_disk_ids = set()
            for record in c.manifest['processes']:
                if 'disks' not in record: continue
                files = list(Path(record['data_dir']).glob('*/*.open'))
                identifiers = {path.stem for path in files}
                assert identifiers == expected_files[record['id']]
                for path in files:
                    assert path.stat().st_size == 65536
                    identifier = path.stem
                    assert int(identifier[12:14], 16) == space['id']
                    pg = bench.hash_index(int(identifier[14:], 16)) % 10000000
                    assert pg in pg_ids
                    actual_copies[pg] += 1; on_disk_ids.add(identifier)
            assert on_disk_ids == all_ids
            assert actual_copies == Counter({pg: count * 3 for pg, count in totals.items()})
            after = c.snapshot()
            bench.save(args.output / 'topology-after.json', after)
            result = summarize(totals, pg_ids)
            result['pool_distributions'] = {pool: summarize(counts, pg_ids) for pool, counts in pool_counts.items()}
            result['physical_replicas'] = sum(actual_copies.values())
            result['logical_bytes'] = len(all_ids) * 65536
            result['all_replicas_full_read_verified'] = True
            result['disk_census_matches_routes'] = True
            result['cases'] = [{'label': label, 'pool': pool, 'blobs': blobs, 'chunks_per_blob': chunks} for label, pool, blobs, chunks in cases]
            bench.save(args.output / 'distribution-summary.json', result)
            print(json.dumps({k: v for k, v in result.items() if k not in ('chunks_per_pg', 'pool_distributions', 'cases')}, indent=2), flush=True)
        except BaseException:
            bench.save(args.output / 'failed-state.json', c.snapshot())
            bench.save(args.output / 'failed-descriptors.json', descriptor_snapshot(c))
            raise


if __name__ == '__main__':
    main()
