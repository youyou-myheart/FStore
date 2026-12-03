"""Move all metaspace PGs, including old Paxos roots; recover from stale seeds."""
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def pg(name):
    mask = (1 << 64) - 1
    h = 14695981039346656037
    for b in name.encode():
        h = ((h ^ b) * 1099511628211) & mask
    h = ((h ^ (h >> 30)) * 0xbf58476d1ce4e5b9) & mask
    h = ((h ^ (h >> 27)) * 0x94d049bb133111eb) & mask
    return 9999800 + ((h ^ (h >> 31)) % 200)


def root_at(prefix, target):
    return next(name for i in range(100000) if pg(name := f"{prefix}-{i}") == target)


def verify(root):
    addresses = [endpoint() for _ in range(10)]
    storage, masters, metas = [], [], []
    seed_root, shard_root = root_at("topology", 9999800), root_at("metadata", 9999801)
    topology = root / "topology.pbtxt"
    text = ['cluster_id: "metadata-move"']
    for i in range(6):
        disk = root / f"disk-{i}"; disk.mkdir()
        storage.append(Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}"], addresses[i], root / f"server-{i}.log"))
        dc = "data" if i in (2, 3, 5) else "meta"
        text.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "{dc}" disks {{ id: "d" path: "{disk}" }} }}')
    for i in range(2):
        text.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[8+i]}" }}')
        metas.append(Process([BUILD / "fmeta", f"--data-dir={root / f'meta-{i}'}", f"--listen={addresses[8+i]}", f"--node-id=m{i}",
                              "--cluster-id=metadata-move", "--config-timeout-ms=20000"], addresses[8+i], root / f"meta-{i}.log"))
        config = root / f"master-{i}.pbtxt"
        config.write_text('\n'.join([f'node_id: "master-{i}"', 'bucket_count: 1', 'capacity: 8388608', 'rpc_timeout_ms: 100',
            'heartbeat_interval_ms: 100', 'election_timeout_ms: 1000', 'automatic_election: true', 'kv_fsm: true', 'replicate_configuration: true',
            *(f'meta_endpoints: "{e}"' for e in addresses[:5]), f'shards {{ id: 0 root_chunk_id: "{seed_root}" buckets {{ begin: 0 end: 1 }} }}']))
        masters.append(Process([BUILD / "fmaster", f"--data-dir={root / f'master-{i}'}", f"--listen={addresses[6+i]}", f"--config={topology}",
            f"--fha-config={config}", "--heartbeat-interval-ms=100", "--heartbeat-timeout-ms=1000", "--probe-timeout-ms=100",
            "--recovery-grace-ms=1200", "--recovery-interval-ms=100", "--recovery-rpc-timeout-ms=3000"], addresses[6+i], root / f"master-{i}.log"))
    text += ['metadata { bucket_count: 1 capacity: 8388608', *(f'voter_endpoints: "{e}"' for e in addresses[:5]),
             f'shards {{ id: 1 root_chunk_id: "{shard_root}" buckets {{ begin: 0 end: 1 }} fmeta_ids: "m0" fmeta_ids: "m1" }}', '}']
    topology.write_text('\n'.join(text))
    observed = {}

    def run(tool, address, *args):
        r = subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=25)
        if r.returncode:
            observed[tool] = r.stderr.decode(errors='replace'); return None
        value = json.loads(r.stdout)
        if tool == 'fha_cli' and args[0] == 'status': observed[address] = value['shard']
        return value

    def command(tool, address, *args):
        r = run(tool, address, *args)
        assert r is not None, (tool, args, observed)
        return r

    def eventually(predicate, description, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if value := predicate():
                return value
            time.sleep(.1)
        raise AssertionError((description, observed, [(p.log.name, p.log.read_text(errors='replace')[-1800:]) for p in masters + metas]))

    def fha(i, *args):
        return command('fha_cli', addresses[i], *args)

    def jobs():
        r = run('fmaster_cli', addresses[6], 'recoveries', 'metaspace', 0, 1000)
        if r:
            observed['jobs'] = [(x['pg_id'], x['phase'], x['error']) for x in r['recoveries'] if x['phase'] != 'RECOVERED']
        return r

    def recovered():
        r = jobs()
        return r and len(r['recoveries']) == 200 and all(x['phase'] == 'RECOVERED' for x in r['recoveries'])

    try:
        for process in storage + metas + masters: process.start()
        fha(6, 'bootstrap', 0); fha(6, 'campaign', 0)
        eventually(lambda: (s := run('fmeta_cli', addresses[8], 'status')) and s['ready'], 'FMeta configuration')
        fha(8, 'bootstrap', 1); fha(8, 'campaign', 1)
        eventually(lambda: (s := run('fmaster_cli', addresses[6], 'list')) and all(x['online'] and not x['error'] for x in s['servers']), 'storage health')
        # Keep the user data PG on C/D/F. This test exercises metaspace
        # migration and metadata availability; stopping A/B later must not
        # strand an unrelated, unfinished user PG recovery plan.
        command('fmaster_cli', addresses[6], 'space-create', 'data', 3, 65536, '--placement=single-dc', '--datacenters=data', '--initial-pgs=1')
        data_pg = command('fmaster_cli', addresses[6], 'pg', 'data', 0)['pgs'][0]
        assert {n['server_id'] for n in data_pg['replicas']} == {'s2', 's3', 's5'}
        blob = eventually(lambda: run('fmeta_cli', addresses[8], 'blob-create', 'data', 12, '--shard=1', '--request-id=original'), 'blob creation')
        seq = blob['blob']['seq_id']; ids = [x['chunk_id'] for x in blob['chunks']]
        for i in range(4): fha(8, 'set', 1, f'key-{i}', str(i) * 60000)
        fha(8, 'snapshot', 1)
        retired = eventually(lambda: [p.stem for p in (root / 'disk-2' / '.meta_space').glob('pg-*/*.trash')], 'checkpoint WAL retirement')
        eventually(lambda: (s := run('fha_cli', addresses[7], 'status', 0)) and int(s['shard']['last_applied']) > 0, 'standby bootstrap backup')
        masters[1].stop(kill=True)  # Its backup and Root seed predate every PG move.
        storage[4].stop(kill=True)
        eventually(lambda: (r := jobs()) and any(x['phase'] != 'PREPARING' for x in r['recoveries']), 'metadata recovery started', 40)
        # A real process crash while multiple durable PG plans are active.
        masters[0].stop(kill=True)
        storage[2].stop(kill=True); storage[2].start()
        masters[0].start()
        eventually(recovered, 'all 200 metaspace PGs repaired', 240)
        observed['jobs'] = 'all 200 recovered'
        ledger = (root / 'disk-5' / '.meta_space' / 'retirements').read_bytes()
        for name in retired:
            assert name.encode() in ledger, ('retirement was not propagated', name)
            assert not (root / 'disk-5' / '.meta_space' / f'pg-{pg(name)}' / f'{name}.meta').exists(), ('retired WAL resurrected', name)
        for name in (seed_root, shard_root):
            target = root / 'disk-5' / '.meta_space' / f'pg-{pg(name)}' / f'{name}.meta'
            assert target.is_file(), ('old Root was not moved', target)
        # Keep C,D,F: old physical membership A,B,C,D,E now lacks a quorum.
        masters[0].stop(kill=True)
        storage[0].stop(kill=True); storage[1].stop(kill=True)
        masters[1].start()
        eventually(lambda: (s := run('fha_cli', addresses[7], 'status', 0)) and s['shard']['leader'], 'stale-backup master discovers moved Root', 45)
        for node in metas: node.stop(kill=True)
        for node in metas: node.start()
        leader = eventually(lambda: next((i for i in (8, 9) if (s := run('fha_cli', addresses[i], 'status', 1)) and s['shard']['leader']), None), 'FMeta recovery after PG moves', 45)
        for i in range(4): assert base64.b64decode(fha(leader, 'get', 1, f'key-{i}')['value']).decode() == str(i) * 60000
        got = command('fmeta_cli', addresses[leader], 'blob-chunks', 'data', seq)['chunk_ids']
        assert got == ids, 'allocated Chunk IDs changed after migration'
        extended = eventually(lambda: run('fmeta_cli', addresses[leader], 'allocate', 'data', seq, 'auto', 2, '--request-id=after-move'),
                              'continued allocation through recovered metadata', 30)
        assert len(extended['chunks']) == 2
        print('PASS all metaspace PGs, old Root transfer chain, crash resume, stale bootstrap and continued Blob service')
    finally:
        for process in masters + metas + storage:
            try: process.stop()
            except subprocess.TimeoutExpired: pass


if __name__ == '__main__':
    if path := os.getenv('FSTORE_METADATA_RECOVERY_ARTIFACTS'):
        root = Path(path); root.mkdir(parents=True, exist_ok=True); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix='fstore-metadata-recovery-') as directory: verify(Path(directory))
