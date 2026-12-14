"""Four FMetas: staged balancing, FMaster failover, drain and failed-host repair."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(11)]
    servers, masters, metas = [], [], []
    config = root / 'topology.pbtxt'
    lines = ['cluster_id: "schedule-test"']
    for i in range(5):
        disk = root / f'disk-{i}'; disk.mkdir()
        servers.append(Process([BUILD / 'chunk_server', disk, addresses[i], f'--server-id=s{i}'], addresses[i], root / f'server-{i}.log'))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(4):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[7+i]}" }}')
        metas.append(Process([BUILD / 'fmeta', f'--data-dir={root / f"meta-{i}"}', f'--listen={addresses[7+i]}',
                              f'--node-id=m{i}', '--cluster-id=schedule-test', '--config-timeout-ms=5000'], addresses[7+i], root / f'meta-{i}.log'))
    lines += ['metadata { bucket_count: 4 capacity: 1048576', *(f'voter_endpoints: "{a}"' for a in addresses[:5])]
    for shard in range(1, 5):
        lines.append(f'shards {{ id: {shard} root_chunk_id: "{shard:05x}00000000000ff{shard:014x}" buckets {{ begin: {shard-1} end: {shard} }} fmeta_ids: "m0" fmeta_ids: "m1" }}')
    config.write_text('\n'.join(lines + ['}']))
    for i in range(2):
        fha = root / f'master-{i}.pbtxt'
        fha.write_text('\n'.join([f'node_id: "master-{i}"', 'bucket_count: 1', 'capacity: 1048576', 'rpc_timeout_ms: 100',
            'heartbeat_interval_ms: 100', 'election_timeout_ms: 1000',
            *(f'meta_endpoints: "{a}"' for a in addresses[:5]), 'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }']))
        masters.append(Process([BUILD / 'fmaster', f'--data-dir={root / f"master-{i}"}', f'--listen={addresses[5+i]}',
            f'--config={config}', f'--fha-config={fha}', '--heartbeat-interval-ms=100', '--heartbeat-timeout-ms=3000',
            '--probe-timeout-ms=200', '--recovery-interval-ms=60000'], addresses[5+i], root / f'master-{i}.log'))
    settings = root / 'scheduler.pbtxt'
    settings.write_text('enabled: true\nreplicas: 2\nfailure_grace_ms: 1200\ncooldown_ms: 100\noperator_timeout_ms: 20000\n')
    active_master = 0
    observed = {}

    def raw(tool, address, *args):
        return subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=15)

    def call(tool, address, *args):
        r = raw(tool, address, *args)
        assert r.returncode == 0, (tool, args, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def master(*args):
        return call('fmaster_cli', addresses[5+active_master], *args)

    def fha(node, action, shard):
        return call('fha_cli', node, action, shard)

    def eventually(fn, why, timeout=40):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            result = fn()
            if result:
                return result
            time.sleep(.08)
        raise AssertionError((why, observed))

    def state():
        v = master('list'); observed['state'] = v; return v

    def balanced(excluded=(), failure=False):
        v = state(); topology = v['topology']; schedule = topology.get('schedule_state', {})
        if schedule.get('active'):
            return False
        nodes = {m['node_id']: m for m in v['fmetas']}
        hosts = {f'm{i}': 0 for i in range(4) if f'm{i}' not in excluded}
        leaders = dict.fromkeys(hosts, 0)
        for shard in topology['metadata']['shards']:
            ids = shard['fmeta_ids']
            if len(ids) != 2 or any(h not in hosts for h in ids):
                return False
            primary = []
            for host in ids:
                o = nodes[host]
                if not o['online'] or not o['ready'] or o.get('topology_revision') != topology['revision']:
                    return False
                reports = [r for r in o.get('shards', []) if r['shard_id'] == shard['id'] and r.get('manifest_id') and not r.get('error')]
                if len(reports) != 1:
                    return False
                hosts[host] += 1
                if reports[0]['leader']:
                    primary.append(host)
            if len(primary) != 1:
                return False
            leaders[primary[0]] += 1
        return max(hosts.values()) - min(hosts.values()) <= 1 and max(leaders.values()) - min(leaders.values()) <= 1

    blobs = {}
    def verify_blobs():
        v = state()
        for shard, (seq, ids) in blobs.items():
            assigned = next(s['fmeta_ids'] for s in v['topology']['metadata']['shards'] if s['id'] == shard)
            for host in assigned:
                result = raw('fmeta_cli', addresses[7+int(host[1:])], 'blob-chunks', 'logs', seq, '--stale')
                if result.returncode or json.loads(result.stdout)['chunk_ids'] != ids:
                    return False
        return True

    try:
        for p in servers + metas + masters: p.start()
        fha(addresses[5], 'bootstrap', 0); fha(addresses[5], 'campaign', 0)
        eventually(lambda: all(call('fmeta_cli', addresses[7+i], 'status')['ready'] for i in range(2)), 'initial FMeta assignment')
        for shard in range(1, 5):
            fha(addresses[7], 'bootstrap', shard); fha(addresses[7], 'campaign', shard)
        master('space-create', 'logs', 3, 65536, '--placement=single-dc')
        for shard in range(1, 5):
            def create():
                r = raw('fmeta_cli', addresses[7], 'blob-create', 'logs', 3, f'--shard={shard}', f'--request-id=seed-{shard}')
                return json.loads(r.stdout) if r.returncode == 0 else None
            blob = eventually(create, 'space projection')
            blobs[shard] = blob['blob']['seq_id'], [c['chunk_id'] for c in blob['chunks']]
        master('scheduler-set', settings)
        first = eventually(lambda: state()['topology'].get('schedule_state', {}).get('active'), 'first durable operator')
        assert first['kind'] == 'MOVE_HOST', first
        # Kill FMaster with a persisted, unfinished add-before-remove operator.
        masters[0].stop(kill=True); active_master = 1
        def primary():
            r = raw('fha_cli', addresses[6], 'status', 0)
            return r.returncode == 0 and json.loads(r.stdout)['shard']['leader']
        eventually(primary, 'FMaster automatic takeover')
        eventually(lambda: balanced(), 'four-host shard and leader balance')
        assert int(master('schedulers')['schedule_state']['sequence']) >= int(first['id'])
        eventually(verify_blobs, 'all assigned FSMs retain exact Blob/Chunk metadata')
        master('meta-set', 'm0', addresses[7], 'draining')
        eventually(lambda: balanced(('m0',)), 'graceful drain')
        eventually(verify_blobs, 'metadata after drain')
        metas[1].stop(kill=True)
        eventually(lambda: balanced(('m0', 'm1'), True), 'failed host replacement after grace')
        eventually(verify_blobs, 'metadata after host failure')
        # Recovered node can be made eligible again and receive assignments.
        metas[1].start()
        eventually(lambda: balanced(('m0',)), 'recovered node rebalanced')
        eventually(verify_blobs, 'recovered node metadata')
        settings.write_text('enabled: false\n')
        master('scheduler-set', settings)
        before = master('schedulers')['schedule_state']
        time.sleep(1.1)
        assert master('schedulers')['schedule_state'] == before, 'disabled scheduler still progressed'
        print('PASS scheduler: four FMetas, host/leader balance, durable FMaster failover, drain, failure grace, recovery, exact Blob/Chunk replicas, pause')
    finally:
        for p in masters + metas + servers: p.stop()

if __name__ == '__main__':
    keep = os.environ.get('FSTORE_SCHEDULER_ARTIFACT_DIR')
    if keep:
        root = Path(keep); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix='fstore-scheduler-') as directory: verify(Path(directory))
