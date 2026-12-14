"""Pools sharing a Space and distributed KV: real automatic provisioning and failover."""
import json
import os
from pathlib import Path
import select
import shutil
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(11)]
    servers, masters, metas = [], [], []
    topology = root / 'topology.pbtxt'
    lines = ['cluster_id: "named-test"']
    for i in range(5):
        disk = root / f'disk-{i}'; disk.mkdir()
        servers.append(Process([BUILD / 'chunk_server', disk, addresses[i], f'--server-id=s{i}'],
                               addresses[i], root / f'server-{i}.log'))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(4):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[7+i]}" }}')
        metas.append(Process([BUILD / 'fmeta', f'--data-dir={root / f"meta-{i}"}', f'--listen={addresses[7+i]}',
                              f'--node-id=m{i}', '--cluster-id=named-test', '--config-timeout-ms=10000'],
                             addresses[7+i], root / f'meta-{i}.log'))
    lines += ['metadata { routing_version: 2 capacity: 1048576 fsm_byte_limit: 33554432 proposal_byte_limit: 2097152',
              *(f'voter_endpoints: "{a}"' for a in addresses[:5]), '}']
    topology.write_text('\n'.join(lines))
    for i in range(2):
        fha = root / f'master-{i}.pbtxt'
        fha.write_text('\n'.join([f'node_id: "master-{i}"', 'bucket_count: 1', 'capacity: 1048576', 'rpc_timeout_ms: 100',
            'heartbeat_interval_ms: 100', 'election_timeout_ms: 1000',
            *(f'meta_endpoints: "{a}"' for a in addresses[:5]), 'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }']))
        masters.append(Process([BUILD / 'fmaster', f'--data-dir={root / f"master-{i}"}', f'--listen={addresses[5+i]}',
            f'--config={topology}', f'--fha-config={fha}', '--heartbeat-interval-ms=100', '--heartbeat-timeout-ms=3000',
            '--probe-timeout-ms=200', '--recovery-interval-ms=60000'], addresses[5+i], root / f'master-{i}.log'))
    active = 0
    observed = {}
    sdk = None

    def raw(tool, address, *args):
        return subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=15)

    def call(tool, address, *args):
        r = raw(tool, address, *args)
        assert r.returncode == 0, (tool, args, r.stdout, r.stderr)
        return json.loads(r.stdout)

    def master(*args):
        nonlocal active
        # FMeta health observations belong to the current topology leader;
        # a follower's replicated topology does not make its old probes fresh.
        if not primary(addresses[5+active], 0) and primary(addresses[6-active], 0):
            active = 1 - active
        return call('fmaster_cli', addresses[5+active], *args)

    def state():
        value = master('list'); observed['state'] = value; return value

    def eventually(fn, why, timeout=30):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            result = fn()
            if result: return result
            time.sleep(.08)
        observed['masters'] = []
        for i in range(2):
            if masters[i].process is not None and masters[i].process.poll() is None:
                r = raw('fha_cli', addresses[5+i], 'status', 0)
                observed['masters'].append((i, r.stdout.decode(), r.stderr.decode()))
        raise AssertionError((why, observed))

    def primary(address, shard):
        r = raw('fha_cli', address, 'status', shard)
        return r.returncode == 0 and json.loads(r.stdout)['shard']['leader']

    def serving(count, excluded=()):
        v = state(); shards = v['topology']['metadata']['shards']
        if len(shards) != count or any(s.get('provisioning') for s in shards): return False
        reports = {m['node_id']: m for m in v['fmetas']}
        for s in shards:
            leaders = []
            for host in s['fmeta_ids']:
                if host in excluded: continue
                report = reports[host]
                if not report['ready'] or not report['online'] or report['topology_revision'] != v['topology']['revision']: return False
                entries = [r for r in report['shards'] if r['shard_id'] == s['id']]
                if len(entries) != 1 or entries[0]['error'] or not entries[0]['manifest_id']: return False
                if entries[0]['leader']: leaders.append(host)
            if len(leaders) != 1: return False
        return v

    initial_roles = {'identity': None, 'since': 0.0}

    def stable_initial_shards():
        v = serving(4)
        if not v:
            initial_roles['identity'] = None
            return False
        identity = tuple(sorted((m['node_id'], r['shard_id'], r['slot'], r['manifest_id'], r['leader'])
                                for m in v['fmetas'] for r in m['shards']))
        if initial_roles['identity'] != identity:
            initial_roles.update(identity=identity, since=time.monotonic())
            return False
        return v if time.monotonic() - initial_roles['since'] >= 1.0 else False

    def sdk_reply(expected):
        readable, _, _ = select.select([sdk.stdout], [], [], 30)
        assert readable, ('SDK reply timeout', expected)
        line = sdk.stdout.readline().strip()
        assert line == expected, (expected, line, (root / 'sdk.err').read_text())

    def sdk_phase(phase):
        sdk.stdin.write(phase + '\n'); sdk.stdin.flush(); sdk_reply('PASS ' + phase)

    try:
        for p in servers + metas + masters: p.start()
        # Only the topology root is explicitly bootstrapped. Every business
        # root below must be provisioned automatically by FMaster.
        call('fha_cli', addresses[5], 'bootstrap', 0); call('fha_cli', addresses[5], 'campaign', 0)
        eventually(lambda: all(s['online'] for s in state()['servers']), 'healthy storage')
        servers[4].stop(kill=True)
        system = master('space', 'metaspace')['spaces'][0]
        assert system['system'] and system['id'] == 255 and system['spec']['replicas'] == 5 and system['bound_pgs'] == 200
        assert raw('fmaster_cli', addresses[5], 'pool-create', 'bad', 'metaspace', '--shards=1').returncode != 0
        data = master('space-create', 'data', 3, 65536, '--placement=single-dc', '--initial-pgs=37')['space']
        assert not data['shard_ids'] and data['bound_pgs'] == 37
        assert not state()['topology']['metadata']['shards']
        space = master('pool-create', 'logs', 'data', '--shards=4')['pool']
        assert space['space'] == 'data' and len(space['shard_ids']) == 4 and space['routing_version'] == 2
        assert master('pool-create', 'logs', 'data', '--shards=4')['pool'] == space
        time.sleep(.4)
        pending = state()['topology']['metadata']['shards']
        assert all(s['provisioning'] for s in pending), 'missing fifth voter incorrectly authorized elections'
        servers[4].start()
        # Change topology leadership while automatic Pool provisioning is still
        # converging. All subsequent observations must follow the new leader.
        call('fha_cli', addresses[6], 'campaign', 0)
        ready = eventually(lambda: serving(4), 'automatic root provisioning, assignment and election')
        for shard in ready['topology']['metadata']['shards']:
            root_id = shard['root_chunk_id']
            assert len(root_id) == 32 and int(root_id[:5], 16) == shard['id']
            assert root_id[5:18] == '00000000000ff'
            for host in shard['fmeta_ids']:
                status = call('fha_cli', addresses[7 + int(host[1:])], 'status', shard['id'])['shard']
                assert int(status['fsm_byte_limit']) == 33554432 and int(status['proposal_byte_limit']) == 2097152, status
                progress = call('fha_cli', addresses[7 + int(host[1:])], 'recovery-status', shard['id'])
                assert progress['shard_id'] == shard['id'], progress
                if status['leader']:
                    collected = call('fha_cli', addresses[7 + int(host[1:])], 'gc', shard['id'], 1)
                    assert collected['shard']['shard_id'] == shard['id'], collected

        with (root / 'sdk.err').open('w') as error:
            sdk = subprocess.Popen([BUILD / 'named_space_sdk_test', addresses[5+active]], stdin=subprocess.PIPE,
                                   stdout=subprocess.PIPE, stderr=error, text=True, bufsize=1)
        sdk_reply('READY')
        # SDK initialization performs writes. Capture the comparison baseline
        # afterwards, once startup campaigns have converged; a single earlier
        # health snapshot does not prove that an election has settled.
        ready = eventually(stable_initial_shards, 'stable initial shards after SDK writes')
        (root / 'before-second-pool.json').write_text(json.dumps(ready, indent=2))
        old_identity = {s['id']: (s['root_chunk_id'], s['fmeta_ids']) for s in ready['topology']['metadata']['shards']}
        old_slots = {r['shard_id']: r['slot'] for m in ready['fmetas'] for r in m['shards'] if r['leader']}
        master('pool-create', 'other', 'data', '--shards=2')
        assert master('space', 'data')['spaces'][0] == data
        added = eventually(lambda: serving(6), 'second Space startup')
        (root / 'after-second-pool.json').write_text(json.dumps(added, indent=2))
        for s in added['topology']['metadata']['shards']:
            if s['id'] in old_identity: assert (s['root_chunk_id'], s['fmeta_ids']) == old_identity[s['id']]
        for m in added['fmetas']:
            for r in m['shards']:
                if r['shard_id'] in old_slots and r['leader']: assert r['slot'] == old_slots[r['shard_id']], 'new Space restarted an existing leader'
        sdk_phase('verify')
        call('fkv_cli', addresses[5+active], 'other', 'put', 'sdk/0', 'other-space', 'other-write')
        assert raw('fkv_cli', addresses[5+active], 'other', 'get', 'sdk/0').stdout == b'other-space'
        # Kill the leader which committed the typed Blob handoff, rather than
        # an arbitrary host that might not own that Shard. The same SDK object
        # must recover its ACK, immutable extent and data through cached routes.
        handoff_blob = call('fkv_cli', addresses[5+active], 'logs', 'blob-get', 'handoff/blob')['blob']
        handoff_shard = handoff_blob['shard_id']
        victim = next(m['node_id'] for m in added['fmetas']
                      if any(r['leader'] and r['shard_id'] == handoff_shard for r in m['shards']))
        assert primary(addresses[7 + int(victim[1:])], handoff_shard), 'handoff leader changed before fault injection'
        (root / 'handoff-failure-target.json').write_text(json.dumps(
            {'victim': victim, 'shard_id': handoff_shard, 'blob': handoff_blob}, indent=2))
        index = int(victim[1:]); metas[index].stop(kill=True)
        eventually(lambda: serving(6, (victim,)), 'FMeta failure takeover')
        sdk_phase('verify')  # Strong reads fall through a dead cached endpoint.
        sdk_phase('refresh')  # Explicitly refresh after an ambiguous transport failure before writes.
        shutil.rmtree(root / f'meta-{index}'); metas[index].start()
        eventually(lambda: serving(6), 'empty-directory FMeta catch-up')
        sdk_phase('verify')
        # Durable creation survives master failure while root provisioning waits.
        servers[4].stop(kill=True)
        third = master('pool-create', 'pending', 'data', '--shards=1')['pool']
        masters[active].stop(kill=True); active = 1 - active
        eventually(lambda: primary(addresses[5+active], 0), 'FMaster automatic takeover')
        servers[4].start(); eventually(lambda: serving(7), 'new master resumes pending root provisioning')
        assert master('pool-create', 'pending', 'data', '--shards=1')['pool'] == third
        call('fkv_cli', addresses[5+active], 'pending', 'put', 'after-master-failover', 'ok')
        assert raw('fkv_cli', addresses[5+active], 'pending', 'get', 'after-master-failover').stdout == b'ok'
        sdk_phase('verify')  # Existing reads do not require FMaster on the hot path.
        for i in range(5):
            metadata = root / f'disk-{i}' / '.meta_space'
            files = list(metadata.glob('pg-*/*.meta'))
            assert files and not list(metadata.glob('*.meta'))
            assert any(p.stem == '0000000000000000ff00000000000000' for p in files)
            assert all(len(p.stem) == 32 and p.stem[16:18] == 'ff' for p in files)
            for p in files:
                index = int(p.stem[18:], 16)
                mask = (1 << 56) - 1
                x = ((index ^ (index >> 30)) * 0xbf58476d1ce4e5b9) & mask
                x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & mask
                assert int(p.parent.name[3:]) == 9999800 + (x ^ (x >> 31)) % 200
            assert all(any(p.stem == shard['root_chunk_id'] for p in files)
                       for shard in ready['topology']['metadata']['shards'])
            assert all(9999800 <= int(p.parent.name[3:]) < 10000000 for p in files)
        servers[0].stop(kill=True); servers[0].start()
        eventually(lambda: all(s['online'] for s in state()['servers']), 'metaspace PG files restart')
        sdk_phase('verify')
        sdk.stdin.close(); assert sdk.wait(timeout=10) == 0
        print('PASS Pools/metaspace/KV: automatic provisioning, missing voter retry, 4-shard routing, binary KV, atomic batches, isolated namespaces, cached SDK, FMeta failover/rebuild, FMaster transfer/failover during creation')
    finally:
        if sdk is not None and sdk.poll() is None: sdk.kill(); sdk.wait()
        for p in masters + metas + servers: p.stop()


if __name__ == '__main__':
    keep = os.environ.get('FSTORE_NAMED_ARTIFACT_DIR')
    if keep:
        root = Path(keep); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix='fstore-named-') as directory: verify(Path(directory))
