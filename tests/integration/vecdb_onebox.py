"""C ABI/Go vecdb primitives against five FServers and three FMeta processes."""
import json
import os
from pathlib import Path
import select
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(9)]
    servers, metas = [], []
    lines = ['cluster_id: "vecdb-test"', 'scheduling { replicas: 3 }']
    for i in range(5):
        disk = root / f'disk-{i}'; disk.mkdir()
        servers.append(Process([BUILD / 'chunk_server', disk, addresses[i], f'--server-id=s{i}'], addresses[i], root / f'server-{i}.log'))
        lines.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(3):
        lines.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[6+i]}" }}')
        metas.append(Process([BUILD / 'fmeta', f'--data-dir={root / f"meta-{i}"}', f'--listen={addresses[6+i]}', f'--node-id=m{i}', '--cluster-id=vecdb-test', '--config-timeout-ms=10000'], addresses[6+i], root / f'meta-{i}.log'))
    lines += ['metadata { routing_version: 2 capacity: 1048576', *(f'voter_endpoints: "{a}"' for a in addresses[:5]), '}']
    topology=root/'topology.pbtxt';topology.write_text('\n'.join(lines))
    fha=root/'master.pbtxt';fha.write_text('\n'.join(['node_id: "master"','bucket_count: 1','capacity: 1048576','rpc_timeout_ms: 100','heartbeat_interval_ms: 100','election_timeout_ms: 1000',*(f'meta_endpoints: "{a}"' for a in addresses[:5]),'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }']))
    master=Process([BUILD/'fmaster',f'--data-dir={root/"master"}',f'--listen={addresses[5]}',f'--config={topology}',f'--fha-config={fha}','--heartbeat-interval-ms=100','--heartbeat-timeout-ms=3000','--probe-timeout-ms=200','--recovery-interval-ms=60000'],addresses[5],root/'master.log')
    sdk=None
    def call(tool,address,*args):
        r=subprocess.run([BUILD/tool,address,*map(str,args)],capture_output=True,timeout=15)
        assert r.returncode==0,(tool,args,r.stdout,r.stderr)
        return json.loads(r.stdout)
    def state():return call('fmaster_cli',addresses[5],'list')
    def eventually(fn,reason,timeout=30):
        until=time.monotonic()+timeout
        while time.monotonic()<until:
            value=fn()
            if value:return value
            time.sleep(.1)
        raise AssertionError((reason,state()))
    def leaders():
        v=state();found={}
        for m in v['fmetas']:
            if m['ready'] and m['online']:
                for s in m['shards']:
                    if s['leader'] and not s['error']:found[s['shard_id']]=int(m['node_id'][1:])
        return found
    def phase(expected):
        # Read with os.read/select: TextIO buffering can hide already-read lines
        # from select and turn test harness buffering into a false RPC timeout.
        until=time.monotonic()+50
        while time.monotonic()<until:
            while b'\n' in phase.buffer:
                line,phase.buffer=phase.buffer.split(b'\n',1);text=line.decode(errors='replace')
                with (root/'sdk.out').open('a') as output:output.write(text+'\n')
                if text.startswith(expected):return text[len(expected):]
            readable,_,_=select.select([sdk.stdout],[],[],.2)
            if readable:
                data=os.read(sdk.stdout.fileno(),65536)
                if not data:raise AssertionError(('SDK exited',sdk.poll(),(root/'sdk.out').read_text(),(root/'sdk.err').read_text()))
                phase.buffer+=data
        raise AssertionError(('SDK phase timeout',expected,(root/'sdk.out').read_text(),(root/'sdk.err').read_text()))
    phase.buffer=b''
    def send(text):sdk.stdin.write((text+'\n').encode());sdk.stdin.flush()
    try:
        for p in servers+metas+[master]:p.start()
        call('fha_cli',addresses[5],'bootstrap',0);call('fha_cli',addresses[5],'campaign',0)
        eventually(lambda: all(s['online'] for s in state()['servers']),'FServers online')
        call('fmaster_cli',addresses[5],'space-create','vecdata',3,65536,'--placement=single-dc','--initial-pgs=17')
        pool=call('fmaster_cli',addresses[5],'pool-create','vecdb','vecdata','--shards=2')['pool']
        expected=set(pool['shard_ids']);eventually(lambda:set(leaders())==expected,'FMeta leaders')
        # Wait for the configured election timeout to elapse with stable roles.
        stable=leaders();time.sleep(1.2);assert leaders()==stable
        env=dict(os.environ,FSTORE_TEST_MASTER=addresses[5])
        with (root/'sdk.err').open('wb') as error:
            sdk=subprocess.Popen([os.getenv('FSTORE_GO_TEST_BINARY',str(BUILD/'fstore_go_test')),'-test.run=^TestCluster$','-test.v','-test.timeout=120s'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=error,env=env)
        info=json.loads(phase('PHASE READY '));(root/'scenario.json').write_text(json.dumps(info,indent=2))
        first=leaders()[info['shard']];metas[first].stop(kill=True)
        eventually(lambda:leaders().get(info['shard']) not in (None,first),'replacement KV leader')
        send('failover');phase('PHASE FAILOVER')
        servers[0].stop(kill=True);send('delete-offline');phase('PHASE DELETED')
        # Crash the deletion catalog's current owner while physical work remains.
        gc_owner=leaders()[info['blob_shard']];metas[gc_owner].stop(kill=True)
        servers[0].start()
        if gc_owner!=first:metas[first].start()
        eventually(lambda:leaders().get(info['blob_shard']) not in (None,gc_owner),'replacement GC leader')
        send('gc-restart');phase('PHASE GC')
        assert sdk.wait(timeout=10)==0,(root/'sdk.out').read_text()
        # Every known storage node received durable anti-resurrection markers
        # in the compact tombstone log, including the node that was offline and
        # nodes never holding a replica.
        for i in range(5):
            assert (root/f'disk-{i}'/'.chunk_deletions.log').is_file(), f'missing tombstone log on disk-{i}'
            for chunk in info['chunk_ids']:
                r=subprocess.run([BUILD/'chunk_cli',addresses[i],'create',chunk,'65536'],capture_output=True,timeout=5)
                assert r.returncode!=0,('deleted chunk was recreated',i,chunk)
        print('PASS vecdb Go/C ABI CAS, route groups, scans, leases, WAL recovery, failover and durable GC')
    finally:
        if sdk is not None and sdk.poll() is None:sdk.kill();sdk.wait()
        for p in reversed(servers+metas+[master]):p.stop()

if __name__=='__main__':
    if path:=os.getenv('FSTORE_VECDB_ARTIFACTS'):
        root=Path(path);root.mkdir(parents=True,exist_ok=False);verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix='fstore-vecdb-onebox-') as directory:verify(Path(directory))
