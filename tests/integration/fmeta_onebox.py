"""Real split deployment: two FMasters, two FMetas (two shards), five FServers."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(9)]
    servers, masters, metas = [], [], []
    topology = root / "topology.pbtxt"
    text = ['cluster_id: "split-test"']
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}", "--append-sync=none"],
                               addresses[i], root / f"server-{i}.log"))
        text.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" '
                    f'disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(2):
        text.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[7+i]}" }}')
        metas.append(Process([BUILD / "fmeta", f"--data-dir={root / f'meta-{i}'}", f"--listen={addresses[7+i]}",
                              f"--node-id=m{i}", "--cluster-id=split-test", "--config-timeout-ms=3000"],
                             addresses[7+i], root / f"meta-{i}.log"))
        config = root / f"master-{i}.pbtxt"
        config.write_text("\n".join([
            f'node_id: "master-{i}"', "bucket_count: 1", "capacity: 1048576",
            "rpc_timeout_ms: 100", "heartbeat_interval_ms: 100", "election_timeout_ms: 1000",
            "automatic_election: true", "kv_fsm: true", "replicate_configuration: true",
            *(f'meta_endpoints: "{address}"' for address in addresses[:5]),
            'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", f"--data-dir={root / f'master-{i}'}", f"--listen={addresses[5+i]}",
                                f"--config={topology}", f"--fha-config={config}", "--heartbeat-interval-ms=100",
                                "--heartbeat-timeout-ms=2000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000"],
                               addresses[5+i], root / f"master-{i}.log"))
    text += ['metadata { bucket_count: 16 capacity: 1048576',
             *(f'voter_endpoints: "{address}"' for address in addresses[:5]),
             'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 8 } fmeta_ids: "m0" fmeta_ids: "m1" }',
             'shards { id: 2 root_chunk_id: "0000200000000000ff00000000000002" buckets { begin: 8 end: 16 } fmeta_ids: "m0" fmeta_ids: "m1" }', '}']
    topology.write_text("\n".join(text))
    observed = {}

    def run(tool, address, *args):
        return subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=20)

    def command(tool, address, *args, success=True):
        result = run(tool, address, *args)
        assert (result.returncode == 0) == success, (tool, address, args, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr

    def master(i, *args, **kwargs):
        return command("fmaster_cli", addresses[5+i], *args, **kwargs)

    def meta(i, *args, **kwargs):
        return command("fmeta_cli", addresses[7+i], *args, **kwargs)

    def fha(address, *args, **kwargs):
        return command("fha_cli", address, *args, **kwargs)

    def eventually(predicate, description, timeout=15):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.06)
        raise AssertionError(f"{description}: {observed}")

    def healthy():
        result = run("fmaster_cli", addresses[5], "list")
        if result.returncode:
            return False
        state = json.loads(result.stdout)
        observed["topology"] = state
        return (all(s["online"] and all(d["healthy"] for d in s["disks"]) for s in state["servers"])
                and len(state["fmetas"]) == 2 and all(m["ready"] for m in state["fmetas"]))

    def ready(i, shards=(1, 2)):
        state = meta(i, "status")
        observed[f"meta{i}"] = state
        return state["ready"] and state["local_shards"] == list(shards)

    def leader(address, shard):
        result = run("fha_cli", address, "status", shard)
        if result.returncode:
            observed[address] = result.stderr.decode(errors="replace")
            return False
        state = json.loads(result.stdout)["shard"]
        observed[(address, shard)] = state
        return state["leader"]

    def caught_up(i, sequence, count):
        result = run("fmeta_cli", addresses[7+i], "blob-get", "logs", sequence, "--stale")
        return result.returncode == 0 and int(json.loads(result.stdout)["blob"]["chunk_count"]) == count

    def chunks(i, sequence):
        return meta(i, "blob-chunks", "logs", sequence, "--stale")["chunk_ids"]

    try:
        for process in servers + metas + masters:
            process.start()
        assert not meta(0, "status")["ready"], "unbootstrapped master authorized FMeta"
        fha(addresses[5], "bootstrap", 0)
        fha(addresses[5], "campaign", 0)
        eventually(healthy, "initial config/health push")
        eventually(lambda: all(int(meta(i, "status")["refresh_pushes"]) > 0 for i in range(2)), "idle sync uses refresh instead of snapshots")
        full_before = int(meta(0, "status")["full_pushes"])
        assert master(0, "shards")["shards"][0]["fmeta_ids"] == ["m0", "m1"]
        assert master(0, "meta", "m1")["endpoint"] == addresses[8]
        for shard in (1, 2):
            fha(addresses[7], "bootstrap", shard)
        fha(addresses[7], "campaign", 1)
        fha(addresses[8], "campaign", 2)
        master(0, "space-create", "logs", 3, 1048576, "--placement=single-dc")

        def create_initial():
            result = run("fmeta_cli", addresses[7], "blob-create", "logs", 3, "--shard=1", "--request-id=first")
            if result.returncode:
                assert b"space" in result.stderr.lower() or b"CONFLICT" in result.stderr, result.stderr
                return False
            return json.loads(result.stdout)

        first = eventually(create_initial, "new Space projected to FMeta")
        sequence = first["blob"]["seq_id"]
        ids = [route["chunk_id"] for route in first["chunks"]]
        other = meta(1, "blob-create", "logs", 2, "--shard=2", "--request-id=other")
        other_seq = other["blob"]["seq_id"]
        other_ids = [route["chunk_id"] for route in other["chunks"]]
        eventually(lambda: caught_up(1, sequence, 3) and caught_up(0, other_seq, 2), "both shard followers apply")
        assert chunks(1, sequence) == ids and chunks(0, other_seq) == other_ids
        assert b"FMeta" in master(0, "blob-create", "logs", success=False)
        command("fmaster_cli", addresses[7], "space-create", "forbidden", 3, 65536, success=False)
        fha(addresses[5], "set", 0, "user-key", "forbidden", success=False)
        assert not fha(addresses[7], "get", 1, "fmaster/configuration")["found"], "FMeta wrote topology into its own shard"

        result = subprocess.run([BUILD / "fmeta_sdk_test", addresses[5], addresses[8], "2"], capture_output=True, timeout=20)
        assert result.returncode == 0, (result.stdout, result.stderr)
        master(0, "pg-bind", "logs", 7000000, 200)
        previous_revision = int(meta(0, "status")["configuration_revision"])
        # A second resource mutation forces a distinct version to observe.
        master(0, "meta-set", "m2", endpoint(), "disabled")
        eventually(lambda: int(meta(0, "status")["configuration_revision"]) > previous_revision, "resource update pushed")
        synced = meta(0, "status")
        assert int(synced["delta_pushes"]) > 0 and int(synced["full_pushes"]) == full_before, synced
        assert [c["chunk_id"] for c in meta(0, "blob-create", "logs", 3, "--shard=1", "--request-id=first")["chunks"]] == ids
        master(0, "meta-remove", "m2")

        # Host changes add/remove affected workers, preserving other local FHA/FSM instances.
        master(0, "shard-hosts", 1, "m0")
        eventually(lambda: ready(1, (2,)), "shard removal from FMeta")
        meta(1, "blob-get", "logs", sequence, "--stale", success=False)
        master(0, "shard-hosts", 1, "m0", "m1")
        eventually(lambda: ready(1) and caught_up(1, sequence, 3), "restored shard catches up")
        master(0, "meta-set", "m1", addresses[8], "disabled")
        eventually(lambda: not meta(1, "status")["ready"], "disabled FMeta revoked")
        master(0, "meta-set", "m1", addresses[8], "enabled")
        eventually(lambda: ready(1) and caught_up(1, sequence, 3), "reenabled FMeta catches up")

        # Separate failure domains: FMeta failover leaves FMaster untouched.
        fha(addresses[7], "campaign", 1)
        metas[0].stop(kill=True)
        eventually(lambda: leader(addresses[8], 1), "automatic FMeta takeover")
        assert chunks(1, sequence) == ids
        extended = meta(1, "allocate", "logs", sequence, "auto", 2, "--request-id=after-failover")
        ids.extend(route["chunk_id"] for route in extended["chunks"])
        assert len(set(ids)) == 5
        shutil.rmtree(root / "meta-0")
        metas[0].start()
        eventually(lambda: ready(0) and caught_up(0, sequence, 5), "empty FMeta rebuild from master + shard FHA")
        assert int(meta(0, "status")["full_pushes"]) >= 1, "restarted FMeta not rebuilt by full fallback"
        assert chunks(0, sequence) == ids
        assert chunks(0, other_seq) == other_ids

        # FMaster takeover continues topology mutations and configuration push.
        masters[0].stop(kill=True)
        eventually(lambda: leader(addresses[6], 0), "automatic FMaster takeover")
        eventually(lambda: int(meta(1, "status")["full_pushes"]) > 1, "new FMaster starts with full baseline")
        prior = int(meta(1, "status")["configuration_revision"])
        master(1, "meta-set", "m2", endpoint(), "disabled")
        eventually(lambda: int(meta(1, "status")["configuration_revision"]) > prior, "new master pushes config")
        masters[1].stop(kill=True)
        eventually(lambda: not meta(0, "status")["ready"] and not meta(1, "status")["ready"], "all masters lost: expiry fences directory")
        meta(1, "blob-get", "logs", sequence, "--stale", success=False)
        # No background FHA heartbeat or election may outlive configuration freshness.
        def metadata_bytes():
            return {str(path): path.stat().st_size for path in root.glob("disk-*/.meta_space/**/*") if path.is_file()}
        time.sleep(.3)  # finish an in-flight owner tick/terminal StepDown
        before = metadata_bytes()
        assert before, "metadata storage files missing"
        time.sleep(.4)
        assert metadata_bytes() == before, "expired FMeta kept renewing FHA leadership"
        masters[1].start()
        eventually(lambda: leader(addresses[6], 0) and ready(1), "master restart reauthorizes FMeta")
        assert chunks(1, sequence) == ids
        master(1, "meta-remove", "m2")
        print("PASS FMaster/FMeta split: topology FHA, versioned push, 2 shards, SDK data I/O, host changes, both automatic failovers, empty-dir rebuild, config expiry")
    finally:
        for process in masters + metas + servers:
            process.stop()


if __name__ == "__main__":
    keep = os.environ.get("FSTORE_SPLIT_ARTIFACT_DIR")
    if keep:
        root = Path(keep).resolve()
        root.mkdir(parents=True, exist_ok=False)
        verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-fmeta-onebox-") as directory:
            verify(Path(directory))
