"""Five real metadata voters and two FMasters: takeover, quorum and restart."""

from pathlib import Path
import base64
import json
import subprocess
import tempfile

from fmaster import BUILD, Process, endpoint


def decode(value):
    return base64.b64decode(value, validate=True).decode()


def records(recovery):
    return [(int(entry["lsn"]), decode(entry.get("data", "")))
            for entry in recovery.get("entries", [])]


def index_hash(value):
    mask = (1 << 64) - 1
    value = ((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9) & mask
    value = ((value ^ (value >> 27)) * 0x94d049bb133111eb) & mask
    return value ^ (value >> 31)


def verify(root):
    addresses = [endpoint() for _ in range(7)]
    voters = []
    masters = []
    for i in range(5):
        directory = root / f"disk-{i}"
        directory.mkdir()
        voters.append(Process([BUILD / "chunk_server", directory, addresses[i], "--append-sync=none"],
                              addresses[i], root / f"voter-{i}.log"))
    for i, name in enumerate(("master-a", "master-b")):
        directory = root / name
        directory.mkdir()
        config = root / f"{name}.pbtxt"
        config.write_text("\n".join([
            f"node_id: {json.dumps(name)}", "bucket_count: 16", "capacity: 8388608", "rpc_timeout_ms: 100",
            "automatic_election: false", "kv_fsm: false",
            *(f"meta_endpoints: {json.dumps(address)}" for address in addresses[:5]),
            'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 8 } }',
            'shards { id: 2 root_chunk_id: "0000200000000000ff00000000000002" buckets { begin: 8 end: 16 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={directory}", f"--listen={addresses[5 + i]}",
                                f"--fha-config={config}"], addresses[5 + i], root / f"{name}.log"))

    def cli(peer, command, *args, success=True):
        result = subprocess.run([BUILD / "fha_cli", addresses[5 + peer], command, *map(str, args)],
                                capture_output=True, timeout=30)
        assert (result.returncode == 0) == success, (peer, command, args, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr.decode(errors="replace")

    def campaign(peer, shard):
        result = cli(peer, "campaign", shard)
        status = result["shard"]
        assert status["leader"] and status["shard_id"] == shard and status["manifest_id"], result
        return result["recovery"]

    def append(peer, shard, payload, lsn):
        assert int(cli(peer, "append", shard, payload)["lsn"]) == lsn

    def checkpoint_recovered(recovery, suffix):
        assert recovery["has_checkpoint"] and int(recovery["checkpoint_lsn"]) == 1, recovery
        assert decode(recovery["checkpoint_data"]) == "checkpoint-at-one", recovery
        assert records(recovery) == suffix, recovery
        assert int(recovery["last_lsn"]) == (suffix[-1][0] if suffix else 1), recovery

    try:
        for voter in voters:
            voter.start()
        for master in masters:
            master.start()
        cli(0, "bootstrap", 1)
        cli(0, "bootstrap", 2)
        initial = campaign(0, 1)
        assert not initial.get("has_checkpoint", False) and not records(initial), initial
        append(0, 1, "alpha", 1)
        assert int(cli(0, "checkpoint", 1, "checkpoint-at-one")["lsn"]) == 1
        append(0, 1, "beta", 2)
        cli(1, "bootstrap", 1, success=False)

        masters[0].stop(kill=True)
        checkpoint_recovered(campaign(1, 1), [(2, "beta")])
        append(1, 1, "gamma", 3)
        masters[0].start()
        checkpoint_recovered(campaign(0, 1), [(2, "beta"), (3, "gamma")])
        cli(1, "append", 1, "stale-master", success=False)

        # Independent shard leadership can be hosted on different FMasters.
        assert not records(campaign(1, 2))
        append(1, 2, "other-shard", 1)
        for sequence in range(1, 33):
            a = cli(0, "route", sequence)
            b = cli(1, "route", sequence)
            assert a == b, (a, b)
            bucket = index_hash(sequence) % 16
            assert a["bucket"] == bucket and a["shard_id"] == (1 if bucket < 8 else 2), a

        # Three durable voters suffice despite ordinary data append-sync=none.
        voters[0].stop(kill=True)
        voters[1].stop(kill=True)
        append(0, 1, "delta", 4)
        checkpoint_recovered(campaign(1, 1), [(2, "beta"), (3, "gamma"), (4, "delta")])
        cli(0, "append", 1, "stale-after-quorum-election", success=False)
        append(1, 1, "epsilon", 5)

        # With only two voters, neither writes nor elections may acknowledge.
        voters[2].stop(kill=True)
        cli(1, "append", 1, "no-quorum", success=False)
        cli(0, "campaign", 2, success=False)

        # Kill every process, then recover from the existing on-disk metadata.
        for master in masters:
            master.stop(kill=True)
        for voter in voters:
            voter.stop(kill=True)
        for voter in voters:
            voter.start()
        for master in masters:
            master.start()
        recovered = campaign(0, 1)
        assert recovered["has_checkpoint"] and int(recovered["checkpoint_lsn"]) == 1, recovered
        assert decode(recovered["checkpoint_data"]) == "checkpoint-at-one", recovered
        recovered_records = records(recovered)
        acknowledged = [(2, "beta"), (3, "gamma"), (4, "delta"), (5, "epsilon")]
        assert recovered_records[:4] == acknowledged, recovered
        # A failed RPC is indeterminate: an unacknowledged accepted suffix may
        # be recovered. It must never replace or lose an acknowledged record.
        assert recovered_records[4:] in ([], [(6, "no-quorum")]), recovered
        assert int(recovered["last_lsn"]) == recovered_records[-1][0], recovered
        append(0, 1, "after-restart", int(recovered["last_lsn"]) + 1)
        other = campaign(1, 2)
        assert not other.get("has_checkpoint", False) and records(other) == [(1, "other-shard")], other
        append(1, 2, "other-after-restart", 2)
        assert cli(0, "status", 1)["shard"]["leader"]
        print("PASS FHA onebox: 5 voters, 2 FMasters, durable takeover, fencing, 3/5 quorum, 2/5 refusal, restart, 2 shards")
    finally:
        for master in masters:
            master.stop()
        for voter in voters:
            voter.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="fstore-fha-onebox-") as directory:
        verify(Path(directory))
