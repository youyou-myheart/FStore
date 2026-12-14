"""Persist Blob metadata and exact allocated Chunk IDs through real FHA peers."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

from fmaster import BUILD, Process, endpoint


INDEX_MASK = (1 << 56) - 1


def index_hash(value, mask=INDEX_MASK):
    value = ((value ^ (value >> 30)) * 0xbf58476d1ce4e5b9) & mask
    value = ((value ^ (value >> 27)) * 0x94d049bb133111eb) & mask
    return value ^ (value >> 31)


def inverse_hash(value):
    mask = INDEX_MASK
    value ^= value >> 31
    value ^= value >> 62
    value = (value * 0x319642b2d24d8ec3) & mask
    value ^= value >> 27
    value ^= value >> 54
    value = (value * 0x96de1b173f119089) & mask
    value ^= value >> 30
    value ^= value >> 60
    return value


def verify(root):
    addresses = [endpoint() for _ in range(7)]
    disks, voters, masters = [], [], []
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        disks.append(disk)
        voters.append(Process([BUILD / "chunk_server", disk, addresses[i],
                               f"--server-id=s{i}", "--append-sync=none"],
                              addresses[i], root / f"voter-{i}.log"))
    topology = root / "topology.pbtxt"
    topology.write_text("\n".join(
        f'servers {{ id: "s{i}" endpoint: {json.dumps(addresses[i])} datacenter: "a" '
        f'disks {{ id: "d" path: {json.dumps(str(disks[i]))} }} }}'
        for i in range(5)))
    for i in range(2):
        directory = root / f"master-{i}"
        directory.mkdir()
        config = root / f"fha-{i}.pbtxt"
        config.write_text("\n".join([
            f'node_id: "blob-master-{i}"', "bucket_count: 16", "capacity: 1048576",
            "rpc_timeout_ms: 100", "heartbeat_interval_ms: 100", "election_timeout_ms: 1000",
            "automatic_election: false",
            *(f"meta_endpoints: {json.dumps(value)}" for value in addresses[:5]),
            'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 8 } }',
            'shards { id: 2 root_chunk_id: "0000200000000000ff00000000000002" buckets { begin: 8 end: 16 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={directory}",
                                f"--listen={addresses[5+i]}", f"--config={topology}",
                                f"--fha-config={config}", "--heartbeat-interval-ms=100",
                                "--heartbeat-timeout-ms=1000", "--probe-timeout-ms=100", "--recovery-interval-ms=60000"],
                               addresses[5+i], root / f"master-{i}.log"))

    def command(tool, peer, *args, success=True):
        deadline = time.monotonic() + 5
        while True:
            result = subprocess.run([BUILD / tool, addresses[5+peer], *map(str, args)],
                                    capture_output=True, timeout=20)
            # Topology propagation may hold the configuration mutex while
            # waiting for the FHA owner. That owner must reject rather than
            # block behind it. Retry only this explicit transient response,
            # preserving the exact command/request ID; other conflicts and
            # transport failures must still fail the test.
            busy = re.fullmatch(rb"FMaster error \(CONFLICT\): (?:FHA shard \d+: )?configuration is busy; retry\n?",
                                result.stderr)
            if not (success and tool == "fmaster_cli" and result.returncode and busy and
                    time.monotonic() < deadline):
                break
            time.sleep(.02)
        assert (result.returncode == 0) == success, (tool, peer, args, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr

    def cli(peer, *args, **kwargs):
        return command("fmaster_cli", peer, *args, **kwargs)

    def fha(peer, *args, **kwargs):
        return command("fha_cli", peer, *args, **kwargs)

    def rejected(peer, *args, code="CONFLICT"):
        error = cli(peer, *args, success=False)
        assert f"FMaster error ({code}):".encode() in error, error

    observed = {}

    def state(peer, shard=1):
        value = fha(peer, "status", shard)["shard"]
        observed[(peer, shard)] = value
        return value

    def eventually(predicate, description, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.04)
        raise AssertionError(f"{description} timed out; observed shard states={observed}")

    def campaign_after_restart(peer, shard):
        # TCP listen readiness does not immediately revive the surviving
        # masters' failed bRPC connections. Retry elections only while their
        # transport/quorum is unavailable; corruption/conflict must fail here.
        result = subprocess.run([BUILD / "fha_cli", addresses[5+peer], "campaign", str(shard)],
                                capture_output=True, timeout=20)
        if result.returncode:
            assert result.stderr.startswith(b"UNAVAILABLE:"), (result.stdout, result.stderr)
            observed["restored_voter_campaign"] = result.stderr.decode(errors="replace")
            return False
        recovered = json.loads(result.stdout)
        assert recovered["shard"]["leader"], recovered
        return recovered

    def healthy(peer):
        result = subprocess.run([BUILD / "fmaster_cli", addresses[5+peer], "list"], capture_output=True, timeout=20)
        if result.returncode:
            assert b"FMaster error (CONFLICT):" in result.stderr, result.stderr
            return False
        servers = json.loads(result.stdout)["servers"]
        return len(servers) == 5 and all(server["online"] and
                                       all(disk["healthy"] for disk in server["disks"])
                                       for server in servers)

    def ids(result):
        return [chunk["chunk_id"] for chunk in result["chunks"]]

    def get(peer, sequence, stale=False):
        return cli(peer, "blob-get", "logs", sequence, *(('--stale',) if stale else ()))

    def check_blob(peer, sequence, expected_count, shard, stale=False):
        result = get(peer, sequence, stale)
        blob = result["blob"]
        assert int(blob["seq_id"]) == sequence and blob["space_name"] == "logs", result
        assert int(blob["chunk_count"]) == expected_count and blob["shard_id"] == shard, result
        assert int(blob["revision"]) >= 1 and int(blob["created_unix_ms"]) > 0, result
        assert blob["spec"]["replicas"] == 3 and int(blob["spec"]["chunk_size"]) == 65536, result
        if not stale:
            assert result["leader"], result
        return blob

    def page_ids(peer, sequence, stale=False, limit=2):
        collected, after = [], None
        while True:
            options = [f"--limit={limit}"]
            if after is not None:
                options.append(f"--after={after}")
            if stale:
                options.append("--stale")
            result = cli(peer, "blob-chunks", "logs", sequence, *options)
            batch = result["chunk_ids"]
            assert len(batch) <= limit, result
            for chunk_id in batch:
                assert len(chunk_id) == 32 and int(chunk_id[:16], 16) == sequence, result
                assert int(chunk_id[16:18], 16) == result["blob"]["space_id"], result
                cursor = index_hash(int(chunk_id[18:], 16))
                assert after is None or cursor > after, result
                after = cursor
                collected.append(chunk_id)
            if "next_after_cursor" not in result:
                break
            assert batch and int(result["next_after_cursor"]) == after, result
        assert len(collected) == len(set(collected)), collected
        return collected

    def follower_has(peer, sequence, count, shard, minimum_lsn):
        if int(state(peer, shard)["last_applied"]) < minimum_lsn:
            return False
        return int(get(peer, sequence, True)["blob"]["chunk_count"]) == count

    try:
        for process in voters + masters:
            process.start()
        fha(0, "bootstrap", 1)
        fha(0, "bootstrap", 2)
        fha(0, "campaign", 1)
        fha(1, "campaign", 2)
        for peer in range(2):
            eventually(lambda peer=peer: healthy(peer), f"master {peer} data-server health")
        cli(0, "space-create", "logs", 3, 65536, "--placement=single-dc")
        eventually(lambda: cli(1, "spaces")["spaces"] == cli(0, "spaces")["spaces"], "Space replication")

        first = cli(0, "blob-create", "logs", 3, "--shard=1", "--request-id=create-first")
        sequence = int(first["blob"]["seq_id"])
        known_ids = ids(first)
        assert len(known_ids) == 3 and index_hash(sequence, (1 << 64) - 1) % 16 < 8, first
        assert page_ids(0, sequence) == known_ids
        original = check_blob(0, sequence, 3, 1)
        assert int(original["next_cursor"]) == int(first["next_cursor"])
        rejected(1, "blob-get", "logs", sequence)
        rejected(1, "blob-create", "logs", 1, "--shard=1")
        rejected(0, "blob-create", "logs", 4, "--shard=1", "--request-id=create-first")

        initial_cursor = int(first["blob"]["start_cursor"])
        next_cursor = int(first["next_cursor"])
        second = cli(0, "allocate", "logs", sequence, next_cursor, 2, "--request-id=extend-first")
        known_ids.extend(ids(second))
        assert len(set(known_ids)) == 5
        assert page_ids(0, sequence) == known_ids
        check_blob(0, sequence, 5, 1)

        # New bindings must not change already-issued IDs on a retry. Both
        # request-ID and explicit old-cursor retry paths use persisted records.
        cli(0, "pg-bind", "logs", 7000000, 200)
        eventually(lambda: cli(1, "spaces")["spaces"] == cli(0, "spaces")["spaces"], "PG binding replication")
        assert ids(cli(0, "blob-create", "logs", 3, "--shard=1", "--request-id=create-first")) == ids(first)
        assert ids(cli(0, "allocate", "logs", sequence, initial_cursor, 3)) == ids(first)
        assert ids(cli(0, "allocate", "logs", sequence, next_cursor, 2, "--request-id=extend-first")) == ids(second)
        rejected(0, "allocate", "logs", sequence, next_cursor, 3)
        check_blob(0, sequence, 5, 1)
        rejected(0, "pg-unbind", "logs", 0, 1)

        # A mathematically valid ID in an owned PG is still not an issued ID.
        forged_cursor = index_hash(int(known_ids[0][18:], 16)) + 30_000_000
        forged = known_ids[0][:18] + f"{inverse_hash(forged_cursor):014x}"
        assert forged not in known_ids and index_hash(int(forged[18:], 16)) == forged_cursor
        rejected(0, "locate", "logs", forged, code="NOT_FOUND")
        assert cli(0, "locate", "logs", known_ids[0])["chunk"]["chunk_id"] == known_ids[0]

        other = cli(1, "blob-create", "logs", 2, "--shard=2", "--request-id=create-other")
        other_sequence = int(other["blob"]["seq_id"])
        assert other_sequence != sequence and index_hash(other_sequence, (1 << 64) - 1) % 16 >= 8, other
        other_ids = ids(other)
        assert page_ids(1, other_sequence) == other_ids
        acknowledged_sequences = {sequence, other_sequence}

        empty = cli(0, "blob-allocate", "logs", 1, "--shard=1", "--request-id=empty-blob")["blobs"][0]
        empty_sequence = int(empty["seq_id"])
        assert empty_sequence not in acknowledged_sequences
        acknowledged_sequences.add(empty_sequence)
        check_blob(0, empty_sequence, 0, 1)
        assert page_ids(0, empty_sequence) == []

        lsn = int(state(0)["last_applied"])
        eventually(lambda: follower_has(1, sequence, 5, 1, lsn), "follower Blob catalog apply")
        assert page_ids(1, sequence, True) == known_ids
        assert int(get(1, empty_sequence, True)["blob"]["chunk_count"]) == 0

        # The new primary rebuilds the catalog from FHA, with its own local
        # topology store, before it can return metadata or allocate more IDs.
        masters[0].stop(kill=True)
        fha(1, "campaign", 1)
        check_blob(1, sequence, 5, 1)
        assert page_ids(1, sequence) == known_ids
        replay = cli(1, "blob-create", "logs", 3, "--shard=1", "--request-id=create-first")
        assert int(replay["blob"]["seq_id"]) == sequence and ids(replay) == ids(first)
        continued = cli(1, "allocate", "logs", sequence, second["next_cursor"], 3, "--request-id=after-takeover")
        assert not set(known_ids).intersection(ids(continued))
        known_ids.extend(ids(continued))
        check_blob(1, sequence, 8, 1)
        assert page_ids(1, sequence) == known_ids
        empty_chunks = cli(1, "allocate", "logs", empty_sequence, "auto", 1, "--request-id=populate-empty")
        empty_ids = ids(empty_chunks)
        check_blob(1, empty_sequence, 1, 1)

        masters[0].start()
        eventually(lambda: healthy(0), "restarted master's topology health")
        lsn = int(state(1)["last_applied"])
        eventually(lambda: follower_has(0, sequence, 8, 1, lsn), "restarted follower catalog")
        rejected(0, "blob-get", "logs", sequence)
        fha(1, "snapshot", 1)
        fha(1, "snapshot", 2)

        # Discard all process memory, including every metadata voter cache.
        for process in masters + voters:
            process.stop(kill=True)
        for process in voters + masters:
            process.start()
        for peer in range(2):
            eventually(lambda peer=peer: healthy(peer), f"restarted master {peer} data-server health")
        fha(0, "campaign", 1)
        fha(1, "campaign", 2)
        check_blob(0, sequence, 8, 1)
        check_blob(0, empty_sequence, 1, 1)
        check_blob(1, other_sequence, 2, 2)
        assert page_ids(0, sequence) == known_ids
        assert page_ids(0, empty_sequence) == empty_ids
        assert page_ids(1, other_sequence) == other_ids
        assert ids(cli(0, "allocate", "logs", sequence, second["next_cursor"], 3,
                       "--request-id=after-takeover")) == ids(continued)

        # Zero-Chunk allocation isolates metadata quorum availability from
        # ordinary data placement, which correctly requires healthy replicas.
        voters[0].stop(kill=True)
        voters[1].stop(kill=True)
        quorum_blob = cli(0, "blob-allocate", "logs", 1, "--shard=1", "--request-id=three-voters")["blobs"][0]
        quorum_sequence = int(quorum_blob["seq_id"])
        assert quorum_sequence not in acknowledged_sequences
        acknowledged_sequences.add(quorum_sequence)
        check_blob(0, quorum_sequence, 0, 1)
        applied = int(state(0)["last_applied"])
        eventually(lambda: follower_has(1, quorum_sequence, 0, 1, applied), "3/5 Blob catalog replication")

        voters[2].stop(kill=True)
        cli(0, "blob-allocate", "logs", 1, "--shard=1", "--request-id=uncertain", success=False)
        assert int(state(0)["last_applied"]) == applied, "failed allocation was speculatively applied"
        cli(0, "blob-get", "logs", sequence, success=False)
        backup_before = (root / "master-0/configuration.pb").read_bytes()
        cli(0, "server-disable", "s0", success=False)
        assert (root / "master-0/configuration.pb").read_bytes() == backup_before, "quorum loss fell back to local file"
        check_blob(0, sequence, 8, 1, True)
        assert page_ids(0, sequence, True) == known_ids

        for voter in voters[:3]:
            voter.start()
        eventually(lambda: campaign_after_restart(1, 1), "campaign after metadata voters restart")
        check_blob(1, sequence, 8, 1)
        check_blob(1, quorum_sequence, 0, 1)
        assert page_ids(1, sequence) == known_ids
        # Recovery may adopt the complete uncertain batch. Its retry must
        # either find that exact result or create one fresh non-reused Blob.
        retried = cli(1, "blob-allocate", "logs", 1, "--shard=1", "--request-id=uncertain")["blobs"][0]
        retried_sequence = int(retried["seq_id"])
        assert retried_sequence not in acknowledged_sequences
        check_blob(1, retried_sequence, 0, 1)
        again = cli(1, "blob-allocate", "logs", 1, "--shard=1", "--request-id=uncertain")["blobs"][0]
        assert int(again["seq_id"]) == retried_sequence
        print("PASS FMaster Blob FHA onebox: durable IDs, pagination, dedup, two shards, takeover, snapshots, restart, 3/5 and 2/5")
    finally:
        for process in masters + voters:
            process.stop()


if __name__ == "__main__":
    if path := os.getenv("FSTORE_BLOB_FHA_ARTIFACTS"):
        root = Path(path); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-blob-fha-onebox-") as directory:
            verify(Path(directory))
