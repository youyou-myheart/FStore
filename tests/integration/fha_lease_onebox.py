"""Real automatic FHA election from 100 ms log heartbeats and 1 s no progress."""

import base64
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
import time

from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(7)]
    voters, masters, paused = [], [], set()
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        voters.append(Process([BUILD / "chunk_server", disk, addresses[i], "--append-sync=none"],
                              addresses[i], root / f"voter-{i}.log"))
    for i in range(2):
        data = root / f"master-{i}"
        data.mkdir()
        config = root / f"master-{i}.pbtxt"
        config.write_text("\n".join([
            f'node_id: "master-{i}"', "bucket_count: 16", "capacity: 16384",
            "heartbeat_interval_ms: 100", "election_timeout_ms: 1000", "automatic_election: true", "kv_fsm: false",
            *(f"meta_endpoints: {json.dumps(value)}" for value in addresses[:5]),
            'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 16 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={data}", f"--listen={addresses[5+i]}",
                                f"--fha-config={config}"], addresses[5+i], root / f"master-{i}.log"))

    def cli(peer, command, *args, success=True):
        result = subprocess.run([BUILD / "fha_cli", addresses[5+peer], command, *map(str, args)],
                                capture_output=True, timeout=15)
        assert (result.returncode == 0) == success, (peer, command, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr

    def status(peer):
        return cli(peer, "status", 1)["shard"]

    def state_when(peer, predicate):
        value = status(peer)
        return value if predicate(value) else None

    def eventually(predicate, timeout=12):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = predicate()
            if last:
                return last
            time.sleep(.04)
        raise AssertionError(f"condition timed out: {last}")

    def sole_primary():
        states = [status(i) for i in range(2)]
        leaders = [i for i, item in enumerate(states) if item["leader"]]
        return (leaders[0], states) if len(leaders) == 1 else None

    def pause(process):
        os.kill(process.process.pid, signal.SIGSTOP)
        paused.add(process.process.pid)

    def resume(process):
        os.kill(process.process.pid, signal.SIGCONT)
        paused.discard(process.process.pid)

    def position(item):
        return tuple(int(item[key]) for key in ("observed_slot", "observed_log_sequence", "observed_log_length"))

    try:
        for process in voters + masters:
            process.start()
        cli(0, "bootstrap", 1)
        leader, states = eventually(sole_primary)
        follower = 1 - leader
        manifest = states[leader]["manifest_id"]
        observed = eventually(lambda: state_when(follower, lambda s: s["has_observed_progress"] and int(s["observed_log_length"])))
        initial_position = position(observed)
        root_sizes = [next((root / f"disk-{i}" / ".meta_space").glob("pg-*/0000100000000000ff00000000000001.meta")).stat().st_size for i in range(5)]
        # Idle heartbeats keep followers from starting an election. No business
        # writes or mutating root reads are needed to renew this local timer.
        until = time.monotonic() + 2.2
        while time.monotonic() < until:
            assert status(leader)["manifest_id"] == manifest
            standby = status(follower)
            assert not standby["leader"], (standby, status(leader))
            time.sleep(.08)
        observed = status(follower)
        assert position(observed) > initial_position and int(status(leader)["last_lsn"]) == 0
        assert [next((root / f"disk-{i}" / ".meta_space").glob("pg-*/0000100000000000ff00000000000001.meta")).stat().st_size for i in range(5)] == root_sizes

        for lsn in range(1, 9):
            data = f"operation-{lsn}-" + "x" * 2200
            assert int(cli(leader, "append", 1, data)["lsn"]) == lsn
        # Log rollover decreases byte length but increases log_sequence.
        eventually(lambda: int(status(follower)["observed_log_sequence"]) >= 2)
        cli(leader, "checkpoint", 1, "snapshot-eight")
        assert int(cli(leader, "append", 1, "after-checkpoint")["lsn"]) == 9
        eventually(lambda: int(status(follower)["lease_remaining_ms"]) >= 700)
        previous_slot = int(status(leader)["slot"])
        pause(masters[leader])
        time.sleep(.2)
        assert not status(follower)["leader"], "follower elected before its no-progress timeout"
        replacement = eventually(lambda: state_when(follower, lambda s: s["leader"] and int(s["slot"]) > previous_slot))
        assert replacement["manifest_id"] != manifest and int(replacement["last_lsn"]) == 9
        assert int(cli(follower, "append", 1, "after-auto-takeover")["lsn"]) == 10
        # Explicit re-election exposes the replay result and also exercises the
        # same new-Manifest path used by automatic elections.
        replay = cli(follower, "campaign", 1)["recovery"]
        assert replay["has_checkpoint"] and int(replay["checkpoint_lsn"]) == 8
        assert base64.b64decode(replay["checkpoint_data"]) == b"snapshot-eight"
        assert [(int(e["lsn"]), base64.b64decode(e["data"]).decode()) for e in replay["entries"]] == [
            (9, "after-checkpoint"), (10, "after-auto-takeover")]
        resume(masters[leader])
        eventually(lambda: not status(leader)["leader"])
        cli(leader, "append", 1, "stale-primary", success=False)
        leader, follower = follower, leader

        # STOP, rather than kill, exercises actual RPC timeout paths. Available
        # three voters retain committed data and keep using the current Manifest.
        pause(voters[0]); pause(voters[1])
        stable = status(leader)["manifest_id"]
        assert int(cli(leader, "append", 1, "three-voters")["lsn"]) == 11
        until = time.monotonic() + 2.2
        while time.monotonic() < until:
            assert int(status(leader)["last_lsn"]) == 11
            standby = status(follower)
            assert not standby["leader"], (standby, status(leader))
            time.sleep(.08)
        assert status(leader)["manifest_id"] == stable, "surviving quorum unnecessarily elected a new Manifest"
        # Both FMasters remain running during a further takeover with two slow
        # voters and multiple ancestor manifests. Recovery must not repeatedly
        # wait for the same unavailable peers at every ancestor.
        old_leader = leader
        recovered = cli(follower, "campaign", 1)
        assert int(recovered["recovery"]["last_lsn"]) == 11
        assert recovered["shard"]["manifest_id"] != stable
        leader, follower = follower, leader
        eventually(lambda: not status(old_leader)["leader"])
        stable = status(leader)["manifest_id"]
        until = time.monotonic() + 1.2
        while time.monotonic() < until:
            assert int(status(leader)["last_lsn"]) == 11 and not status(follower)["leader"]
            time.sleep(.08)
        pause(voters[2])
        eventually(lambda: not status(leader)["leader"])
        cli(leader, "append", 1, "no-majority", success=False)
        assert not status(follower)["leader"]
        for voter in voters[:3]:
            resume(voter)
        new_leader, _ = eventually(sole_primary)
        last_lsn = int(status(new_leader)["last_lsn"])
        assert last_lsn >= 11
        assert int(cli(new_leader, "append", 1, "after-quorum-returns")["lsn"]) == last_lsn + 1
        print("PASS automatic FHA lease: idle heartbeat, read-only tail, rollover, 1s timeout, paused-primary fencing, 3/5 durability without heartbeat election churn")
    finally:
        for pid in list(paused):
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        for process in masters + voters:
            process.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="fstore-fha-lease-") as directory:
        verify(Path(directory))
