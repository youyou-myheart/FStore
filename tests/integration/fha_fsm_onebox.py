"""Real leader propose/apply and follower replay with five durable metadata voters."""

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
        # Deliberately omit kv_fsm: the normal configuration enables the KV FSM.
        config.write_text("\n".join([
            f'node_id: "fsm-master-{i}"', "bucket_count: 16", "capacity: 16384",
            "heartbeat_interval_ms: 100", "election_timeout_ms: 1000", "replicate_configuration: false",
            *(f"meta_endpoints: {json.dumps(value)}" for value in addresses[:5]),
            'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 16 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={data}", f"--listen={addresses[5+i]}",
                                f"--fha-config={config}"], addresses[5+i], root / f"master-{i}.log"))

    def cli(peer, command, *args, success=True):
        result = subprocess.run([BUILD / "fha_cli", addresses[5+peer], command, *map(str, args)],
                                capture_output=True, timeout=15)
        if (result.returncode == 0) != success:
            diagnoses = []
            for address in addresses[5:]:
                state = subprocess.run([BUILD / "fha_cli", address, "status", "1"], capture_output=True, timeout=15)
                diagnoses.append({"endpoint": address, "stdout": state.stdout.decode(errors="replace"), "stderr": state.stderr.decode(errors="replace")})
            (root / "failure-status.json").write_text(json.dumps(diagnoses, indent=2))
        assert (result.returncode == 0) == success, (peer, command, args, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr

    observed_states = {}

    def status(peer):
        result = cli(peer, "status", 1)["shard"]
        observed_states[peer] = result
        return result

    def eventually(predicate, description, timeout=12):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            last = predicate()
            if last:
                return last
            time.sleep(.04)
        raise AssertionError(f"{description} timed out: {last}; last states={observed_states}")

    stable_primary = {"identity": None, "since": 0.0}

    def sole_primary():
        states = [status(i) for i in range(2)]
        leaders = [i for i, state in enumerate(states) if state["leader"]]
        if len(leaders) != 1:
            stable_primary["identity"] = None
            return None
        leader = leaders[0]
        identity = (leader, states[leader]["slot"], states[leader]["manifest_id"])
        if stable_primary["identity"] != identity:
            stable_primary.update(identity=identity, since=time.monotonic())
            return None
        # Concurrent startup campaigns may still fence a briefly visible leader.
        # Establish a stable initial/restart term; never retry ambiguous test writes.
        follower = states[1 - leader]
        if (time.monotonic() - stable_primary["since"] < 1.0 or
                follower["observed_slot"] != states[leader]["slot"] or
                follower["observed_manifest_id"] != states[leader]["manifest_id"]):
            return None
        return leader, states

    def get(peer, key):
        result = cli(peer, "get", 1, key)
        value = base64.b64decode(result.get("value", ""), validate=True).decode()
        return result["found"], value, int(result["last_applied"])

    def has_value(peer, key, value, lsn):
        # LocalGet may refuse reads before startup replay has initialized the FSM.
        if int(status(peer)["last_applied"]) < lsn:
            return False
        found, actual, applied = get(peer, key)
        return found and actual == value and applied >= lsn

    def check_value(peer, key, value, lsn):
        result = get(peer, key)
        assert result[0] and result[1] == value and result[2] >= lsn, (peer, key, result, value, lsn)

    def set_value(peer, key, value, lsn):
        result = cli(peer, "set", 1, key, value)
        assert int(result["lsn"]) == lsn, result
        # Success includes leader apply, so a following local read needs no wait.
        check_value(peer, key, value, lsn)

    def pause(process):
        os.kill(process.process.pid, signal.SIGSTOP)
        paused.add(process.process.pid)

    def resume(process):
        os.kill(process.process.pid, signal.SIGCONT)
        paused.discard(process.process.pid)

    key = "blob/元数据\nkey"
    value = "first\nvalue\t\u00ff"
    try:
        for process in voters + masters:
            process.start()
        cli(0, "bootstrap", 1)
        leader, states = eventually(sole_primary, "initial automatic election")
        follower = 1 - leader
        assert states[leader]["fsm_enabled"]
        assert get(leader, "absent") == (False, "", 0)
        set_value(leader, key, value, 1)
        eventually(lambda: has_value(follower, key, value, 1), "follower first apply")
        set_value(leader, key, "", 2)
        eventually(lambda: has_value(follower, key, "", 2), "empty overwrite replication")
        assert not get(follower, "absent")[0]

        # A follower cannot append, and opaque interfaces cannot bypass Set validation.
        cli(follower, "set", 1, "rejected", "follower", success=False)
        cli(leader, "append", 1, "opaque-operation", success=False)
        cli(leader, "checkpoint", 1, "opaque-snapshot", success=False)
        assert int(status(leader)["last_applied"]) == 2

        # Repeated overwrites roll logs while leaving the checkpoint small.
        for lsn in range(3, 11):
            value = f"operation-{lsn}-" + "x" * 2200
            set_value(leader, key, value, lsn)
        eventually(lambda: has_value(follower, key, value, 10), "rolled logs apply")
        assert int(status(follower)["observed_log_sequence"]) >= 2
        assert int(cli(leader, "snapshot", 1)["lsn"]) == 10
        set_value(leader, "after-checkpoint", "committed", 11)
        eventually(lambda: has_value(follower, "after-checkpoint", "committed", 11), "checkpoint suffix apply")
        def checkpoint_matches():
            a, b = status(leader), status(follower)
            return (int(a["local_checkpoint_lsn"]) == 10 and int(b["local_checkpoint_lsn"]) == 10 and
                    a["local_checkpoint_id"] == b["local_checkpoint_id"] and
                    a["local_checkpoint_crc"] == b["local_checkpoint_crc"] and
                    a["local_checkpoint_bytes"] == b["local_checkpoint_bytes"])
        eventually(checkpoint_matches, "same-LSN local checkpoints")
        for peer in range(2):
            assert (root / f"master-{peer}.pbtxt.checkpoints/shard-1/checkpoint.current").is_file()

        # Restarting the follower discards all in-memory KV data. Its read-only
        # replay must recover both checkpoint state and the post-checkpoint Set.
        manifest = status(leader)["manifest_id"]
        masters[follower].stop(kill=True)
        masters[follower].start()
        eventually(lambda: has_value(follower, "after-checkpoint", "committed", 11), "restarted follower restore")
        check_value(follower, key, value, 11)
        assert status(leader)["manifest_id"] == manifest

        # The source writes a Manifest intent; the follower discovers it itself.
        # No direct Campaign RPC is sent to the destination.
        source, target = leader, follower
        cli(source, "transfer-leader", 1, f"fsm-master-{target}", manifest, "onebox-transfer")
        eventually(lambda: status(target)["leader"], "targeted Manifest leadership transfer")
        cli(source, "transfer-leader", 1, f"fsm-master-{target}", manifest, "onebox-transfer")
        leader, follower = target, source
        eventually(lambda: has_value(follower, "after-checkpoint", "committed", 11), "source follows transfer")

        # A stopped process cannot send heartbeats. Its follower must restore
        # before becoming writable and the resumed process must be fenced.
        previous_slot = int(status(leader)["slot"])
        pause(masters[leader])
        eventually(lambda: status(follower)["leader"], "automatic FSM takeover")
        assert int(status(follower)["slot"]) > previous_slot
        check_value(follower, key, value, 11)
        check_value(follower, "after-checkpoint", "committed", 11)
        set_value(follower, "takeover", "new-primary", 12)
        resume(masters[leader])
        eventually(lambda: not status(leader)["leader"], "old primary fencing")
        cli(leader, "set", 1, "rejected", "old-primary", success=False)
        leader, follower = follower, leader
        eventually(lambda: has_value(follower, "takeover", "new-primary", 12), "old primary follows new log")

        # Paused voters exercise actual RPC timeouts instead of connection
        # refusal. A surviving majority must keep both heartbeats and full FSM
        # tail/replay progressing on the retained quorum without early rollover.
        pause(voters[0])
        pause(voters[1])
        stable = status(leader)["manifest_id"]
        set_value(leader, "three-voters", "durable", 13)
        eventually(lambda: has_value(follower, "three-voters", "durable", 13), "3/5 follower apply")
        until = time.monotonic() + 2.2
        while time.monotonic() < until:
            assert int(status(leader)["last_applied"]) == 13
            assert not status(follower)["leader"]
            time.sleep(.08)

        assert status(leader)["manifest_id"] == stable, "surviving quorum unnecessarily elected a new Manifest"
        # Explicit takeover must copy the inherited checkpoint and suffix while
        # both masters remain alive and two voters continue timing out.
        recovered = cli(follower, "campaign", 1)
        assert int(recovered["recovery"]["last_lsn"]) == 13, recovered
        assert recovered["shard"]["manifest_id"] != stable, recovered
        assert int(recovered["shard"]["last_applied"]) == 13, recovered
        leader, follower = follower, leader
        eventually(lambda: not status(follower)["leader"], "slow-voter takeover fencing")
        check_value(leader, key, value, 13)
        check_value(leader, "three-voters", "durable", 13)
        set_value(leader, "slow-takeover", "applied", 14)
        eventually(lambda: has_value(follower, "slow-takeover", "applied", 14), "3/5 new-generation follower apply")
        stable = status(leader)["manifest_id"]
        until = time.monotonic() + 1.2
        while time.monotonic() < until:
            assert int(status(leader)["last_applied"]) == 14
            assert not status(follower)["leader"]
            time.sleep(.08)

        # An unsuccessful write must not be speculatively applied locally. Later
        # election recovery may adopt its uncertain suffix, which is permitted.
        pause(voters[2])
        cli(leader, "set", 1, "uncertain", "maybe-recovered", success=False)
        assert not get(leader, "uncertain")[0]
        assert int(status(leader)["last_applied"]) == 14

        # Kill all processes, discard master memory and replay persisted history.
        for process in masters + voters:
            process.stop(kill=True)
            # SIGKILL terminates a paused process directly. Never retain its PID
            # for the later cleanup SIGCONT after starting replacement processes.
            paused.discard(process.process.pid)
        for process in voters + masters:
            process.start()
        leader, _ = eventually(sole_primary, "full cluster restart")
        follower = 1 - leader
        for name, expected in ((key, value), ("after-checkpoint", "committed"),
                               ("takeover", "new-primary"), ("three-voters", "durable"),
                               ("slow-takeover", "applied")):
            check_value(leader, name, expected, 14)
            eventually(lambda name=name, expected=expected: has_value(follower, name, expected, 14),
                       "restarted follower committed state")
        last_lsn = int(status(leader)["last_applied"])
        assert last_lsn in (14, 15), last_lsn
        set_value(leader, "after-restart", "works", last_lsn + 1)
        eventually(lambda: has_value(follower, "after-restart", "works", last_lsn + 1), "post-restart replication")

        stopped = cli(leader, "step-down", 1)
        assert not stopped["shard"]["leader"] and int(stopped["shard"]["last_applied"]) == last_lsn + 1, stopped
        handed_over = cli(follower, "campaign", 1)
        assert handed_over["shard"]["leader"] and int(handed_over["shard"]["last_applied"]) == last_lsn + 1, handed_over
        leader, follower = follower, leader
        set_value(leader, "after-step-down", "applied", last_lsn + 2)
        eventually(lambda: has_value(follower, "after-step-down", "applied", last_lsn + 2), "explicit StepDown and successor apply")
        assert not get(leader, "rejected")[0]
        print("PASS FHA FSM onebox: quorum propose/apply, follower Set replay, rollover, checkpoint, takeover, 3/5, restart")
    finally:
        for pid in list(paused):
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        for process in masters + voters:
            process.stop()


if __name__ == "__main__":
    if path := os.getenv("FSTORE_FHA_FSM_ARTIFACTS"):
        root = Path(path); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-fha-fsm-") as directory:
            verify(Path(directory))
