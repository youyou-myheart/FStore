"""Compare Blob catalogs and continue real I/O after automatic FMaster failover."""

import copy
import json
import os
from pathlib import Path
import re
import signal
import shutil
import subprocess
import tempfile
import time

from fmaster import BUILD, Process, endpoint
from fmaster_blob_fha_onebox import index_hash


def verify(root):
    started = time.monotonic()
    addresses = [endpoint() for _ in range(7)]
    voters, masters, disks = [], [], []
    report = {
        "status": "running", "artifact_directory": str(root),
        "metadata_voters": 5, "masters": 2, "shards": 1,
        "heartbeat_interval_ms": 100, "election_timeout_ms": 1000,
        "initial_blob_count": 24, "failovers": [],
        "catalog_blob_comparisons": 0, "payload_copies_verified": 0,
        "payload_bytes_verified": 0, "physical_chunks": 0,
    }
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
            f'node_id: "blob-failover-{i}"', "bucket_count: 16", "capacity: 1048576",
            "rpc_timeout_ms: 100", "heartbeat_interval_ms: 100", "election_timeout_ms: 1000",
            "automatic_election: true", "kv_fsm: true",
            *(f"meta_endpoints: {json.dumps(value)}" for value in addresses[:5]),
            'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 16 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={directory}",
                                f"--listen={addresses[5+i]}", f"--config={topology}",
                                f"--fha-config={config}", "--heartbeat-interval-ms=100",
                                "--heartbeat-timeout-ms=1000", "--probe-timeout-ms=300"],
                               addresses[5+i], root / f"master-{i}.log"))

    observed, records, issued_ids, paused = {}, {}, set(), set()

    def run(tool, address, *args):
        return subprocess.run([BUILD / tool, address, *map(str, args)],
                              capture_output=True, timeout=20)

    def command(tool, peer, *args):
        deadline = time.monotonic() + 5
        while True:
            result = run(tool, addresses[5+peer], *args)
            # Configuration propagation explicitly rejects before executing
            # the command. Retry only that response with identical arguments
            # and request_id; transport/lease/quorum failures still fail here.
            busy = re.fullmatch(rb"FMaster error \(CONFLICT\): (?:FHA shard \d+: )?configuration is busy; retry\n?", result.stderr)
            if not (tool == "fmaster_cli" and result.returncode and busy and time.monotonic() < deadline):
                break
            time.sleep(.02)
        assert result.returncode == 0, (tool, peer, args, result.stdout, result.stderr)
        return json.loads(result.stdout)

    def cli(peer, *args):
        return command("fmaster_cli", peer, *args)

    def fha(peer, *args):
        return command("fha_cli", peer, *args)

    def rejected(peer, *args):
        result = run("fmaster_cli", addresses[5+peer], *args)
        assert result.returncode != 0 and b"FMaster error (CONFLICT):" in result.stderr, result

    def state(peer):
        value = fha(peer, "status", 1)["shard"]
        observed[peer] = value
        return value

    def eventually(predicate, description, timeout=12):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.04)
        raise AssertionError(f"{description} timed out; observed states={observed}")

    def healthy(peer):
        result = subprocess.run([BUILD / "fmaster_cli", addresses[5+peer], "list"], capture_output=True, timeout=20)
        if result.returncode:
            assert b"FMaster error (CONFLICT):" in result.stderr, result.stderr
            return False
        servers = json.loads(result.stdout)["servers"]
        return len(servers) == 5 and all(server["online"] and
                                       all(disk["healthy"] for disk in server["disks"])
                                       for server in servers)

    def sole_primary():
        states = [state(peer) for peer in range(2)]
        leaders = [peer for peer, value in enumerate(states) if value["leader"]]
        return (leaders[0], states) if len(leaders) == 1 else None

    def chunks(response):
        return [route["chunk_id"] for route in response["chunks"]]

    def create(peer, count, token):
        args = ("blob-create", "logs", count, "--shard=1", f"--request-id={token}")
        result = cli(peer, *args)
        sequence = int(result["blob"]["seq_id"])
        ids = chunks(result)
        assert sequence not in records and len(ids) == count, result
        assert len(set(ids)) == count and not issued_ids.intersection(ids), result
        issued_ids.update(ids)
        record = {"blob": copy.deepcopy(result["blob"]), "ids": ids,
                  "create_args": args, "create_ids": list(ids), "last_append": None}
        records[sequence] = record
        return record, result

    def append_ids(peer, record, count, token):
        blob = record["blob"]
        args = ("allocate", "logs", blob["seq_id"], blob["next_cursor"], count,
                f"--request-id={token}")
        result = cli(peer, *args)
        ids = chunks(result)
        assert len(ids) == count and len(set(ids)) == count and not issued_ids.intersection(ids), result
        issued_ids.update(ids)
        record["ids"].extend(ids)
        # AllocateChunks returns routes, not the updated Blob. Predict those
        # fields locally so the final ACK can be followed directly by SIGKILL.
        blob["chunk_count"] = str(int(blob["chunk_count"]) + count)
        blob["revision"] = str(int(blob["revision"]) + 1)
        if "next_cursor" in result:
            blob["next_cursor"] = result["next_cursor"]
        else:
            blob.pop("next_cursor", None)
        record["last_append"] = (args, ids)
        return result

    def catalog_entry(peer, record, stale=False):
        sequence = record["blob"]["seq_id"]
        options = ("--stale",) if stale else ()
        found = cli(peer, "blob-get", "logs", sequence, *options)
        assert found["blob"] == record["blob"], (peer, found, record["blob"])
        if not stale:
            assert found["leader"], found
        collected, after = [], None
        while True:
            page_options = ["--limit=3", *options]
            if after is not None:
                page_options.append(f"--after={after}")
            page = cli(peer, "blob-chunks", "logs", sequence, *page_options)
            assert page["blob"] == record["blob"], (peer, page, record["blob"])
            batch = page["chunk_ids"]
            assert len(batch) <= 3
            for chunk_id in batch:
                assert len(chunk_id) == 32 and int(chunk_id[:16], 16) == int(sequence), page
                assert int(chunk_id[16:18], 16) == record["blob"]["space_id"], page
                cursor = index_hash(int(chunk_id[18:], 16))
                assert after is None or cursor > after, page
                after = cursor
            collected.extend(batch)
            if "next_after_cursor" not in page:
                break
            assert batch and int(page["next_after_cursor"]) == after, page
        assert collected == record["ids"], (peer, sequence, collected, record["ids"])
        report["catalog_blob_comparisons"] += 1
        return found["blob"], collected

    def compare_catalog(primary, follower=None):
        if follower is not None:
            applied = int(state(primary)["last_applied"])
            eventually(lambda: int(state(follower)["last_applied"]) >= applied,
                       "follower applies all acknowledged Blob changes")
        for record in records.values():
            actual = catalog_entry(primary, record)
            if follower is not None:
                assert catalog_entry(follower, record, True) == actual

    def replay_allocation(peer, record):
        applied = int(state(peer)["last_applied"])
        original = cli(peer, *record["create_args"])
        assert original["blob"]["seq_id"] == record["blob"]["seq_id"]
        assert chunks(original) == record["create_ids"], original
        args, ids = record["last_append"]
        assert chunks(cli(peer, *args)) == ids
        assert int(state(peer)["last_applied"]) == applied, "idempotent retry committed another allocation"
        catalog_entry(peer, record)

    def data(route, *args, address=None):
        replicas = [replica["endpoint"] for replica in route["pg"]["replicas"]]
        assert len(replicas) == 3 and len(set(replicas)) == 3, route
        result = run("chunk_cli", address or ",".join(replicas), *args,
                     f"--pg-epoch={route['pg']['epoch']}")
        assert result.returncode == 0, (args, result.stdout, result.stderr)
        return result.stdout

    def verify_payload(route, payload):
        chunk_id = route["chunk_id"]
        assert data(route, "read", chunk_id, 0, len(payload)) == payload
        for replica in route["pg"]["replicas"]:
            assert data(route, "read", chunk_id, 0, len(payload), address=replica["endpoint"]) == payload
            report["payload_copies_verified"] += 1
            report["payload_bytes_verified"] += len(payload)

    def write_payload(route, payload, name, offset=0):
        path = root / name
        path.write_bytes(payload)
        assert data(route, "append", route["chunk_id"], offset, 0, path).split() == [
            str(offset).encode(), str(len(payload)).encode()]
        assert int(data(route, "sync", route["chunk_id"], offset + len(payload))) == offset + len(payload)

    def create_physical(route, payload, name):
        data(route, "create", route["chunk_id"], route["space"]["spec"]["chunk_size"])
        write_payload(route, payload, name)
        verify_payload(route, payload)
        report["physical_chunks"] += 1

    def pause(peer):
        pid = masters[peer].process.pid
        os.kill(pid, signal.SIGSTOP)
        paused.add(pid)
        eventually(lambda: "\nState:\tT" in Path(f"/proc/{pid}/status").read_text(),
                   "standby process stops before the final allocation")

    def resume(peer):
        pid = masters[peer].process.pid
        os.kill(pid, signal.SIGCONT)
        paused.discard(pid)

    def takeover(primary, follower, previous, standby, marker, cycle, resume_standby=False):
        # The caller's immediately preceding RPC was the acknowledged final
        # allocation. No follower progress barrier or metadata read goes here.
        killed_at = time.monotonic()
        masters[primary].stop(kill=True)
        if resume_standby:
            resume(follower)

        def elected():
            current = state(follower)
            return current if current["leader"] and int(current["slot"]) > int(previous["slot"]) else None

        replacement = eventually(elected, "automatic primary takeover")
        leader_ms = (time.monotonic() - killed_at) * 1000
        assert replacement["manifest_id"] != previous["manifest_id"]
        assert int(replacement["slot"]) > int(standby["slot"]), (standby, replacement)
        assert int(replacement["automatic_campaign_successes"]) > int(standby["automatic_campaign_successes"]), (standby, replacement)
        expected_lsn = int(previous["last_applied"]) + 1
        assert int(replacement["last_applied"]) >= expected_lsn, (previous, replacement)
        if resume_standby:
            assert int(standby["last_applied"]) < expected_lsn

        def readable():
            result = run("fmaster_cli", addresses[5+follower], "blob-get", "logs", marker["blob"]["seq_id"])
            if result.returncode:
                assert (b"FMaster error (CONFLICT):" in result.stderr or
                        b"FMaster error (STORAGE_ERROR):" in result.stderr), result.stderr
                return None
            value = json.loads(result.stdout)
            # A successful strong read must already include the final ACK.
            assert value["leader"] and value["blob"] == marker["blob"], (value, marker["blob"])
            return value

        first_read = eventually(readable, "first successful strong Blob read")
        read_ms = (time.monotonic() - killed_at) * 1000
        fresh, response = create(follower, cycle + 1, f"after-failover-{cycle}")
        cli(follower, "pg-bind", "logs", 500000 + cycle * 200, 200)
        write_ms = (time.monotonic() - killed_at) * 1000
        report["failovers"].append({
            "cycle": cycle, "old_primary": primary, "new_primary": follower,
            "kill_to_leader_ms": round(leader_ms, 3),
            "kill_to_strong_read_ms": round(read_ms, 3),
            "kill_to_metadata_write_ms": round(write_ms, 3),
            "recovered_applied_lsn": first_read["applied_lsn"],
            "old_slot": previous["slot"], "new_slot": replacement["slot"],
            "standby_automatic_elections_before": standby["automatic_campaign_successes"],
            "standby_automatic_elections_after": replacement["automatic_campaign_successes"],
            "standby_last_applied_before_kill": standby["last_applied"],
            "final_ack_lsn": expected_lsn,
            "standby_paused_before_final_ack": resume_standby,
        })
        return fresh, response

    def restart_as_follower(old_primary, primary):
        manifest = state(primary)["manifest_id"]
        # Rejoin without ANY local topology/Space backup or startup topology.
        shutil.rmtree(root / f"master-{old_primary}")
        masters[old_primary].command = [arg for arg in masters[old_primary].command
                                        if not str(arg).startswith("--config=")]
        masters[old_primary].start()
        eventually(lambda: healthy(old_primary), "restarted master's FServer topology")
        compare_catalog(primary, old_primary)
        assert cli(old_primary, "list")["topology"] == cli(primary, "list")["topology"]
        assert cli(old_primary, "spaces")["spaces"] == cli(primary, "spaces")["spaces"]
        assert cli(old_primary, "pg", "logs", 500200) == cli(primary, "pg", "logs", 500200)
        assert (root / f"master-{old_primary}" / "configuration.pb").read_bytes() == (root / f"master-{primary}" / "configuration.pb").read_bytes()
        rejected(old_primary, "server-disable", "s0")
        assert not state(old_primary)["leader"]
        rejected(old_primary, "blob-get", "logs", next(iter(records)))
        rejected(old_primary, "blob-create", "logs", 1, "--shard=1", "--request-id=wrong-primary")
        assert state(primary)["manifest_id"] == manifest
        return manifest

    try:
        for process in voters + masters:
            process.start()
        fha(0, "bootstrap", 1)
        leader, states = eventually(sole_primary, "initial automatic election")
        follower = 1 - leader
        assert states[leader]["fsm_enabled"] and states[leader]["automatic_election"]
        report["initial_primary"] = leader
        report["rejoin_with_empty_local_backup"] = True
        for peer in range(2):
            eventually(lambda peer=peer: healthy(peer), f"master {peer} topology ready")
        cli(leader, "space-create", "logs", 3, 65536, "--placement=single-dc")
        eventually(lambda: cli(follower, "spaces")["spaces"] == cli(leader, "spaces")["spaces"], "Space configuration replication")

        for number in range(report["initial_blob_count"]):
            record, response = create(leader, number % 5 + 1, f"initial-{number}")
            append_ids(leader, record, number % 3 + 1, f"initial-extend-{number}")
            if number == 0:
                marker, old_route = record, response["chunks"][0]
            if number == 11:
                compare_catalog(leader, follower)
                report["checkpoint_lsn"] = fha(leader, "snapshot", 1)["lsn"]
        compare_catalog(leader, follower)
        assert int(state(leader)["last_applied"]) > int(report["checkpoint_lsn"])

        old_payload = bytes(range(256)) * 32
        create_physical(old_route, old_payload, "old-payload.bin")
        previous = state(leader)
        standby = state(follower)
        append_ids(leader, marker, 4, "last-ack-before-first-kill")
        fresh, fresh_response = takeover(leader, follower, previous, standby, marker, 1)
        leader, follower = follower, leader
        compare_catalog(leader)
        replay_allocation(leader, marker)
        append_ids(leader, marker, 2, "continue-after-first-failover")

        located = cli(leader, "locate", "logs", old_route["chunk_id"])["chunk"]
        expected_route = copy.deepcopy(old_route)
        expected_route["space"]["bound_pgs"] = 400
        assert located == expected_route, (located, expected_route)
        verify_payload(located, old_payload)
        suffix = b"after-primary-failover\x00" * 128
        write_payload(located, suffix, "old-suffix.bin", len(old_payload))
        old_payload += suffix
        verify_payload(located, old_payload)
        new_route = fresh_response["chunks"][0]
        new_payload = bytes(reversed(range(256))) * 32
        create_physical(new_route, new_payload, "new-payload.bin")
        restart_as_follower(follower, leader)

        previous = state(leader)
        standby = state(follower)
        pause(follower)
        append_ids(leader, marker, 3, "last-ack-before-second-kill")
        takeover(leader, follower, previous, standby, marker, 2, resume_standby=True)
        leader, follower = follower, leader
        compare_catalog(leader)
        replay_allocation(leader, marker)
        append_ids(leader, marker, 1, "continue-after-second-failover")
        for route, payload in ((old_route, old_payload), (new_route, new_payload)):
            recovered = cli(leader, "locate", "logs", route["chunk_id"])["chunk"]
            expected_route = copy.deepcopy(route)
            expected_route["space"]["bound_pgs"] = 600
            assert recovered == expected_route, (recovered, expected_route)
            verify_payload(recovered, payload)
        manifest = restart_as_follower(follower, leader)
        stable_until = time.monotonic() + 1.2
        while time.monotonic() < stable_until:
            assert state(leader)["manifest_id"] == manifest
            assert not state(follower)["leader"]
            time.sleep(.08)

        report.update(status="passed", blob_count=len(records), allocated_chunk_ids=len(issued_ids),
                      final_applied_lsn=state(leader)["last_applied"],
                      duration_ms=round((time.monotonic() - started) * 1000, 3))
        assert len(issued_ids) == sum(int(record["blob"]["chunk_count"]) for record in records.values())
        print(json.dumps(report, sort_keys=True), flush=True)
    except BaseException as error:
        # Capture both live roles before finally stops them; a later retry
        # cannot diagnose an intermittent election from an earlier run.
        report["failure_states"] = {}
        for peer, process in enumerate(masters):
            if process.process is not None and process.process.poll() is None and process.process.pid not in paused:
                try: report["failure_states"][peer] = state(peer)
                except Exception as diagnostic: report["failure_states"][peer] = {"diagnostic_error": repr(diagnostic)}
        report["failure_log_tails"] = {}
        for log in sorted(root.glob("*.log")):
            report["failure_log_tails"][log.name] = log.read_text(errors="replace").splitlines()[-40:]
        print(json.dumps({"failure_states": report["failure_states"], "failure_log_tails": report["failure_log_tails"], "artifact_directory": str(root)}, sort_keys=True), flush=True)
        report.update(status="failed", error=repr(error), observed_states=observed,
                      duration_ms=round((time.monotonic() - started) * 1000, 3))
        raise
    finally:
        cleanup_errors = []
        for pid in paused:
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        for process in masters + voters:
            try:
                process.stop()
            except Exception as error:
                cleanup_errors.append(repr(error))
        if cleanup_errors:
            report["cleanup_errors"] = cleanup_errors
        (root / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
        assert not cleanup_errors, cleanup_errors


if __name__ == "__main__":
    artifacts = os.environ.get("FSTORE_TEST_ARTIFACT_DIR")
    if artifacts:
        parent = Path(artifacts).resolve()
        parent.mkdir(parents=True, exist_ok=True)
        directory = Path(tempfile.mkdtemp(prefix="fmaster-blob-failover-", dir=parent))
        print(f"FMaster Blob failover artifacts: {directory}", flush=True)
        verify(directory)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-blob-failover-") as directory:
            verify(Path(directory))
