"""Managed Volumes, online budgets, full target, repeated crashes, and safe retirement."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(7)]
    paths = [[root / f"s{s}-v{v}" for v in range(2)] for s in range(3)]
    for pair in paths:
        for path in pair:
            path.mkdir()
    ports = [[addresses[1+s], addresses[4+s]] for s in range(3)]
    config = root / "topology.pbtxt"
    config.write_text('\n'.join(
        f'servers {{ id: "s{s}" endpoint: "{ports[s][0]}" datacenter: "a" ' +
        ' '.join(f'disks {{ id: "v{v}" path: {json.dumps(str(paths[s][v]))} data_endpoint: "{ports[s][v]}" }}' for v in range(2)) + ' }'
        for s in range(3)))
    nodes = [Process([BUILD / "chunk_server", paths[s][0], ports[s][0], f"--server-id=s{s}"],
                     ports[s][0], root / f"s{s}.log") for s in range(3)]
    master = Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={root / 'master'}", f"--config={config}",
                      f"--listen={addresses[0]}", "--heartbeat-interval-ms=100", "--heartbeat-timeout-ms=2000",
                      "--probe-timeout-ms=1000", "--recovery-grace-ms=1000", "--recovery-interval-ms=200"],
                     addresses[0], root / "master.log")

    def run(tool, address, *args, data=None, ok=True):
        r = subprocess.run([BUILD / tool, address, *map(str, args)], input=data, capture_output=True, timeout=30)
        assert (r.returncode == 0) == ok, (tool, args, r.stdout, r.stderr)
        return r.stdout if ok else r.stderr

    def cli(*args):
        return json.loads(run("fmaster_cli", addresses[0], *args))

    def wait(operation, message, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            result = operation()
            if result:
                return result
            time.sleep(.04)
        raise AssertionError((message, cli("recoveries"), [p.log.read_text()[-2000:] for p in nodes]))

    def job():
        jobs = cli("recoveries", "logs")["recoveries"]
        return jobs[0] if jobs else None

    def policy(paused):
        file = root / "recovery.pbtxt"
        file.write_text(f'paused: {str(paused).lower()} max_active: 1 page_chunks: 1 round_budget_ms: 250 retry_min_ms: 100 retry_max_ms: 400')
        cli("recovery-set", file)

    def ready():
        return all(s["online"] and len(s["disks"]) == 2 and all(d["volume_ready"] and d["healthy"] for d in s["disks"])
                   for s in cli("list")["servers"])

    try:
        for node in nodes:
            node.start()
        master.start(); wait(ready, "Volumes did not activate")
        # A bad Volume configuration must not mark the entire FServer offline.
        alias = root / "alias"; alias.symlink_to(paths[2][0], target_is_directory=True)
        cli("volume-set", "s2", "alias", alias, endpoint())
        def isolated_error():
            state = next(s for s in cli("list")["servers"] if s["server_id"] == "s2")
            disk = next(d for d in state["disks"] if d["id"] == "alias")
            return state["online"] and bool(disk["error"]) and not disk["volume_ready"]
        wait(isolated_error, "bad Volume did not fail independently")
        cli("disk-remove", "s2", "alias"); wait(ready, "healthy Volumes did not recover config confirmation")
        # A previously opened Volume losing its directory must be reported as
        # unhealthy without taking the sibling Volume or entire node offline.
        detached = root / "s2-v1-detached"
        paths[2][1].rename(detached)
        try:
            def isolated_loss():
                state = next(s for s in cli("list")["servers"] if s["server_id"] == "s2")
                disks = {d["id"]: d for d in state["disks"]}
                return state["online"] and disks["v0"]["healthy"] and not disks["v1"]["healthy"] and not disks["v1"]["volume_ready"]
            wait(isolated_loss, "lost Volume directory affected sibling health")
        finally:
            detached.rename(paths[2][1])
        wait(ready, "restored Volume directory did not recover")
        cli("space-create", "logs", 3, 1048576, "--initial-pgs=1")
        route = cli("pg", "logs", 0)["pgs"][0]
        assert len({n["server_id"] for n in route["replicas"]}) == 3
        selected = next(n for n in route["replicas"] if n["server_id"] == "s0")
        old_v = int(selected["volume_id"][1:]); new_v = 1 - old_v
        count, length = 19, 131089
        ids = subprocess.run([BUILD / "pg_recovery_client_test", "seed", addresses[0], "logs", str(count), str(length)],
                             capture_output=True, timeout=30)
        assert ids.returncode == 0, ids.stderr
        keys = ids.stdout.decode().splitlines(); assert len(keys) == count
        for n in route["replicas"]:
            path = paths[int(n["server_id"][1:])][int(n["volume_id"][1:])]
            for key in keys:
                candidates = list((path / key[:2]).glob(key + '.*'))
                assert len(candidates) == 1 and candidates[0].read_bytes() == b'x' * length
        # A non-PG legacy chunk on the sibling Volume must not be fenced/deleted.
        sibling = "a" * 32
        run("chunk_cli", ports[0][new_v], "create", sibling, 4096)
        run("chunk_cli", ports[0][new_v], "append", sibling, 0, 0, "-", data=b"unaffected")
        cli("traffic-set", "s0", 8 * 1024 * 1024)
        wait(lambda: int(cli("list")["servers"][0]["traffic_bytes_per_second"]) == 8 * 1024 * 1024, "rate not applied")
        scan = root / "scan.pbtxt"; scan.write_text('scan_entries_per_second: 7 scan_budget_ms: 1')
        cli("storage-set", "s0", scan)
        wait(lambda: int(cli("list")["servers"][0].get("storage_capacity", {}).get("scan_entries_per_second", 0)) == 7, "scan policy not applied")
        policy(True); cli("disk-disable", "s0", selected["volume_id"])
        time.sleep(.4); assert job() is None, "paused scheduler created a job"
        policy(False)
        progress = wait(lambda: (j := job()) and j["phase"] == "COPYING" and j["cursor"] and j, "copy did not make durable progress")
        assert progress["planned_move"]
        policy(True)
        # This affects both directories on s0's shared filesystem. Reads/sealing
        # remain available; the next replica installation must fail admission.
        full = root / "full.pbtxt"; full.write_text(f'min_free_bytes: {2**63} scan_entries_per_second: 7 scan_budget_ms: 1')
        cli("volume-policy", "s0", f"v{new_v}", full)
        wait(lambda: cli("list")["servers"][0].get("storage_capacity", {}).get("write_allowed") is False, "destination budget did not close")
        policy(False)
        failed = wait(lambda: (j := job()) and j["error"] and j, "full target did not report failure")
        assert failed["phase"] == "COPYING" and int(failed["attempts"]) >= 1 and failed["retry_after_unix_ms"]
        # Two crashes, first the coordinator, then the target FServer (which
        # also owns the old source Volume). Neither may publish incomplete data.
        for _ in range(2):
            master.stop(kill=True); nodes[0].stop(kill=True)
            nodes[0].start(); master.start(); wait(ready, "Volume services not restored")
            assert cli("pg", "logs", 0)["pgs"][0]["recovering"]
            wait(lambda: (j := job()) and j["phase"] == "COPYING" and j["error"], "failed transfer progress lost")
        cli("volume-policy", "s0", f"v{new_v}", scan)
        wait(lambda: (j := job()) and j["phase"] == "RECOVERED", "recovery did not resume after capacity reopened")
        final = cli("pg", "logs", 0)["pgs"][0]
        replaced = next(n for n in final["replicas"] if n["server_id"] == "s0")
        assert replaced["volume_id"] == f"v{new_v}" and not final["recovering"]
        for n in final["replicas"]:
            path = paths[int(n["server_id"][1:])][int(n["volume_id"][1:])]
            for key in keys:
                assert (path / key[:2] / (key + '.frozen')).read_bytes() == b'x' * length
        wait(lambda: len(list(paths[0][old_v].glob('*/.trash/*'))) == count, "old Volume not retired to trash")
        for file in paths[0][old_v].glob('*/.trash/*'):
            assert file.read_bytes() == b'x' * length
        assert run("chunk_cli", ports[0][new_v], "read", sibling, 0, 10) == b"unaffected"
        assert all(s["online"] for s in cli("list")["servers"]), "disk drain incorrectly marked node offline"
        print("PASS Volume routing, shared capacity/rate, paused scheduling, full target, two restarts, safe retirement")
    finally:
        master.stop()
        for node in reversed(nodes):
            node.stop()


if __name__ == "__main__":
    if path := os.getenv("FSTORE_VOLUME_ARTIFACTS"):
        root = Path(path); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-volumes-") as path:
            verify(Path(path))
