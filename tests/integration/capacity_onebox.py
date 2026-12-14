"""Admission/restart behavior through real bRPC, without filling the host disk."""
import base64
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from fmaster import BUILD, Process, endpoint


def call(binary, address, *args, error=None, data=None):
    result = subprocess.run([BUILD / binary, address, *map(str, args)], input=data,
                            capture_output=True, timeout=20)
    if error is not None:
        assert result.returncode and error in result.stderr, (args, result.stdout, result.stderr)
    else:
        assert result.returncode == 0, (args, result.stdout, result.stderr)
    return result.stdout


def eventually(operation, description):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        result = operation()
        if result:
            return result
        time.sleep(.05)
    raise AssertionError(description)


def verify(root):
    addresses = [endpoint() for _ in range(7)]
    processes = []
    try:
        disks = []
        for i in range(5):
            disk = root / f"disk-{i}"; disk.mkdir(); disks.append(disk)
            process = Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}"],
                              addresses[i], root / f"voter-{i}.log")
            process.start(); processes.append(process)
        masters = []
        for i, budget in enumerate((300, 1)):
            data = root / f"master-{i}"; data.mkdir()
            config = root / f"master-{i}.pbtxt"
            config.write_text("\n".join([
                f'node_id: "capacity-{i}"', "bucket_count: 16", "automatic_election: false",
                "replicate_configuration: false", f"fsm_byte_limit: {budget}",
                "proposal_byte_limit: 65536", "checkpoint_interval_ms: 0",
                *(f'meta_endpoints: "{a}"' for a in addresses[:5]),
                'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 16 } }',
            ]))
            process = Process([BUILD / "fmaster", "--role=legacy", f"--data-dir={data}",
                               f"--listen={addresses[5+i]}", f"--fha-config={config}",
                               "--heartbeat-interval-ms=100", "--probe-timeout-ms=2000"],
                              addresses[5+i], root / f"master-{i}.log")
            process.start(); masters.append(process); processes.append(process)
        def fha(peer, command, *args, **kwargs):
            data = call("fha_cli", addresses[5+peer], command, *args, **kwargs)
            return json.loads(data) if data else None
        fha(0, "bootstrap", 1); fha(0, "campaign", 1)
        written = fha(0, "set", 1, "existing", "x" * 100)
        fha(0, "set", 1, "rejected", "y" * 100, error=b"RESOURCE_EXHAUSTED")
        status = fha(0, "status", 1)["shard"]
        assert int(status["last_applied"]) == int(written["lsn"]) and int(status["kv_keys"]) == 1, status
        assert int(status["capacity_rejections"]) == 1 and int(status["pending_proposals"]) == 0, status
        fha(0, "set", 1, "oversized", "z" * 70000, error=b"RESOURCE_EXHAUSTED")
        status = fha(0, "status", 1)["shard"]
        assert int(status["rpc_capacity_rejections"]) == 1 and int(status["rpc_write_bytes"]) == 0, status
        assert int(status["last_applied"]) == int(written["lsn"]) and int(status["capacity_rejections"]) == 1, status
        fha(0, "snapshot", 1)
        published = fha(0, "status", 1)["shard"]
        assert int(published["shared_checkpoint_lsn"]) == int(written["lsn"]) and int(published["shared_checkpoint_bytes"]) > 100, published
        fha(0, "gc", 1, 16)
        masters[0].stop(kill=True)
        recovered = fha(1, "campaign", 1)
        assert recovered["shard"]["leader"] and int(recovered["shard"]["kv_keys"]) == 1, recovered
        progress = fha(1, "recovery-status", 1)
        assert progress["phase"] == "RECOVERY_COMPLETE" and progress["checkpoint_bytes"] == progress["checkpoint_processed_bytes"], progress
        fha(1, "gc", 1, 16)
        value = fha(1, "get", 1, "existing")
        assert base64.b64decode(value["value"]) == b"x" * 100
        fha(1, "set", 1, "new", "value", error=b"RESOURCE_EXHAUSTED")
        # Restore a normal peer and fill its admission budget via configuration,
        # not by actually exhausting the host filesystem.
        key = "a" * 32
        call("chunk_cli", addresses[0], "create", key, 4096)
        call("chunk_cli", addresses[0], "append", key, 0, 0, "-", data=b"preserved")
        processes[0].stop()
        fs = os.statvfs(disks[0])
        impossible_floor = (fs.f_blocks * fs.f_frsize >> 20) + 1
        processes[0].command.append(f"--disk-min-free-mib={impossible_floor}")
        processes[0].start()
        call("chunk_cli", addresses[0], "append", key, 9, 0, "-", data=b"bad", error=b"chunk error (17)")
        assert call("chunk_cli", addresses[0], "read", key, 0, 9) == b"preserved"
        # Check actual-filesystem admission is visible to FMaster while health
        # and reader availability remain distinct.
        address = addresses[6]
        call("fmaster_cli", address, "server-set", "s0", addresses[0])
        call("fmaster_cli", address, "disk-set", "s0", "d", disks[0])
        def report():
            states = json.loads(call("fmaster_cli", address, "storage", "s0"))["servers"]
            return states[0] if states and states[0].get("storage_capacity") else None
        state = eventually(report, "FMaster did not receive capacity heartbeat")
        assert state["online"] and state["storage_capacity"]["healthy"] and not state["storage_capacity"]["write_allowed"], state
        call("chunk_cli", addresses[0], "freeze", key)
        deleted = int(call("chunk_cli", addresses[0], "delete", key))
        trash = disks[0] / "aa" / ".trash" / f"{key}.{deleted}.frozen"
        assert trash.read_bytes() == b"preserved", trash
        # Removing the startup guard restores write admission without changing
        # chunk data or accelerating the 24-hour trash policy.
        processes[0].stop(); processes[0].command.pop(); processes[0].start()
        call("chunk_cli", addresses[0], "create", "b" * 32, 4096)
        assert trash.exists()
        print("PASS capacity onebox: typed rejection, durable recovery above limit, disk gate, heartbeat, reads and trash")
    finally:
        for process in reversed(processes):
            process.stop()


if __name__ == "__main__":
    if path := os.getenv("FSTORE_CAPACITY_ARTIFACTS"):
        root = Path(path); root.mkdir(parents=True, exist_ok=False); verify(root)
    else:
        with tempfile.TemporaryDirectory(prefix="fstore-capacity-onebox-") as directory:
            verify(Path(directory))
