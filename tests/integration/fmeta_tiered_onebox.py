"""End-to-end test: real split cluster (5 FServers, 2 FMasters, 2 FMetas) running --fsm-mode=tiered,
verifying HTTP status/metrics, SST chunk persistence on disk, checkpoint + failover, and live restart
switching between --fsm-mode=tiered and --fsm-mode=memory."""
import base64
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import urllib.request

from fmaster import BUILD, Process, endpoint


def http_get(addr, path):
    with urllib.request.urlopen(f"http://{addr}{path}", timeout=5) as resp:
        assert resp.status == 200, (addr, path, resp.status)
        return resp.read().decode("utf-8")


def verify(root):
    # 5 servers + 2 masters + 2 metas + 2 meta admin endpoints
    addresses = [endpoint() for _ in range(11)]
    servers, masters, metas = [], [], []
    topology = root / "topology.pbtxt"
    text = ['cluster_id: "tiered-e2e"']
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}", "--append-sync=none"],
                               addresses[i], root / f"server-{i}.log"))
        text.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" '
                    f'disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')

    def make_meta(i, mode="tiered"):
        return Process([
            BUILD / "fmeta",
            f"--data-dir={root / f'meta-{i}'}",
            f"--listen={addresses[7 + i]}",
            f"--node-id=m{i}",
            "--cluster-id=tiered-e2e",
            "--config-timeout-ms=3000",
            f"--fsm-mode={mode}",
            "--fsm-memtable-mib=1",
            "--fsm-block-cache-mib=16",
            f"--admin-listen={addresses[9 + i]}",
        ], addresses[7 + i], root / f"meta-{i}-{mode}.log")

    for i in range(2):
        text.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[7 + i]}" }}')
        metas.append(make_meta(i, "tiered"))
        config = root / f"master-{i}.pbtxt"
        config.write_text("\n".join([
            f'node_id: "master-{i}"', "bucket_count: 1", "capacity: 1048576",
            "rpc_timeout_ms: 100", "heartbeat_interval_ms: 100", "election_timeout_ms: 1000",
            "automatic_election: true", "kv_fsm: true", "replicate_configuration: true",
            *(f'meta_endpoints: "{address}"' for address in addresses[:5]),
            'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
        ]))
        masters.append(Process([BUILD / "fmaster", f"--data-dir={root / f'master-{i}'}", f"--listen={addresses[5 + i]}",
                                f"--config={topology}", f"--fha-config={config}", "--heartbeat-interval-ms=100",
                                "--heartbeat-timeout-ms=2000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000"],
                               addresses[5 + i], root / f"master-{i}.log"))

    text += ['metadata { bucket_count: 16 capacity: 1048576',
             *(f'voter_endpoints: "{address}"' for address in addresses[:5]),
             'shards { id: 1 root_chunk_id: "0000100000000000ff00000000000001" buckets { begin: 0 end: 16 } fmeta_ids: "m0" fmeta_ids: "m1" }', '}']
    topology.write_text("\n".join(text))
    observed = {}

    def run(tool, address, *args):
        return subprocess.run([BUILD / tool, address, *map(str, args)], capture_output=True, timeout=20)

    def command(tool, address, *args, success=True):
        result = run(tool, address, *args)
        assert (result.returncode == 0) == success, (tool, address, args, result.stdout, result.stderr)
        return json.loads(result.stdout) if success else result.stderr

    def fha(address, *args, **kwargs):
        return command("fha_cli", address, *args, **kwargs)

    def eventually(predicate, description, timeout=15):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            val = predicate()
            if val:
                return val
            time.sleep(0.06)
        raise AssertionError(f"{description}: {observed}")

    def healthy():
        res = run("fmaster_cli", addresses[5], "list")
        if res.returncode:
            return False
        st = json.loads(res.stdout)
        observed["topology"] = st
        return (all(s["online"] and all(d["healthy"] for d in s["disks"]) for s in st["servers"])
                and len(st["fmetas"]) == 2 and all(m["ready"] for m in st["fmetas"]))

    try:
        for proc in servers + metas + masters:
            proc.start()

        fha(addresses[5], "bootstrap", 0)
        fha(addresses[5], "campaign", 0)
        eventually(healthy, "initial cluster healthy")

        # 1. Verify /v1/status and /metrics report tiered FSM mode accurately.
        for i in range(2):
            st = json.loads(http_get(addresses[9 + i], "/v1/status"))
            assert st["fsm_mode"] == "tiered", st
            assert st["fsm_memtable_mib"] == 1, st
            assert st["fsm_block_cache_mib"] == 16, st
            metrics = http_get(addresses[9 + i], "/metrics")
            assert "fstore_fmeta_fsm_tiered 1" in metrics, metrics

        # 2. Bootstrap shard 1 and elect m0 as leader.
        fha(addresses[7], "bootstrap", 1)
        fha(addresses[7], "campaign", 1)

        # 3. Write > 1.3 MiB of KV data (80 keys x 18 KiB) to exceed 1 MiB MemTable threshold and flush FSST1 chunks!
        payload = "T" * (18 * 1024)
        for idx in range(80):
            fha(addresses[7], "set", 1, f"tiered/k-{idx:04d}", f"{idx:04d}:{payload}")

        sst_dir_m0 = root / "meta-0" / "fha-sst" / "shard-1"
        sst_files = list(sst_dir_m0.glob("sst-*.fsst")) if sst_dir_m0.exists() else []
        assert len(sst_files) >= 1, f"expected flushed .fsst files in {sst_dir_m0}, got {sst_files}"

        def decode_val(resp):
            return base64.b64decode(resp["value"]).decode("utf-8")

        # Verify reads hit flushed SST chunks accurately on leader.
        for idx in (0, 25, 50, 79):
            got = fha(addresses[7], "get", 1, f"tiered/k-{idx:04d}")
            assert got["found"] and decode_val(got) == f"{idx:04d}:{payload}", (idx, got["found"], len(got.get("value", "")))

        # 4. Trigger shared FKV1 checkpoint on tiered leader + write post-checkpoint keys.
        fha(addresses[7], "snapshot", 1)
        fha(addresses[7], "set", 1, "tiered/post-ckpt", "survived-restart")

        def try_get(addr, key):
            res = run("fha_cli", addr, "get", 1, key)
            if res.returncode != 0:
                return False
            data = json.loads(res.stdout)
            return data.get("found", False)

        # Wait for follower m1 (also tiered) to catch up.
        eventually(lambda: try_get(addresses[8], "tiered/post-ckpt"), "tiered follower caught up")
        assert decode_val(fha(addresses[8], "get", 1, "tiered/k-0000")) == f"0000:{payload}"

        # 5. Live rolling mode switch: stop m0 (tiered), elect m1 (tiered), restart m0 in --fsm-mode=memory!
        metas[0].stop()
        fha(addresses[8], "campaign", 1)
        fha(addresses[8], "set", 1, "tiered/after-failover", "written-on-m1")

        metas[0] = make_meta(0, "memory")
        metas[0].start()
        eventually(lambda: json.loads(http_get(addresses[9], "/v1/status")).get("ready"), "restarted m0 ready in memory mode")
        st0 = json.loads(http_get(addresses[9], "/v1/status"))
        assert st0["fsm_mode"] == "memory", st0
        assert "fstore_fmeta_fsm_tiered 0" in http_get(addresses[9], "/metrics")

        # Verify m0 (now in memory mode) catches up from m1's tiered checkpoint + WAL with 100% parity!
        eventually(lambda: try_get(addresses[7], "tiered/after-failover"), "memory m0 caught up from tiered leader")
        assert decode_val(fha(addresses[7], "get", 1, "tiered/k-0000")) == f"0000:{payload}"
        assert decode_val(fha(addresses[7], "get", 1, "tiered/post-ckpt")) == "survived-restart"
        assert decode_val(fha(addresses[7], "get", 1, "tiered/after-failover")) == "written-on-m1"

    finally:
        for proc in reversed(masters + metas + servers):
            proc.stop()


def main():
    root = Path(tempfile.mkdtemp(prefix="fstore-tiered-e2e-"))
    try:
        verify(root)
        print("[PASS] fmeta_tiered_onebox")
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
