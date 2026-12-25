"""End-to-end verification of Elastic Virtual-Bucket Pool Split & Merge on a real 9-process cluster
(5 FServers + 2 FMasters + 2 FMetas running --fsm-mode=tiered):
  Part A: Manual Split 1 -> 2 -> 4 shards with live KV migration, DistributedClient verification,
          and single-bucket split stop guard.
  Part B: Manual Merge 4 -> 2 -> 1 shards with live KV migration, DistributedClient verification,
          and min_shards floor guard.
  Part C: Automatic size-triggered Auto-Split (1 -> 2) and Auto-Merge (2 -> 1) driven by FMaster.
"""
import json
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import urllib.request

from fmaster import BUILD, Process, endpoint


def verify(root):
    addresses = [endpoint() for _ in range(10)]
    admin_ep = addresses[9]
    servers, masters, metas = [], [], []
    topology = root / "topology.pbtxt"
    text = ['cluster_id: "elastic-e2e"']
    for i in range(5):
        disk = root / f"disk-{i}"
        disk.mkdir()
        servers.append(Process([BUILD / "chunk_server", disk, addresses[i], f"--server-id=s{i}", "--append-sync=none"],
                               addresses[i], root / f"server-{i}.log"))
        text.append(f'servers {{ id: "s{i}" endpoint: "{addresses[i]}" datacenter: "a" '
                    f'disks {{ id: "d" path: {json.dumps(str(disk))} }} }}')
    for i in range(2):
        text.append(f'fmetas {{ id: "m{i}" endpoint: "{addresses[7 + i]}" }}')
        metas.append(Process([
            BUILD / "fmeta", f"--data-dir={root / f'meta-{i}'}", f"--listen={addresses[7 + i]}",
            f"--node-id=m{i}", "--cluster-id=elastic-e2e", "--config-timeout-ms=3000",
            "--fsm-mode=tiered", "--fsm-memtable-mib=1", "--fsm-block-cache-mib=16",
        ], addresses[7 + i], root / f"meta-{i}.log"))
        config = root / f"master-{i}.pbtxt"
        config.write_text("\n".join([
            f'node_id: "master-{i}"', "bucket_count: 1", "capacity: 1048576",
            "rpc_timeout_ms: 100", "heartbeat_interval_ms: 100", "election_timeout_ms: 1000",
            "automatic_election: true", "kv_fsm: true", "replicate_configuration: true",
            *(f'meta_endpoints: "{address}"' for address in addresses[:5]),
            'shards { id: 0 root_chunk_id: "0000000000000000ff00000000000000" buckets { begin: 0 end: 1 } }',
        ]))
        master_cmd = [BUILD / "fmaster", f"--data-dir={root / f'master-{i}'}", f"--listen={addresses[5 + i]}",
                      f"--config={topology}", f"--fha-config={config}", "--heartbeat-interval-ms=100",
                      "--heartbeat-timeout-ms=2000", "--probe-timeout-ms=200", "--recovery-interval-ms=60000"]
        if i == 0:
            master_cmd.append(f"--admin-listen={admin_ep}")
        masters.append(Process(master_cmd, addresses[5 + i], root / f"master-{i}.log"))
    text += ['metadata { routing_version: 2 bucket_count: 0 capacity: 1048576',
             *(f'voter_endpoints: "{address}"' for address in addresses[:5]), '}']
    topology.write_text("\n".join(text))
    observed = {}

    def run(tool, *args):
        return subprocess.run([BUILD / tool, *map(str, args)], capture_output=True, timeout=30)

    def command(tool, *args, success=True):
        res = run(tool, *args)
        assert (res.returncode == 0) == success, (tool, args, res.stdout, res.stderr)
        return json.loads(res.stdout) if success else res.stderr

    def master(*args, **kwargs):
        return command("fmaster_cli", addresses[5], *args, **kwargs)

    def fha(address, *args, **kwargs):
        return command("fha_cli", address, *args, **kwargs)

    def sdk(pool, op, start, count, val_bytes=512):
        res = run("pool_elastic_sdk_driver", addresses[5], pool, op, start, count, val_bytes)
        assert res.returncode == 0, (pool, op, start, count, res.stdout, res.stderr)
        return res.stdout.decode().strip()

    def eventually(pred, desc, timeout=25):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            v = pred()
            if v:
                return v
            time.sleep(0.15)
        raise AssertionError(f"timeout waiting for {desc}: {observed}")

    def cluster_ready():
        res = run("fmaster_cli", addresses[5], "list")
        if res.returncode != 0:
            return False
        st = json.loads(res.stdout)
        observed["list"] = st
        return (all(s["online"] and all(d["healthy"] for d in s["disks"]) for s in st["servers"])
                and len(st["fmetas"]) == 2 and all(m["online"] for m in st["fmetas"]))

    def pool_info(name):
        p = master("pool", name)["pools"][0]
        observed[f"pool:{name}"] = p
        return p

    def shard_has_leader(shard_id):
        for ep in (addresses[7], addresses[8]):
            res = run("fha_cli", ep, "status", shard_id)
            if res.returncode == 0 and json.loads(res.stdout)["shard"].get("leader"):
                return True
        return False

    try:
        for p in servers + metas + masters:
            p.start()
        fha(addresses[5], "bootstrap", 0)
        fha(addresses[5], "campaign", 0)
        eventually(cluster_ready, "cluster ready")

        # Create backing Space.
        master("space-create", "app", 3, 1048576, "--placement=single-dc", "--initial-pgs=16")

        # =====================================================================
        # Part A: Manual Split 1 -> 2 -> 4 shards + live KV migration
        # =====================================================================
        ep = master("pool-create", "epool", "app", "--min-shards=1", "--max-shards=4")["pool"]
        assert ep["min_shards"] == 1 and ep["max_shards"] == 4
        assert len(ep["bucket_shards"]) == 1 and len(ep["shard_ids"]) == 4
        s1 = int(ep["bucket_shards"][0]["shard_id"])
        eventually(lambda: shard_has_leader(s1), f"initial shard {s1} elected")

        # Write 80 KV keys (40 KiB) via DistributedClient -> all land on s1 [0,4).
        sdk("epool", "put", 0, 80, 512)
        sdk("epool", "verify", 0, 80, 512)

        # Split 1 -> 2: s1 [0,4) -> s1 [0,2) + s2 [2,4)
        sp1 = master("pool-split", "epool", s1)
        s2 = int(sp1["child_shard_id"])
        assert int(sp1["split_bucket"]) == 2 and int(sp1["migrated_keys"]) > 0, sp1
        assert len(sp1["pool"]["bucket_shards"]) == 2
        sdk("epool", "verify", 0, 80, 512)

        # Split 2 -> 4: s1 [0,2) -> [0,1)+[1,2), s2 [2,4) -> [2,3)+[3,4)
        sp2 = master("pool-split", "epool", s1)
        s3 = int(sp2["child_shard_id"])
        sp3 = master("pool-split", "epool", s2)
        s4 = int(sp3["child_shard_id"])
        assert len(sp3["pool"]["bucket_shards"]) == 4
        sdk("epool", "verify", 0, 80, 512)

        # Single-bucket shard cannot split further!
        master("pool-split", "epool", s1, success=False)
        print(f"[PASS] Part A: Manual Split 1->2->4 (shards={s1},{s3},{s2},{s4}) + 80 keys verified")

        # =====================================================================
        # Part B: Manual Merge 4 -> 2 -> 1 shards + live KV migration
        #   Also exercise FMaster Admin HTTP Ops API (/v1/ops/pools, split, merge)!
        # =====================================================================
        def admin_http(method, path, body=None):
            data = json.dumps(body).encode() if body is not None else None
            req = urllib.request.Request(f"http://{admin_ep}{path}", data=data, method=method)
            if data is not None:
                req.add_header("Content-Type", "application/json")
            with urllib.request.urlopen(req, timeout=20) as resp:
                return json.loads(resp.read().decode())

        pools_view = admin_http("GET", "/v1/ops/pools")
        ep_view = next(p for p in pools_view["pools"] if p["name"] == "epool")
        assert len(ep_view["bucket_shards"]) == 4, ep_view

        # Merge s1+s3 via HTTP Ops API
        hm1 = admin_http("POST", "/v1/ops/pool/merge", {"pool": "epool", "left_shard_id": s1, "right_shard_id": s3})
        assert hm1["ok"] and hm1["merged_shard_id"] == s1 and hm1["retired_shard_id"] == s3, hm1
        sdk("epool", "verify", 0, 80, 512)

        # Merge s2+s4 via CLI
        master("pool-merge", "epool", s2, s4)
        sdk("epool", "verify", 0, 80, 512)
        mg = master("pool-merge", "epool", s1, s2)
        assert len(mg["pool"]["bucket_shards"]) == 1
        sdk("epool", "verify", 0, 80, 512)

        # Cannot merge below min_shards=1!
        master("pool-merge", "epool", s1, s2, success=False)

        # Split & merge roundtrip via HTTP Ops API
        hs = admin_http("POST", "/v1/ops/pool/split", {"pool": "epool", "shard_id": s1})
        assert hs["ok"] and hs["parent_shard_id"] == s1 and hs["migrated_keys"] > 0, hs
        sdk("epool", "verify", 0, 80, 512)
        hm2 = admin_http("POST", "/v1/ops/pool/merge", {"pool": "epool", "left_shard_id": s1, "right_shard_id": hs["child_shard_id"]})
        assert hm2["ok"] and hm2["merged_shard_id"] == s1, hm2
        sdk("epool", "verify", 0, 80, 512)
        print("[PASS] Part B: Manual Merge 4->2->1 + HTTP Ops API Split/Merge + 80 keys verified")

        # =====================================================================
        # Part C: Automatic Size-Triggered Auto-Split (1->2) & Auto-Merge (2->1)
        # =====================================================================
        ap = master("pool-create", "autopool", "app", "--min-shards=1", "--max-shards=2",
                    "--split-bytes=20000", "--merge-bytes=7500")["pool"]
        as1 = int(ap["bucket_shards"][0]["shard_id"])
        eventually(lambda: shard_has_leader(as1), f"autopool initial shard {as1} elected")

        # Write 30 keys x 1 KiB (~30 KiB > 20 KiB split_threshold_bytes) -> auto-split to 2 shards!
        sdk("autopool", "put", 0, 30, 1024)
        eventually(lambda: len(pool_info("autopool")["bucket_shards"]) == 2, "autopool auto-split 1->2")
        sdk("autopool", "verify", 0, 30, 1024)
        print("[PASS] Part C1: Auto-Split 1->2 triggered by size + 30 keys verified")

        # Delete 28 keys -> remaining ~2 KiB <= 7.5 KiB merge_threshold_bytes -> auto-merge back to 1 shard!
        sdk("autopool", "delete", 0, 28, 1024)
        eventually(lambda: len(pool_info("autopool")["bucket_shards"]) == 1, "autopool auto-merge 2->1")
        sdk("autopool", "verify", 28, 2, 1024)
        print("[PASS] Part C2: Auto-Merge 2->1 triggered by shrink + remaining 2 keys verified")

    finally:
        for p in reversed(masters + metas + servers):
            p.stop()


def main():
    root = Path(tempfile.mkdtemp(prefix="fstore-pool-elastic-e2e-"))
    try:
        verify(root)
        print("[PASS] pool_elastic_onebox")
    finally:
        shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()
