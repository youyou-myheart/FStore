# Elastic Virtual-Bucket Pool Split & Merge

## Overview

FStore supports elastic metadata scaling for **Pools** using a fixed-size **Virtual Bucket** routing table (`bucket_count = max_shards`):

- When creating a Pool, specify `--min-shards=<min>` and `--max-shards=<max>` (with `1 <= min <= max`, `max % min == 0`, and `max <= 256`).
- The Pool starts with `min_shards` active FHA metadata shards evenly partitioning `[0, max_shards)`.
- As data grows, any shard owning `>= 2` virtual buckets splits in half (`[begin, end)` -> `[begin, mid)` + `[mid, end)`) with live KV migration, stopping once each shard owns a single virtual bucket (`end - begin == 1`, reaching `max_shards`).
- As data shrinks, two adjacent buddy shards (`[begin, mid)` + `[mid, end)` -> `[begin, end)`) merge back into the left shard with live KV migration and online retirement of the right shard, stopping at `min_shards`.

Legacy static Pools (`--shards=N` without `--min-shards`/`--max-shards`) remain 100% unchanged and backward compatible.

---

## Routing Architecture

1. **Zero-Breakage Bucket Lookup Table (`Pool.shard_ids`)**
   - For an elastic Pool, `Pool.shard_ids` has fixed length `max_shards`, where `shard_ids[b]` is the owning `shard_id` for virtual bucket `b`.
   - `name_shard(pool, key) = pool.shard_ids(hash_name(key) % pool.shard_ids_size())` works across all C++/Go/C clients without changing the hash function.
   - `Pool.bucket_shards` stores the contiguous, sorted `[bucket_begin, bucket_end) -> shard_id` intervals, and `Pool.routing_epoch` increments monotonically on every split/merge cutover.
2. **Stale-Topology Protection (`expected_shard_id`)**
   - `DistributedClient` attaches `expected_shard_id` on KV RPCs (`KVPutRequest`, `KVDeleteRequest`, `KVWriteRequest`, `ConditionalWriteKVRequest`, `KVGetRequest`).
   - If an `FMeta` node hosts both parent and child shards and has not yet received the latest `FConfigSync` update, `ShardService::route_named()` detects the mismatch and returns `WRONG_SHARD`, prompting the client to back off and refresh rather than silently applying writes to the wrong shard.
3. **Monotonic Shard IDs (`SpaceCatalog.next_shard_id`)**
   - Retired/merged shard IDs are never reused, preventing `PaxosRoot` bootstrap conflicts with prior consensus history.

---

## Automatic Policy & Hysteresis

- Optional thresholds on `CreatePool`:
  - `--split-bytes=<bytes>`: triggers Auto-Split when a splittable shard's leader `kv_logical_bytes >= split_threshold_bytes`.
  - `--merge-bytes=<bytes>`: triggers Auto-Merge when two adjacent shards' combined leader `kv_logical_bytes <= merge_threshold_bytes`.
- **Hysteresis guard**: `merge_threshold_bytes <= 0.4 * split_threshold_bytes` (`merge * 5 <= split * 2`) is enforced at creation time to prevent split/merge oscillation.
- `kv_logical_bytes` excludes internal dedup receipts and watch history (`(kv_key_bytes + kv_value_bytes) - (dedup_bytes + kv_watch_bytes)`).
- Auto-Split / Auto-Merge decisions run via `pool_elastic::next_action()` and execute asynchronously off the `FConfigSync` thread so topology convergence continues uninterrupted.

---

## Manual Operations (CLI & Admin HTTP API)

Create a **manual-only** elastic Pool by omitting `--split-bytes` / `--merge-bytes` (both default to `0`, disabling auto-triggers while allowing full manual Split & Merge):

### 1. CLI (`fmaster_cli`)

```bash
# Create an elastic Pool (1..4 shards; omit --split-bytes/--merge-bytes for manual-only mode)
fmaster_cli <fmaster_ep> pool-create mypool app \
  --min-shards=1 --max-shards=4 \
  --split-bytes=20971520 --merge-bytes=8388608

# Inspect current bucket_shards layout
fmaster_cli <fmaster_ep> pool mypool

# Manually split a shard in half
fmaster_cli <fmaster_ep> pool-split mypool <shard_id> [--expected-revision=<rev>]

# Manually merge two adjacent shards (right is migrated into left and retired online)
fmaster_cli <fmaster_ep> pool-merge mypool <left_shard_id> <right_shard_id> [--expected-revision=<rev>]
```

### 2. FMaster Admin HTTP Ops API (with Audit Logging)

```bash
# Inspect all Pools, bucket_shards, and leader kv_logical_bytes / kv_keys
curl -s http://<fmaster_admin_ep>/v1/ops/pools

# Manually split a shard
curl -s -X POST http://<fmaster_admin_ep>/v1/ops/pool/split \
  -H 'Content-Type: application/json' \
  -d '{"pool":"mypool","shard_id":1}'

# Manually merge two adjacent shards
curl -s -X POST http://<fmaster_admin_ep>/v1/ops/pool/merge \
  -H 'Content-Type: application/json' \
  -d '{"pool":"mypool","left_shard_id":1,"right_shard_id":2}'
```

---

## Verification

- **Unit Tests** (`tests/fmaster/pool_elastic_test.cpp`, CTest target `pool_elastic`):
  - Elastic creation validation, hysteresis rejection, `1 -> 2 -> 4` split, single-bucket stop, `abort_pool_split`, non-adjacent merge rejection, `4 -> 2 -> 1` merge, `min_shards` floor, and `pool_elastic::next_action` policy decisions.
- **End-to-End 9-Process Cluster Test** (`tests/integration/pool_elastic_onebox.py`, CTest target `pool_elastic_onebox`, 5 FServers + 2 FMasters + 2 FMetas running `--fsm-mode=tiered`):
  - **Part A**: Manual Split `1 -> 2 -> 4` with 80 live keys verified via `DistributedClient` + single-bucket split stop.
  - **Part B**: Manual Merge `4 -> 2 -> 1` with 80 live keys verified + `min_shards` floor guard.
  - **Part C**: Size-triggered Auto-Split (`1 -> 2`) and shrink-triggered Auto-Merge (`2 -> 1`) with live data verification.
