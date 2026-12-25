# Dual-Mode FHA KvFsm: Pure In-Memory vs Multi-Tier Memory + Chunk SST LSM

FHA's `KvFsm` supports **two storage modes**, selectable at startup without changing wire protocols, `FKV1` checkpoint compatibility, or KV/Watch semantics:

| Mode | Flag | Architecture | Best For |
|---|---|---|---|
| **Pure Memory (Default)** | `--fsm-mode=memory` | 64-bucket `std::map` fully resident in RAM | Low-latency small/medium metadata sets (e.g. `FMaster` topology, <10M keys) |
| **Multi-Tier LSM (`FSST1`)** | `--fsm-mode=tiered` | Bounded RAM `Active MemTable` + `LRU Block Cache` + immutable `FSST1` SST Chunks (`L0` + `L1`) with Bloom Filters & Sparse Index | High-cardinality metadata (100M–1B+ keys in `FOS` / `VecDB` / HPC) where RAM must stay strictly bounded |

---

## 1. Startup Selection

### `fmeta` CLI Options

```bash
# Pure in-memory mode (default, 100% backward-compatible)
./fmeta --data-dir=/data/fmeta --node-id=m1 --cluster-id=c1 \
  --listen=127.0.0.1:8091 --fsm-mode=memory

# Multi-tier Memory + Chunk SST LSM mode
./fmeta --data-dir=/data/fmeta --node-id=m1 --cluster-id=c1 \
  --listen=127.0.0.1:8091 \
  --fsm-mode=tiered \
  --fsm-memtable-mib=64 \
  --fsm-block-cache-mib=256
```

- `--fsm-mode=memory|tiered` (default: `memory`)
- `--fsm-memtable-mib=N` (default: `64`, range `1..4096`): Active MemTable flush threshold per shard.
- `--fsm-block-cache-mib=N` (default: `256`, range `0..32768`): Shared LRU Block Cache budget for hot 16 KiB SST Data Blocks.

### `fha_control.proto` (`Config`)

```protobuf
optional string fsm_mode = 21;              // "memory" (default) or "tiered"
optional uint64 fsm_memtable_bytes = 22;    // Default 64 MiB
optional uint64 fsm_block_cache_bytes = 23; // Default 256 MiB
optional string fsm_sst_directory = 24;     // Per-node directory for FSST1 chunks
```

### Observability

- `GET /v1/status` exposes `fsm_mode`, `fsm_memtable_mib`, and `fsm_block_cache_mib`.
- `GET /metrics` exposes `fstore_fmeta_fsm_tiered` (`0` = memory, `1` = tiered).

---

## 2. Multi-Tier Architecture (`FsmMode::Tiered`)

```mermaid
flowchart TD
    W["FHA WAL Apply (lsn)"] --> MT["Tier 0: Active MemTable (64-bucket RAM, bounded by memtable_flush_bytes)"]
    MT -- "Flush when >= memtable_flush_bytes" --> L0["Tier 1: Immutable L0 FSST1 Chunks (newest -> oldest)"]
    L0 -- "Compaction when L0 >= 4" --> L1["Tier 2: Non-Overlapping Sorted L1 FSST1 Chunks (tombstones purged)"]
    R["Get / Scan (Forward & Reverse)"] --> MT
    R --> BC["LRU Block Cache (16 KiB blocks)"]
    BC --> L0
    BC --> L1
```

### `FSST1` Immutable SST Chunk Format

Each flushed SST Chunk (`src/fha/fha_sst.{hpp,cpp}`) is written atomically and is immutable:
1. **Data Blocks (~16 KiB each)**: Sorted records `[flags(put/tombstone), key_len, val_len, key, val]` protected by per-block IEEE CRC32.
2. **Bloom Filter (10 bits/key, 7 probes)**: Held in RAM per open SST to skip non-matching L0/L1 chunks in `O(1)`.
3. **Sparse Block Index**: `[first_key -> {offset, size}]` loaded into RAM for binary search to the exact 16 KiB block.
4. **52-Byte Footer**: Offsets/sizes for Bloom & Index, `entry_count`, `file_id`, `FSST1` magic, and footer CRC32.

### Zero-Downtime Background Checkpoints & Cross-Mode Compatibility

- `freeze_snapshot()` captures `Active MemTable` + `Tombstones` + a ref-counted `SstSnapshot` (`std::shared_ptr<const SstTable>` list). Background checkpoint serialization streams the exact `FKV1` byte stream while foreground writes and compactions proceed safely; retired SST chunks are unlinked only after the last `shared_ptr` releases.
- `restore_from()` in `Tiered` mode streams incoming sorted `FKV1` rows directly into staged `L1` SST chunks whenever buffered bytes reach `memtable_flush_bytes`, keeping RAM strictly bounded even when restoring multi-GB snapshots.
- **Cross-mode migration**: A `FKV1` checkpoint produced by `memory` mode restores directly into `tiered` mode and vice versa—switching a node between `memory` and `tiered` requires only restarting with the desired `--fsm-mode` flag.
