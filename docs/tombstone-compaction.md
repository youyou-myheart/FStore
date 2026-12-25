# Tombstone 紧凑日志合并、RCU BloomFilter 与安全水位 GC

## 1. 背景与痛点
早期 `PGInventory` 为每个永久删除的 Chunk 在 `.chunk_deletions/<xx>/<id>` 下创建独立 0 字节文件，百万级删除会耗尽目录项 inode 并拖慢重启扫描。

## 2. `.chunk_deletions.log` 紧凑帧日志（`src/fserver/pg_inventory.cpp`）
- **日志格式**：8 字节文件头 `FTMB0001` + 定长 52 字节帧（4B Magic `FTB1` + 1B Op + 8B `ts_ms` + 32B `chunk_id` + 4B CRC32C）。
- **旧数据自动迁移**：启动时自动将遗留 `.chunk_deletions/` 目录中的 0 字节墓碑迁移入日志并同步清理旧文件。
- **崩溃尾部恢复**：重放时发现掉电残留的不完整尾帧自动 `ftruncate` + `fsync` 截断恢复。

## 3. RCU 无锁 BloomFilter 与无死锁并发压缩
- **热路径零锁过滤**：维护 64 KiB `TombstoneBloom`（524,288 bit，4 哈希探针），`PGInventory::guard()` / `deleted()` 通过 `std::atomic<std::shared_ptr<TombstoneBloom>>` 原子读取并做 $O(1)$ 否定过滤。
- **禁止原地 `clear()`**：`compact_tombstones(cutoff_unix_ms)` 在局部变量构建全新 `TombstoneBloom` 填完后原子切换指针，彻底消除压缩窗口期已删 Chunk 复活的并发击穿风险。
- **严格锁序**：`tombstone()` 与 `compact_tombstones()` 统一遵循 `tombstone_log_mutex -> dir_bucket.mutex -> g->gate` 全局锁序，杜绝 AB-BA 死锁。

## 4. 水位安全 GC 与 FMeta 分页清理
- **FServer 运维接口**：`POST /v1/ops/tombstones/gc` 触发日志压缩与按安全水位 `cutoff_unix_ms` 清理过期墓碑，暴露 `fstore_fserver_tombstones_total` 与 `fstore_fserver_tombstone_log_bytes` 指标。
- **FMeta 分页 GC**（`src/fmeta/fmeta_shard.cpp`）：`gc_completed_deletions_async` 对超过 256 Chunk 的大 Blob 循环分页删除全部 `chunk_prefix(seq)` 与关联 `extent_key`，确认空页后再删除 `locations_key / deletion_key / blob_key`，杜绝大 Blob 元数据泄漏。
