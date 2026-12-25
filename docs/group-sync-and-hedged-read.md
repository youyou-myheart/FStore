# 磁盘级 Group Sync 合并、读副本负载均衡与 Hedged Read

## 1. 分片式磁盘 Group Sync Coalescer（`src/fserver/sync_coalescer.hpp`）
- **默认直通（`--group-sync-us=0`）**：零额外开销直接调用 `::fdatasync(fd)`。
- **安全分片合并（`--group-sync-us=N`，默认 `allow_syncfs=false`）**：按 FD 哈希到 16 个独立 `Shard` 队列，不同 FD 跨 NVMe 多队列并发 `fdatasync`，同一 FD 上的并发写自动合并为单次 `fdatasync`；**绝不误触 `::syncfs()`**，避免同盘 `--append-sync=none` 脏页或共盘 metaspace 引发尾延迟爆炸。
- **专用盘显式 `syncfs`（`--group-sync-allow-syncfs`）**：仅在独立全同步盘显式开启时，对 `>= 3` 个不同 FD 的合批升级为 Linux `::syncfs(root_fd_)`。
- 指标：`fstore_fserver_group_sync_window_us`、`fstore_fserver_group_sync_batches_total`、`fstore_fserver_group_sync_coalesced_requests_total`、`fstore_fserver_group_sync_syncfs_calls_total`。

## 2. SDK 读副本轮询负载均衡与 Hedged Read（`src/sdk/chunk_client.{hpp,cpp}`）
- **读副本均衡（`ReadReplicaPolicy`）**：
  - 默认 `ReadReplicaPolicy::RoundRobin`：读请求均匀轮询打向所有副本，在 AI 只读 Frozen 数据集场景下将 3 副本集群的聚合读带宽放大至接近 **3×**。
  - 保留 `ReadReplicaPolicy::PrimaryFirst` 供确定性单主读测试或亲和场景使用。
- **长尾对冲读（`ClientOptions::hedge_after_ms`）**：
  - 默认 `0` 关闭；开启后，若首读副本在 `hedge_after_ms` 内未返回，自动通过 `bthread::TimerThread` 向 `(primary + 1) % N` 副本发起对冲读，先返回且为已冻结（Immutable）Chunk 的结果胜出并取消慢请求。
  - 统计接口：`ReplicatedChunkClient::hedge_stats()`（`triggered` / `won`）。
