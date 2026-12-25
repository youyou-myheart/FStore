# 原生 Reed-Solomon 纠删码（EC Space / PG 与 `EcBlobTier`）

## 1. 设计目标
在冷数据与大规模只读 Checkpoint/数据集场景下，将存储冗余开销从 3 副本的 **3.0×** 降至 **1.5×**（`EC 4+2` / `EC 6+3`），同时容忍任意 $m$ 台 `FServer` 同时宕机或静默块损坏。

## 2. FMaster 原生 EC Space 与 PG 放置
- **协议定义**（`proto/fmaster.proto`）：`SpaceSpec` 新增 `optional EcSpec ec`（`data_shards = k`, `parity_shards = m`, `stripe_bytes`）。
- **放置与校验**（`src/common/topology/fmaster_placement.cpp`）：
  - 校验 $k \ge 1, m \ge 1, k + m \le 16$，自动补齐 `replicas = k + m`，并保证单分片条带大小不超过 `Space.chunk_size`。
  - FMaster 为每个 EC PG 分配 $k + m$ 台独立 `FServer`（遵循机房放置策略与 `pg_epoch` fencing）。
- **控制面修复与巡检保护**：FMaster PG Recovery 支持 EC 空间的 RS 重构恢复，Scrub 巡检识别 EC Space 避免按普通多副本逐字节比对误报。

## 3. GF($2^8$) Cauchy Reed-Solomon 编解码与 `EcBlobTier`
- **Codec**（`src/common/erasure.{hpp,cpp}`）：基于 GF($2^8$) 系统 Cauchy 矩阵，支持任意 $k + m \le 16$ 编码与任意 $\le m$ 处擦除重构，内置硬件/查表 CRC32C。
- **控制面托管 `EcBlobTier`**（`src/sdk/ec_blob_tier.{hpp,cpp}`）：
  - **连接池 + 异步并发**：按 `(endpoint, pg_epoch)` 复用 `ChunkClient` bRPC 连接，每 Stripe 的 $k + m$ 分片并发读写。
  - **流式写（`O(stripe_bytes)` 内存）**：`write_ec_blob_managed` / `write_ec_blob_stream` 逐条带流式编码落盘，任意分片失败自动回滚孤儿 Chunk；产出无物理地址硬编码的 `FEC2` Manifest（纳入 FMeta 目录，随 `DeleteBlob` 自动回收）。
  - **1× 子区间快路径读 & 故障重构**：正常读仅并发拉取目标数据分片内的精确子区间（消除整条带读放大）；发生节点宕机或 CRC 失败时自动拉取存活数据/校验分片并行 RS 重构。
  - **自愈修复**：`repair_ec_stripe(space, stripe, k, m)` 实时解析 FMaster 最新 PG 拓扑并重构写回替换节点。
