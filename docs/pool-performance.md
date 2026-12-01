# 普通 Pool 写入验证（2026-12-01）

普通 Pool 的用户 Chunk 使用 Pool 绑定的 Space，检查通过。默认同步写完成了 6 轮真实数据测试；关闭追加同步的测试暴露了选主期间的元数据访问失败，未将失败轮次计入吞吐结果。本次增加测试工具，没有调整服务端参数或修复选主逻辑。

## 测试条件与口径

- Release（`-O3 -DNDEBUG`），AMD EPYC 9V74，容器 CPU 配额 4 核、16 GiB 内存。
- onebox：5 个 FServer、2 个 FMeta、1 个 FMaster；所有进程共用主机和文件系统，bRPC 回环通信。
- 普通 Pool `ordinary` → 用户 Space `user-data`（ID 1），3 副本、4 个 Shard、37 个 PG。另外创建空 Space 0，避免只测默认零值。
- 每轮 8 个 Blob，每个先创建 1 个 Chunk、再续分配 1 个；16 个 64 MiB Chunk，共写满 1 GiB 逻辑数据、3 GiB 副本数据。每次追加 128 KiB，三个副本全部确认才算成功。
- FServer 保持默认限流 256 MiB/s、最大并发 64、sleep 工作模式；没有后台复制或回收负载。每种并发跑 3 轮，轮间交替执行并发 1/8。

追加吞吐只计算数据追加阶段。下表的“含分配和同步吞吐”还包括 CreateBlob、AllocateChunks、文件创建及最后的 SyncChunk，不包括初始路由发现、进程启动和读回校验。所有速率按**逻辑数据**计算，不把三副本字节数计为用户吞吐。

## 默认同步写结果

| 并发 | 完整通过轮数 | 追加吞吐中位数 | 各轮追加吞吐范围 | 含分配和同步吞吐中位数 | 追加 p99 中位数 |
|---|---:|---:|---:|---:|---:|
| 1 | 3 | 55.72 MiB/s | 48.28–73.50 MiB/s | 55.22 MiB/s | 9.03 ms |
| 8 | 3 | 164.87 MiB/s | 149.34–186.02 MiB/s | 161.98 MiB/s | 12.07 ms |

p99 是每轮请求延迟 p99 的中位数，不是合并全部请求后的分位数。每个成功轮次均完整读回 48 个副本，并检查实际文件、容量和路由。六轮共验证 96 个 Chunk、288 个副本、18 GiB 副本内容。

并发 8 的追加吞吐约为并发 1 的 2.96 倍。该负载每轮仅分配 16 个 Chunk，元数据阶段耗时中位数分别约 104/50 ms，追加阶段约 18.38/6.21 s；写入耗时主要在数据追加阶段。这里没有 CPU/磁盘剖析，不能据此断言具体热点，也不能把 onebox 数字外推为独立机器集群的上限。

## Space 与落盘检查

独立的小数据正确性测试覆盖 Space 0、非零 Space、两个 Pool 共用一个 Space、相同 Blob 名称、首次预分配和后续分配，共 36 个 Chunk、108 个副本，全部通过。共享 Space 的 Pool 分配出的 Chunk ID 没有重复。

每个 Chunk 都校验以下关系：

1. Blob 记录的 Pool/Space 与 Pool 配置一致；Chunk ID 的 8 位 Space ID 等于绑定 Space ID。
2. 64 位 index 的哈希结果等于返回 PG，FMaster 全局 PG 归属和副本配置与分配结果一致。
3. 三个目标 FServer 的内存 PG 清单均包含该 Chunk；实际 `.open` 文件只在指定三个副本上存在，文件长度和 `user.chunkstore.capacity` 与 Space 规格一致。
4. 逐副本完整读回与写入内容一致；写满后再追加返回 `CHUNK_FULL`。
5. 普通 Chunk 不在 `.meta_space` 中；FHA 文件位于保留的 metaspace PG `9999800..9999999` 下。

例如性能测试真实分配的 Chunk：

```text
Pool:      ordinary
Space:     user-data (ID 1)
Chunk ID:  000000000103 | 01 | 9d577c6ddca3d479
           seq_id        space index
PG:        70
Replicas:  fs1, fs5, fs4
Capacity:  67108864 bytes
```

用户 Chunk 在 `user-data`；记录 Blob/Chunk 映射的 FHA 文件在 `metaspace`（ID 255）。这两类数据的存放位置都符合设计。

## 关闭追加同步时发现的问题

`append-sync=none` 的第一轮因 SDK 报 `No serving Shard leader found` 失败，FMaster 日志出现 `journal append did not reach quorum; generation must be recovered`。当时未记录细分失败阶段。

随后增强测试启动检查，要求所有 Shard 的主备配置就绪、每个 Shard 只有一个 leader，并持续稳定 2 秒，再用新集群重跑：

- 并发 1 完成一轮及全部校验：追加 **109.33 MiB/s**，包含最后显式 SyncChunk 的吞吐 **104.60 MiB/s**，追加 p99 **3.10 ms**。这是单次样本，不是三轮稳定结果。
- 并发 8 在追加和 SyncChunk 阶段完成后，阶段 4 的元数据读校验报同样的 leader 不可用错误。该轮没有完成所有副本校验，因此不发布其吞吐值。
- 重跑开始时四个 Shard 的 slot 都是 0；失败后快照分别为 4/3/1/1，说明期间发生了重新选主。快照中的五个 FServer 仍在线，两个 FMeta 都 ready，各 Shard 主备的 manifest、LSN 和已应用 LSN 一致。

现有证据表明有选主切换窗口影响 SDK 可用性，尚不能确定触发选主的根因。SDK 当前只立即尝试各副本并刷新路由一次，可能在选举收敛前耗尽尝试。后续应记录 FHA 心跳、存储 RPC 耗时及失败原因，区分共享 I/O、CPU 调度与协议问题，再决定是否需要资源隔离和有截止时间的重试。本轮没有提高超时或添加重试来掩盖失败。

`none` 的追加成功仅表示页缓存确认；即使最后调用 SyncChunk，本测试也没有模拟整机掉电。

## 复现与证据

```sh
cmake --build build --target pool_bench -j
# 默认同步写的三轮测试，同时先做 Space/副本正确性校验：
python3 -B benchmarks/pool_onebox.py --build-dir build \
  --output /tmp/pool-always --sync-modes always --rounds 3
# 分开测试关闭追加同步；失败将保留日志与状态快照，并返回非零：
python3 -B benchmarks/pool_onebox.py --build-dir build \
  --output /tmp/pool-none --sync-modes none --rounds 3
```

实现见 [pool_bench.cpp](../benchmarks/pool_bench.cpp)、[pool_onebox.py](../benchmarks/pool_onebox.py)。脚本停止自己启动的进程并清理临时 Chunk 数据，保留 JSON、路由和日志。本轮工作区证据保存在 `/workspace/artifacts/pool-performance-20261201/`，包含两次运行的原始结果、失败状态、源码快照及汇总；Git 基线为 `b151748849deb21c0114b8376100b0166ce788c5`，实际测试包含当前尚未提交的 Pool/metaspace 变更。
