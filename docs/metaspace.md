# 系统 metaspace

正常分离部署会自动建立 `metaspace`，供 FMaster 的拓扑 FHA 和所有 FMeta Shard 的 FHA 使用。Paxos、Manifest、Log、Checkpoint 全部走该空间，用户 Pool 不能绑定它，Blob/Chunk 分配接口不能使用它。

| 项目 | 第一版约定 |
|---|---|
| Space | 名称 `metaspace`，ID `255`，`system=true` |
| 副本 | 固定 5 个不同 FServer；日志写入仍按 3/5 持久化确认 |
| PG | 全局 `[9,999,800, 10,000,000)`，共 200 个专用 PG |
| 放置 | 每个 PG 使用同一组五个配置投票节点 |
| FHA ID 路由 | `9,999,800 + hash_index56(index) % 200` |
| 文件 | FServer 第一数据目录下 `.meta_space/pg-<PG_ID>/<chunk-id>.meta` |
| 容量 | FHA Chunk 上限 8 MiB，具体容量仍受 FHA 配置约束 |

新部署的拓扑组、Pool 组以及向 FMaster 注册的应用组都使用 [统一 128 位 ID](spaces.md#chunk-id)。每组占用一个全局 Shard ID。同一组所有文件使用 Space 255。五个投票位置共享同一逻辑 Chunk ID。

- PaxosRoot 使用 seq 0。初始 index 等于 Shard ID，自动换员时按配置代次和目标 PG 选新 index，跳过初始 Root 所在的编号周期。手工换员也需要使用 `metaspace::transfer_root` 生成目标 ID。
- Manifest 的 seq 从上一份已选定的 Manifest 加一，首次取 1。切换 PaxosRoot 后仍沿用前一份 Manifest 的序号。选主候选者使用 index 的最高位 1 和 55 位随机数。Manifest 头部先写 16 字节独立随机值，再写父 Manifest ID。若两个候选恰好使用同一 ID，条件追加可以区分它们的头部。
- 当选后，Log 和 Checkpoint 各分段共用这代 seq，依次分配 index 的低 55 位，起点取自这代 Manifest，最高位固定为 0。失败和跳过的编号不重用。下一任从新的 seq 开始。Blob 和 FHA 分别使用各自的计数器，Space 字段隔离两类文件。
- 拓扑组的初始 Root 为 `0000000000000000ff00000000000000`。Shard 1 的初始 Root 为 `0000100000000000ff00000000000001`。

用户 Space 从 ID 0 开始，最多 255 个。系统 PG 不参与用户 Space 的 PG 绑定；用户不能通过普通 Space 命令变更系统副本数或 PG 范围。

## 初始化和恢复

先启动五个 FServer，在拓扑中登记相同的 endpoint。FMaster 自身 FHA 的 `meta_endpoints` 与 FMeta MetadataLayout 的 `voter_endpoints` 必须为同一组五个节点。手工首次部署先初始化 FMaster root；后续由配置 leader 在首个拓扑 KV/FHA 记录中建立 metaspace，再通过 FConfigSync 推送。这一步不依赖尚未生成的 Space 路由，避免启动循环依赖。

FMaster 保留 Space 255、名称 metaspace 和最后 200 个 PG。用户配置冲突时拒绝初始化。

FServer 在独占目录锁下只恢复 PG 目录中的元数据。目录层级不匹配、无效 ID、放错 PG、符号链接或完整记录 CRC 错误都会使加载失败。只有物理上不完整的尾记录允许截断。独立文件存储仍可单独选择平铺目录。

内部 `MetaChunkService` 请求使用 `space="metaspace"` 和显式 `pg_id`，FServer 校验 PG 与 Chunk ID 一致。普通 Chunk RPC 拒绝系统 Space ID；FHA 仍强制同步持久化，不受 `--append-sync=none` 影响。

## 部署与查看

```sh
python3 tools/onebox.py up --build-dir build --root /tmp/fstore-onebox
./build/fmaster_cli MASTER space metaspace
./build/fmaster_cli MASTER pgs metaspace 9999800 200
./build/fmaster_cli MASTER pg-pool 9999800 200
```

onebox 默认启动 1 个 FMaster、2 个 FMeta、5 个 FServer 并初始化 FHA；不足五个 FServer 会拒绝正常部署。`--legacy` 仅保留旧的存储测试集群入口，不属于正常部署模式。

metaspace 保持每 PG 五副本，支持由 RecoveryMonitor 调度节点替换；系统 PG 范围和普通回收站删除仍不开放。活动 PaxosRoot 先走 ChangeMember，旧 Root 归档已确认转移后随 PG 搬迁；Manifest、Log、Checkpoint 独立路由、封存和复制。丢失投票历史不能通过 bootstrap 补成空 acceptor。完整流程见 [FHA PG 恢复](fha-pg-recovery.md)。
