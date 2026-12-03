# 系统 metaspace

正常分离部署会自动建立 `metaspace`，供 FMaster 的拓扑 FHA 和所有 FMeta Shard 的 FHA 使用。Paxos、Manifest、Log、Checkpoint 全部走该空间，用户 Pool 不能绑定它，Blob/Chunk 分配接口不能使用它。

| 项目 | 第一版约定 |
|---|---|
| Space | 名称 `metaspace`，ID `255`，`system=true` |
| 副本 | 固定 5 个不同 FServer；日志写入仍按 3/5 持久化确认 |
| PG | 全局 `[9,999,800, 10,000,000)`，共 200 个专用 PG |
| 放置 | 每个 PG 使用同一组五个配置投票节点 |
| FHA ID 路由 | 固定 FNV-1a 字节哈希，再经 `hash_chunk_index`，对 200 取余加区间起点 |
| 文件 | FServer 第一数据目录下 `.meta_space/pg-<PG_ID>/<opaque-id>.meta` |
| 容量 | FHA Chunk 上限 8 MiB，具体容量仍受 FHA 配置约束 |

FHA 保持原有字符串 Chunk ID，普通用户 Chunk 保持 120-bit ID 和 `hash(index) % 10,000,000` 路由。用户 Space 从 ID 0 开始，最多 255 个。系统 PG 不参与用户 Space 的 PG 绑定；用户不能通过普通 Space 命令变更系统副本数或 PG 范围。

## 初始化和恢复

先启动五个 FServer，在拓扑中登记相同的 endpoint。FMaster 自身 FHA 的 `meta_endpoints` 与 FMeta MetadataLayout 的 `voter_endpoints` 必须为同一组五个节点。手工首次部署先初始化 FMaster root；后续由配置 leader 在首个拓扑 KV/FHA 记录中建立 metaspace，再通过 FConfigSync 推送。这一步不依赖尚未生成的 Space 路由，避免启动循环依赖。

已存在的拓扑 FHA 如果缺少 metaspace，由 leader 提交一次配置升级；follower 等待已提交配置，不独立写入。若已有用户占用 Space ID 255、名称 metaspace 或保留的 PG 区间，升级报冲突，需要先迁移原有资源。不会静默重映射用户数据。

FServer 在独占目录锁下恢复原文件，然后将旧 `.meta_space/<id>.meta` 原子移动到计算出的 PG 目录，保持文件内容不变并同步目录。中途崩溃留下的新旧布局混合状态可继续迁移。重复文件、错误 PG、符号链接或完整记录 CRC 错误会拒绝加载；只有物理上不完整的尾记录允许截断。迁移后旧版 FServer 不支持该目录布局，升级时应先升级存储节点。

内部 `MetaChunkService` 请求使用 `space="metaspace"` 和显式 `pg_id`，FServer 校验 PG 与 Chunk ID 一致。旧 `space="meta"` 请求作为兼容别名映射到同一 PG。普通 Chunk RPC 拒绝系统 Space ID；FHA 仍强制同步持久化，不受 `--append-sync=none` 影响。

## 部署与查看

```sh
python3 tools/onebox.py up --build-dir build --root /tmp/fstore-onebox
./build/fmaster_cli MASTER space metaspace
./build/fmaster_cli MASTER pgs metaspace 9999800 200
./build/fmaster_cli MASTER pg-pool 9999800 200
```

onebox 默认启动 1 个 FMaster、2 个 FMeta、5 个 FServer 并初始化 FHA；不足五个 FServer 会拒绝正常部署。`--legacy` 仅保留旧的存储测试集群入口，不属于正常部署模式。

metaspace 保持每 PG 五副本，支持由 RecoveryMonitor 调度节点替换；系统 PG 范围和普通回收站删除仍不开放。活动 PaxosRoot 先走 ChangeMember，旧 Root 归档已确认转移后随 PG 搬迁；Manifest、Log、Checkpoint 独立路由、封存和复制。丢失投票历史不能通过 bootstrap 补成空 acceptor。完整流程见 [FHA PG 恢复](fha-pg-recovery.md)。
