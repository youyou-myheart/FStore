# Pool、Space 与分布式 KV

FMeta 的每组业务 Shard 同时提供 Blob/Chunk 目录和用户 KV，复用 `Shard → KV → FHA → LOG/FSM`。用户 KV 与内部 Blob 元数据使用独立 key 前缀，同名不互相覆盖；例如用户写 `fmaster/layout` 只会写入用户命名空间。通用 FHA 控制接口禁止修改这些保留前缀。

每个 Shard 的 KvFsm 内部再按完整 key 哈希划分 64 个有序 map，由同一固定 owner 线程维护；这是本地数据结构分桶，不改变 Pool 到 Shard 的路由。跨桶 WriteBatch 仍原子提交，Scan 保持全局字节序，原有 Checkpoint 格式兼容。快照时切为新可写层和旧只读层，删除保留墓碑，后台序列化旧层，完成后由 owner 分批合并；详见 [两层快照](checkpoint-io.md#两层-kv-与精确-lsn)。实现与取舍见 [FSM 分桶说明](fha-performance.md#fsm-按-key-分桶)。

## 创建 Space、Pool 并启动 Shard

新集群在 FMaster 的拓扑配置中使用以下 MetadataLayout，不提前列出 Shard：

```protobuf
metadata {
  routing_version: 2
  capacity: 8388608
  voter_endpoints: "127.0.0.1:8100"
  voter_endpoints: "127.0.0.1:8101"
  voter_endpoints: "127.0.0.1:8102"
  voter_endpoints: "127.0.0.1:8103"
  voter_endpoints: "127.0.0.1:8104"
}
```

FServer、盘、FMeta 和 FMaster 自身 FHA 的配置及启动参数见 [FMeta 启动说明](fmeta.md#启动配置)。FMaster 的拓扑 FHA 仍使用单独的 `bucket_count: 1` 配置。首次手工部署用 `fha_cli MASTER bootstrap 0` 初始化拓扑 root；onebox 自动完成。配置 leader 自动创建系统 `metaspace`，固定五副本，其投票节点必须与 FMeta 的 `voter_endpoints` 一致且已登记为 FServer。之后创建数据 Space 和 Pool：

```sh
./build/fmaster_cli MASTER space-create data 3 67108864 \
  --placement=single-dc --initial-pgs=200
./build/fmaster_cli MASTER pool-create logs data --shards=4
./build/fmaster_cli MASTER pool-create images data --shards=2
./build/fmaster_cli MASTER pools data
./build/fmaster_cli MASTER pool logs
./build/fmaster_cli MASTER space data
./build/fmaster_cli MASTER shards
./build/fmaster_cli MASTER metas
```

Space 只记录 Chunk 大小、副本数、放置策略和独占 PG；`--initial-pgs` 默认 200，不接受 `--shards`。创建 Space 不要求已有 FMeta，也不启动 Shard。

Pool 必须指定已有的用户 Space 和 `--shards=N`，允许多个 Pool 引用同一 Space。创建 Pool 将 Pool ID、专属 Shard ID、FMeta 承载关系放进同一次 KV/FHA 提交，不分配额外 PG。初始放置按 enabled、非 draining 的 FMeta 的 Shard 数量均衡；实例数取 `scheduling.replicas`，默认 2。节点可以尚未上线，待其上线后安装配置。

创建成功表示资源已持久化，启动是异步的：新 Shard 先标记 `provisioning:true`，禁止服务和选主；FMaster 后台每轮初始化一个 root，确认五个存储节点全部存在空 root 后提交 `provisioning:false`，FConfigSync 下发，FMeta 自动选主。缺少存储节点则保留状态并重试；FMaster 重启或切主会继续。已经使用的 root 不会被当作空 root 重建。该初始化流程不受自动均衡开关影响。通过 `shards` 查看 provisioning，通过 `metas` 的逐 Shard 观测检查 leader 和错误。

Space 按名称、规格和初始 PG 数幂等；Pool 按名称、绑定 Space 和 Shard 数幂等，参数变化返回冲突。新增 Pool 只新增相应 workers，保留已有 Shard。第一版 Pool 的 Space 引用和有序 Shard 清单不可变，不支持删除、重绑定或调整 Shard 数。

路由规则：`pool.shard_ids[hash_name(name_or_key) % shard_count]`。`hash_name` 是固定的 FNV-1a 字节哈希再经过 `hash_chunk_index`，版本随配置持久化。Blob 名称在 Pool 内唯一，大小写敏感，允许 1..1024 字节，不允许 NUL。用户 KV 的 key/value 支持二进制和空字节。新布局的 48-bit seq_id 使用高 40-bit 本 Shard 计数器、低 8-bit `(全局 shard_id - 1)`，因此仅凭 seq_id/Chunk ID 也能路由，完整 Chunk ID 的位宽没有变化。全局最多 256 个 Shard，ID 为 1..256、不复用。

已有全局桶布局保留原语义，不能通过修改 routing_version 混入新序号空间；本次没有提供在线数据迁移工具。新模式不支持旧的无名称 `AllocateBlobs`。已有 v2 Space→Shard 目录也保持旧 `space` 请求和 key 前缀；不会自动改成 Pool。新 Pool 请求必须带 `pool`，即使只有一个 Pool 也不会按 Space 自动猜测。新 `DistributedClient` 第二个参数明确为 Pool 名称。

## SDK 与 bRPC 接口

业务主接口为 `PutAsync/DeleteAsync/WriteAsync/GetAsync/ScanAsync` 和 Blob API 的 `_async` 版本；原有名字是同步等待适配器。固定 owner 驱动、生命周期和并发示例见 [异步数据路径](async-data-path.md)。

Blob / KV 写在 propose 前获取内存行锁，覆盖读改写、去重判断直到 quorum 与 FSM apply 完成。同一行后续请求注册 FIFO 等待者并挂起，不阻塞 owner 线程；释放时唤醒下一个操作。批量写统一排序取锁，Blob 分配和定稿按 Blob 串行更新。不同 key 可并发准备和排队，同一 FHA 日志仍按序提交；去重回执使用提交时确定的实际 LSN。详细范围见 [异步行锁](async-data-path.md#blob--kv-异步行锁)。

`src/sdk/fmeta_distributed_client.hpp` 提供 Pool 级 SDK，自动从 FMaster 查询配置并缓存路由、复用 bRPC channel。正常缓存命中的访问直接发给 FMeta。

```cpp
#include "sdk/fmeta_distributed_client.hpp"
chunkstore::meta::DistributedClient db("127.0.0.1:8090", "logs");
db.Put("user/42", "Alice", "put-42");
auto value = db.Get("user/42");        // optional<string>；缺失与空 value 不同
db.Delete("user/42", "delete-42");
auto blob = db.create_blob("images/a.jpg", 4, "upload-a");
auto saved = db.get_blob("images/a.jpg");
auto chunk_ids = db.list_blob_chunks(blob.blob().seq_id());
for (auto shard : db.Shards()) {
    auto page = db.Scan(shard, "user/", std::nullopt, 100);
    // page.next_after 是排他的二进制游标，存在时传给下一次 Scan。
}
```

| SDK | FMeta bRPC | 语义 |
|---|---|---|
| `Put` | `PutKV` | 覆盖或新增，返回已提交且 apply 的业务 LSN |
| `Delete` | `DeleteKV` | 删除；不存在也成功 |
| `Write(vector<KVMutation>)` | `WriteKV` | 同一 Shard 内有序 Put/Delete 原子批次，最后一次同 key 操作生效 |
| `Get` | `GetKV` | 默认在读 FSM 前后检查 leader、有效 Lease、term 不变；显式 `allow_stale` 允许 follower 本地结果 |
| `Scan(shard_id, prefix, after, limit)` | `ScanKV` | 指定 Shard 的字节序前缀分页，默认强读；单页最多 1024 条、约 4 MiB；单条超过字节预算时允许单独返回以保证游标前进 |
| `ShardFor / Shards / Refresh` | FMaster 查询 | 查询 key 归属、列出 Pool 的 Shard、刷新缓存 |

`meta::Shard` 的业务入口分别是 `put_kv/delete_kv/write_kv/get_kv/scan_kv`；下层的 `kv::DB` 接口不需要调用者直接接触 FHA。

SDK 与服务端都会拒绝跨 Shard 的原子批次，拒绝前不修改数据；不提供跨 Shard 事务或全局一致快照。分页之间可以发生写入，游标不持有快照。Blob 目录 SDK 还提供按名称或 seq_id 查询、继续分配 Chunk、列出 Chunk ID、定位 Chunk。创建 Blob 只提交目录分配，物理 Chunk 的创建和数据读写仍由 FServer 接口负责。

写入通过 `Shard → KV → FHA → LOG 3/5 持久化 → FSM apply` 返回。request_id 可选，最多 128 个安全 ASCII 字符；在该 Pool 的目标 Shard 内对完整批次去重，重复相同请求返回原 LSN，同 token 不同内容返回冲突。token 不提供跨 Shard 去重，默认保留 24 小时，过期后同一 ID 可作为新请求使用；到期清理通过 FHA 复制。单批最多 4090 次操作；实际编码（含命名空间、去重记录）受单条日志容量限制，过大请求在提交前拒绝。Checkpoint 已支持分段写入，配套日志、快照及去重记录回收；已增加 ConditionalWriteKV 条件批写，用户 KV 的通用 TTL API 仍未提供。参数、恢复内存限制与升级要求见 [FHA 性能与回收](fha-performance.md)。

SDK 在明确的 `NOT_LEADER/WRONG_SHARD` 提交前拒绝时尝试其他承载节点，并最多刷新一次路由；读请求还会尝试跳过不可达节点。写请求遇到网络错误或其他结果不确定错误直接返回，不自行重发；调用方可等待恢复、`Refresh()` 后携带相同 request_id 和参数重试。FMaster 地址由调用方提供，目前不自动发现 FMaster 主节点。

## 命令行与测试

```sh
./build/fkv_cli MASTER logs put user/42 Alice request-1
./build/fkv_cli MASTER logs get user/42
./build/fkv_cli MASTER logs delete user/42 request-2
./build/fkv_cli MASTER logs route user/42
./build/fkv_cli MASTER logs shards
./build/fkv_cli MASTER logs scan SHARD_ID user/
./build/fkv_cli MASTER logs blob-create images/a.jpg 4 upload-a
./build/fkv_cli MASTER logs blob-get images/a.jpg
```

CLI 的 `get` 输出原始 value，缺失退出码为 2；二进制 key/value 使用 C++ SDK。直接访问节点可用 `fmeta_cli FMETA blob-create data 4 --pool=logs --blob-name=images/a.jpg`、`fmeta_cli FMETA blob-get data --pool=logs --blob-name=images/a.jpg`。其中位置参数是 backing Space，`--pool` 明确元数据命名空间；填错 Space 会被拒绝。

```sh
ctest --test-dir build -R '^named_space_' --output-on-failure
# 保留现场，目录必须尚不存在：
FSTORE_NAMED_ARTIFACT_DIR=/tmp/fstore-named-run \
  python3 -B tests/integration/named_space_onebox.py build
```

`named_space_kv` 单测覆盖Space/Pool 分离、共享 Space 的 Blob/KV/去重隔离、旧 v2 目录读取、资源原子分配、丢回复重试、均衡放置、路由、二进制 KV、去重、跨 Shard 拒绝、分页、备节点追尾、切主、checkpoint 恢复和 quorum 不足不提前 apply。

`named_space_onebox` 启动 5 个 FServer、2 个 FMaster、4 个 FMeta，不手工 bootstrap 业务 Shard；验证缺少一个投票节点时等待、自动初始化和选主、真实 SDK 二进制 KV/批次/Blob、增加共享 Space 的 Pool 不重启旧 Leader、缓存客户端读写、FMeta 故障和空目录恢复、FMaster 在创建过程中故障后续做任务。

Pool 的元数据使用 `fmaster/pool-name/<pool-id>/...`、`fuser/pool/<pool-id>/data/...` 和 `fuser/pool/<pool-id>/request/...` 前缀，并在 Blob 中记录 Pool ID/name。Chunk ID 仍携带 backing Space ID；Pool 不占用 8-bit Space ID。所有 Pool Shard 的 FHA 文件都进入系统 [metaspace](metaspace.md)，用户 Chunk 才进入 backing Space 的 PG。

## 本地 Lease 强读

Get/Scan 不再为每次查询追加 quorum 日志。读前获取 `(config_epoch, slot)`，读后再次检查角色、Lease 和完整 term，检查失败不发布 value、entries 或分页游标。后台日志心跳仍每 100 ms 续约；Lease 期限从发送日志的时刻计算，当前协议为 500 ms。Scan 每一页独立检查，没有 MVCC 跨页快照；带 route_key 的扫描用组 revision 校验整个分页过程，变化时拒绝继续并要求重试。Blob 元数据读按约定只做读前检查。接管等待、时钟假设和 HeaderV3 升级要求见 [FHA 读 Lease](fha-read-lease.md)。

通用 Watch、会话 Lease 和 NotifyBarrier 的接口、恢复语义及 SDK 示例见 [KV 协调模块](kv-coordination.md)。


## vecdb 路由组、条件写与范围扫描

请求式 SDK `WriteKVAsync/GetKVAsync/ConditionalWriteAsync/ScanKVAsync` 支持可选 `route_key`。
存在 route_key 时，键身份是 `(Pool, route_key, key)`，组内 key 固定在一个 Shard，
与旧的无 route 命名空间分开；存在但为空的 route 也是独立组。

`ConditionalWriteKV` 原子校验 exists/value 比较并提交 Put/Delete；锁覆盖比较集和写集，
包括未修改的比较 key。必填 request_id 去重成功与失败比较，默认 24 小时。
可带同 Pool/Shard 的 lease_guard，租约准入锁保持到 apply，不能在检查和提交间被撤销穿过。

Scan 增加包含 start_key、排除 end_key、reverse 和绑定参数的 cursor。route group 的
每次成功修改会在同批增加组 revision，翻页检测变化返回 CONFLICT，必须丢弃整次扫描后重试。
这是乐观校验，不保留旧版本；组内 revision 的串行更新也会限制单个热组的写并发。
跨 Shard 事务仍不支持。Go/C ABI 与 WAL 发布协议见 [vecdb 接入](vecdb-integration.md)。
