# Space Shard 与分布式 KV

FMeta 的每组业务 Shard 同时提供 Blob/Chunk 目录和用户 KV，复用 `Shard → KV → FHA → LOG/FSM`。用户 KV 与内部 Blob 元数据使用独立 key 前缀，同名不互相覆盖；例如用户写 `fmaster/layout` 只会写入用户命名空间。通用 FHA 控制接口禁止修改这些保留前缀。

## 创建 Space 并启动 Shard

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

FServer、盘、FMeta 和 FMaster 自身 FHA 的配置及启动参数见 [FMeta 启动说明](fmeta.md#启动配置)。FMaster 的拓扑 FHA 仍使用单独的 `bucket_count: 1` 配置。首次只需 `fha_cli MASTER bootstrap 0` 初始化拓扑 root。之后创建 Space：

```sh
./build/fmaster_cli MASTER space-create logs 3 67108864 \
  --placement=single-dc --shards=4 --initial-pgs=200
./build/fmaster_cli MASTER space logs
./build/fmaster_cli MASTER shards
./build/fmaster_cli MASTER metas
```

`--shards` 在 v2 模式必填；`--initial-pgs` 可省略，默认 200。创建把 Space 规格、独占的初始 PG、专属 Shard ID 和 FMeta 承载关系放进同一次配置 KV/FHA 提交。初始放置按已配置且 enabled、非 draining 的 FMeta 的 Shard 数量均衡；运行实例数取 `scheduling.replicas`，默认 2，必须有足够的不同 FMeta。初始放置允许节点尚未上线，待其上线后安装配置。

创建成功表示资源已持久化，启动是异步的：新 Shard 先标记 `provisioning:true`，禁止服务和选主；FMaster 后台每轮初始化一个 root，确认五个存储节点全部存在空 root 后提交 `provisioning:false`，FConfigSync 下发，FMeta 自动选主。缺少存储节点则保留状态并重试；FMaster 重启或切主会继续。已经使用的 root 不会被当作空 root 重建。该初始化流程不受自动均衡开关影响。通过 `shards` 查看 provisioning，通过 `metas` 的逐 Shard 观测检查 leader 和错误。

同名、同规格、相同初始 PG 数和 Shard 数的创建重试返回原 Space；参数变化返回冲突。新增 Space 只新增相应 workers，保留已有 Shard 的 FHA/FSM 和路由。每个 Space 的有序 Shard 清单固定，第一版不支持在线调整其 Shard 数。

路由规则：`space.shard_ids[hash_name(name_or_key) % shard_count]`。`hash_name` 是固定的 FNV-1a 字节哈希再经过 `hash_chunk_index`，版本随配置持久化。Blob 名称在 Space 内唯一，大小写敏感，允许 1..1024 字节，不允许 NUL。用户 KV 的 key/value 支持二进制和空字节。新布局的 48-bit seq_id 使用高 40-bit 本 Shard 计数器、低 8-bit `(全局 shard_id - 1)`，因此仅凭 seq_id/Chunk ID 也能路由，完整 Chunk ID 的位宽没有变化。全局最多 256 个 Shard，ID 为 1..256、不复用。

已有全局桶布局保留原语义，不能通过修改 routing_version 混入新序号空间；本次没有提供在线数据迁移工具。新模式不支持旧的无名称 `AllocateBlobs`。

## SDK 与 bRPC 接口

`src/sdk/fmeta_distributed_client.hpp` 提供 Space 级 SDK，自动从 FMaster 查询配置并缓存路由、复用 bRPC channel。正常缓存命中的访问直接发给 FMeta。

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
| `Get` | `GetKV` | 默认 leader quorum 屏障后的强读；显式 `allow_stale` 允许 follower 本地结果 |
| `Scan(shard_id, prefix, after, limit)` | `ScanKV` | 指定 Shard 的字节序前缀分页，默认强读；单页最多 1024 条、约 4 MiB；单条超过字节预算时允许单独返回以保证游标前进 |
| `ShardFor / Shards / Refresh` | FMaster 查询 | 查询 key 归属、列出 Space 的 Shard、刷新缓存 |

`meta::Shard` 的业务入口分别是 `put_kv/delete_kv/write_kv/get_kv/scan_kv`；下层的 `kv::DB` 接口不需要调用者直接接触 FHA。

SDK 与服务端都会拒绝跨 Shard 的原子批次，拒绝前不修改数据；不提供跨 Shard 事务或全局一致快照。分页之间可以发生写入，游标不持有快照。Blob 目录 SDK 还提供按名称或 seq_id 查询、继续分配 Chunk、列出 Chunk ID、定位 Chunk。创建 Blob 只提交目录分配，物理 Chunk 的创建和数据读写仍由 FServer 接口负责。

写入通过 `Shard → KV → FHA → LOG 3/5 持久化 → FSM apply` 返回。request_id 可选，最多 128 个安全 ASCII 字符；在该 Space 的目标 Shard 内对完整批次去重，重复相同请求返回原 LSN，同 token 不同内容返回冲突。token 不提供跨 Shard 去重，也尚无自动回收。单批最多 4094 次操作；实际编码（含命名空间、去重记录）受元数据 Chunk 容量限制，过大请求在提交前拒绝。当前 FSM 全量 checkpoint 仍受 8 MiB 限制，尚未提供大规模 KV 的分块 checkpoint、日志/去重记录 GC、TTL 或 CAS API。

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

CLI 的 `get` 输出原始 value，缺失退出码为 2；二进制 key/value 使用 C++ SDK。直接访问指定节点的 `fmeta_cli` 也支持 `blob-create ... --blob-name=NAME` 与 `blob-get SPACE --blob-name=NAME`。

```sh
ctest --test-dir build -R '^named_space_' --output-on-failure
# 保留现场，目录必须尚不存在：
FSTORE_NAMED_ARTIFACT_DIR=/tmp/fstore-named-run \
  python3 -B tests/integration/named_space_onebox.py build
```

`named_space_kv` 单测覆盖资源原子分配、丢回复重试、均衡放置、路由、二进制 KV、去重、跨 Shard 拒绝、分页、备节点追尾、切主、checkpoint 恢复和 quorum 不足不提前 apply。

`named_space_onebox` 启动 5 个 FServer、2 个 FMaster、4 个 FMeta，不手工 bootstrap 业务 Shard；验证缺少一个投票节点时等待、自动初始化和选主、真实 SDK 二进制 KV/批次/Blob、增加 Space 不重启旧 Leader、缓存客户端读写、FMeta 故障和空目录恢复、FMaster 在创建过程中故障后续做任务。
