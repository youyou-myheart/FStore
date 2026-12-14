# Space、全局 PG 与 Chunk ID

新 `routing_version: 2` 布局中，创建 Space 只绑定 PG，`--initial-pgs=N` 默认 200；创建 Pool 指定 Space 和 `--shards=N`。多个 Pool 可以共享同一 Space。Blob/KV 按 Pool 路由和隔离，详见 [Pool、Space 与分布式 KV](distributed_kv.md)。系统 [metaspace](metaspace.md) 保留 Space ID 255 和最后 200 个全局 PG。下文无名称 Blob 的示例使用固定桶路由。

普通 Pool 的新 Chunk 使用 [FPicker](fpicker.md)：每个 FMeta、每个 Space 一个轮转游标，首次分配与续分配均衡选择可写 PG；无 Pool 接口使用下文的游标算法。

分离部署中，Blob/Chunk 目录由 FMeta 提供，每个 shard 独立 FHA；下文 Blob 命令使用 `fmeta_cli`，或在历史 `--role=legacy` 部署使用 `fmaster_cli`。详见 [FMeta 说明](fmeta.md)。

FMaster 管理全局 PG 池、Space 规格、PG 的独占归属以及副本路由。**全集群固定使用最多 10,000,000 个逻辑 PG**，全局编号为 `0..9,999,999`。未绑定的编号是空闲 PG，无需预先建立实体记录。

## Chunk ID

普通 Chunk 和 FHA 内部 Chunk 的 ID 是 128 位，高位在前。RPC 和文件名使用 32 位小写十六进制，保留前导零。C++ 结构体可能有填充，持久化时使用 `ChunkId::str()`。

```text
[ shard_id:20 ][ seq:44 ][ space_id:8 ][ index:56 ]
[        seq_id:64      ][   8 bits   ][ 56 bits  ]
seq_id   = (uint64(shard_id) << 44) | seq
chunk_id = (uint128(seq_id) << 64) | (uint128(space_id) << 56) | index
```

例如 `1234567890abcdefab01020304050607` 可分成 `12345 | 67890abcdef | ab | 01020304050607`。同一个 Blob 内所有 Chunk 共用前 18 位十六进制字符。

| 字段 | 取值与分配 |
|---|---|
| shard_id | FMaster 占 0。FMeta Pool Shard 与注册的外部 FHA 共用 1 到 1,048,575，分配后不复用。这个数字是编码上限，实际还受拓扑大小、线程数和磁盘负载约束。 |
| seq | 普通 Blob 在各自 Shard 中从 1 递增，最大为 17,592,186,044,415。分配游标、Blob 信息和初始 Chunk 在同一个 FHA 批次提交。切主后从已应用的分配游标继续。 |
| space_id | 普通用户可使用 0 到 254。255 专用于 [FHA](metaspace.md)。 |
| index | 0 到 2^56−1。普通 Chunk 按哈希游标递增，允许 index 跳号。 |

普通 Chunk 路由使用 `hash_index56(index) % 10,000,000`。乘法每次只保留低 56 位，构成可逆置换。FPicker 选择可写 PG 后，按对应的游标反算 index。每个全局 PG 在 56 位空间里有 7,205,759,403 或 7,205,759,404 个可选编号，实际可分配数还取决于轮转和跳过的 PG。取到最后一个有效位置后不再返回下一游标。超过边界的批次整体失败，序号和游标都不会回绕。

```cpp
constexpr auto mask = (1ULL << 56) - 1;
x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL) & mask;
x = ((x ^ (x >> 27)) * 0x94d049bb133111ebULL) & mask;
return x ^ (x >> 31);
```

## 各种部署模式

分离部署和合并部署都使用相同的 128 位编码。拓扑的 `routing_version` 只决定路由方式。名称路由取值为 2，按 Pool 或无 Pool 的命名 Space 选择 Shard。固定桶路由取值为 0，按完整 seq_id 的哈希匹配所属桶。

单进程本地分配器使用 Shard 0 和持久化的序号预留段。独立 FHA 需要显式分配唯一 Shard ID。系统只接受当前布局，不读旧目录，也不会自动转换旧数据。

## 全局 PG 的独占绑定

一个 PG 只能属于一个 Space。**创建 Space 会原子绑定 200 个全局空闲 PG**，优先选择较小的空闲编号；空闲编号碎片化时会领取多个区间，合计仍为 200 个。剩余不足 200 个、节点不足或放置策略不能满足时，整个创建失败。

后续绑定关系由运维显式调整，可以绑定任意空闲的全局 PG 区间。Space 保存的是实际绑定区间与数量，并不要求 PG 编号连续，也不要求从 0 开始。

```sh
master=127.0.0.1:8090
./build/fmaster_cli "$master" space-create logs 3 67108864 --placement=single-dc
./build/fmaster_cli "$master" spaces
./build/fmaster_cli "$master" pg-pool 0 500
./build/fmaster_cli "$master" pgs logs 0 100

# 为 logs 额外绑定全局 PG [7000000, 7000200)。
./build/fmaster_cli "$master" pg-bind logs 7000000 200
./build/fmaster_cli "$master" pg logs 7000000
```

`pg-pool START LIMIT` 查看全局归属，包括空闲 PG，同时返回全局总量和已绑定数量。`pgs NAME START LIMIT` 按全局编号升序遍历这个 Space 的绑定，自动跳过不属于它的区间，返回 `next_start` 以便继续。指定 `--include-inactive` 时按连续全局编号查看，其中 `active=false` 表示这个 PG 未绑定到所查询的 Space。

`pg-bind NAME START COUNT` 采用半开区间 `[START, START + COUNT)`。已经绑定到同一 Space 的部分保持原样，新空闲部分获得副本映射；只要区间内有任何 PG 属于其他 Space，就整批失败。相同绑定重复执行为无操作，不增加版本。

```sh
# 未启用 FHA 时，尚未发放 Blob 序号的 Space 可释放不需要的 PG。
./build/fmaster_cli "$master" pg-unbind unused 200 100
```

未启用 FHA 时，`pg-unbind` 支持裁剪或拆分区间；Space 一旦领取过 Blob 序号段，就禁止解绑其 PG，检查与序号分配在同一事务锁内执行。启用 FHA Blob 目录后，当前禁止所有 `pg-unbind`，因为本地 Store 不能独立判断各 shard 的已分配 Chunk。解除绑定、转移归属和副本迁移需要后续协调协议。

`space-expand` 已被显式 `pg-bind/pg-unbind` 取代。PG 总数始终保持全局 1,000 万，绑定变化不会修改哈希模数，也不会重新映射已有 Chunk。

## Space 规格和放置策略

Space 规格创建后固定，包含 `replicas`（1..16）、`chunk_size`（1..INT64_MAX 字节）和独立的 `placement_policy`。

| 策略参数 | 含义 |
|---|---|
| `mode = SINGLE_DATACENTER` | 一个 PG 的副本位于同一机房的不同 FServer |
| `mode = BALANCED_DATACENTERS` | 按机房尽量均衡，默认至少跨两个机房 |
| `mode = DISTINCT_DATACENTERS` | 每个副本位于不同机房 |
| `min_datacenters` | 最少机房数；独立机房策略必须等于副本数 |
| `datacenters` | 机房白名单，空列表允许所有满足条件的机房 |

节点机房由 `server-set --datacenter=NAME` 配置，省略此参数时保留原值。跨机房策略要求节点有机房标签。

```sh
./build/fmaster_cli "$master" server-set fs1 10.0.0.1:8080 --datacenter=dc-a
./build/fmaster_cli "$master" server-set fs2 10.0.0.2:8080 --datacenter=dc-a
./build/fmaster_cli "$master" server-set fs3 10.0.1.1:8080 --datacenter=dc-b
./build/fmaster_cli "$master" space-create logs 3 67108864 \
  --placement=balanced-dc --min-datacenters=2 --datacenters=dc-a,dc-b
```

建立新 PG 映射时，只选择已启用、近期探测成功且至少有一个健康启用盘报告的 FServer。每段绑定保存不可变的候选节点集合与放置算法版本，从全局 PG ID 确定副本集合。已有 PG 的映射不受后续绑定和新增节点影响。相邻且候选集合相同的区间会合并，因此绑定一千万个 PG 也无需写入一千万条元数据。

被候选集合引用的节点不能直接删除或修改地址、机房。节点仍可禁用，相关 PG 的新 Chunk 分配会报告不可用。离线节点的旧映射保留，用于读取和后续修复。

未配置 Volume 时保留原来的 FServer/启动目录映射。显式登记 `Disk.data_endpoint` 后，新 PG 的副本位置包含 `volume_id` 和该盘的数据端口，先在节点内选盘再按节点/机房策略放置。旧映射保持不变，通过恢复流程迁移；见 [Volume 级调度](volume-operations.md)。

## Blob 序号与高效索引分配

```sh
./build/fmaster_cli "$master" blob-create logs 100
# 保存返回的 blob、chunks 和 next_cursor；后续在同一 Blob 下继续分配。
./build/fmaster_cli "$master" allocate logs SEQ_ID NEXT_CURSOR 100
./build/fmaster_cli "$master" locate logs CHUNK_ID
```

`CreateBlob` 请求包含 `space`（已创建的 Space 名称）和 `preallocate_chunks`（首批 Chunk 数量，1..1024，省略时为 1，显式 0 非法）。一次 RPC 返回 Blob、指定数量的 Chunk ID/副本路由，以及 `next_cursor`。这些 Chunk 采用 Space 的大小、副本数和放置策略；接口只分配 ID 和路由，实际文件由 SDK 后续调用 `SpaceChunk::create()` 创建。

启用 `--fha-config` 且使用默认 `kv_fsm: true` 时，Blob 分配通过所属 shard 的 FHA leader 提交。一次 Batch Set 原子保存该 shard 的 seq_id 游标、Blob 元数据、准确的逐 Chunk ID、分配批次和可选的重试记录。Blob 元数据包含 `space_id`、`space_name`、`spec`、`shard_id`、`created_unix_ms`、`start_cursor`、`next_cursor`、`chunk_count` 和独立 `revision`。日志达到 3/5 持久化并 apply 后才返回成功，follower 追尾应用；重启或换主通过 checkpoint 和日志重建相同目录。

固定桶模式下，FHA 先将 Shard ID 放入高 20 位，再递增低 44 位候选序号。仅当 `hash_chunk_index(seq_id) % bucket_count` 落在本 Shard 的桶范围内才发放。候选游标持久化，允许跳号。

`CreateBlob` 和 `AllocateBlobs` 可以用 `shard_id` 指定分片。省略 shard、提供 `request_id` 时，按 request_id 的固定 FNV-1a 64 位值再经 `hash_chunk_index` 选桶；两者都省略时选择当前 FMeta（legacy 为 FMaster）上的一个本地 leader。续分配和查询直接由 seq_id 路由。SDK 不自动发现主节点、重定向或重试，调用方须连接相应 shard 的 leader。

三个分配接口均支持可选 `request_id`：同一 shard 内，完全相同请求重试返回原结果，ID 被不同操作或参数复用则冲突。重试保持原请求字段设置，包括可选字段是否显式指定。ID 最长 128 字节，只允许字母、数字及 `_.:-`。去重结果与分配一起提交，换主后仍保留；创建未传 ID 时，结果不确定的重试仍可能创建新 Blob。

`blob-allocate NAME [COUNT]` / `AllocateBlobs` 保留为只申请 Blob 序号的接口。在 FHA 模式下，它会记录 `chunk_count=0` 的 Blob，`next_cursor` 为首次分配起点；后续使用 `AllocateChunks`。新建且需要首批 Chunk 时使用 `CreateBlob`。两个接口单次最多 1024 个 Blob 或首批 Chunk。

未启用 FHA 时，保留原本地分配行为：整批路由检查通过后才提交序号预留，以至多 4096 个序号为一段持久化，重启跳过未使用的预留序号。没有逐 Blob/Chunk 清单、持久化续分配游标或 request_id 去重；不能依赖新字段获得 FHA 语义。两种模式都不会在路由预规划失败时返回部分批次。

默认起点用 `hash(seq_id) % bound_pgs` 选中已绑定 PG 的一个序号，再转换为实际全局 PG 编号。这样只有一个 Chunk 的小 Blob 也会分散到所有绑定 PG，非连续区间不会集中到区间起点。这个步骤只选择 index；Chunk ID 的路由公式仍然是 `hash(index) % 10,000,000`。

FHA 模式下，`allocate` 省略 CURSOR 或使用 `auto` 时从已持久化的 `next_cursor` 继续；同一 Blob 的请求在 shard 线程串行分配。显式游标必须等于当前 next_cursor，或者是以前成功批次的起点；后一种情况要求数量与原批一致，并返回原 ID。任意跳转、不同批大小重用旧游标会冲突。未启用 FHA 时，省略游标仍按当前绑定重新计算首批起点，续分配必须显式传入上一批 next_cursor。

分配请求的 CURSOR 是 56 位哈希游标，按以下步骤换算。

1. 找到不小于 CURSOR、且对 1,000 万取余后属于该 Space 绑定集合的哈希值 `h`。
2. 计算 `index = unhash_index56(h)`。
3. 组装 128 位 ID，返回对应 PG 和副本节点。
4. 返回 `next_cursor`，作为下一批的起点。

这避免了只绑定 200 个 PG 时平均约五万次试算才能找到一个合法 index。分配成本取决于请求数量和绑定区间数，无需扫描一千万个 PG。单次最多 1,024 个 Chunk。同一批内重复访问同一 PG 时，只计算和检查一次副本路由。

index 本身不保证递增。调用方保存 Blob 序号、返回的完整 ID 和 `next_cursor`，业务块顺序由业务记录关联。FHA 自动续分配使用目录中的单调游标；未启用 FHA 时的并发调用则需要调用方安排互不重叠的游标区间。追加 PG 绑定后，继续使用已有 next_cursor 不会重复先前 index。没有 `next_cursor` 表示耗尽 uint64 哈希空间；不足以满足请求数量时整批失败。

FHA 保存准确 ID，因此即使 PG 绑定增加，按旧批次游标和原数量重试，返回的 ID 仍保持一致，副本路由按当前本地配置刷新。未启用 FHA 时，同一游标只在绑定集合相同时保证重复规划结果一致。实际创建或写入重试应使用已保存的完整 Chunk ID。

## 查询 Blob 和 Chunk 清单

目录查询要求启用 FHA Blob 目录。默认在 Leader 上校验读租约后读取已提交的 FSM。

```sh
./build/fmaster_cli "$master" blob-create logs 100 --shard=1 --request-id=upload-001
./build/fmaster_cli "$master" blob-get logs SEQ_ID
./build/fmaster_cli "$master" blob-chunks logs SEQ_ID --limit=100
# 把上一页的 next_after_cursor 用作下一页的排他游标。
./build/fmaster_cli "$master" blob-chunks logs SEQ_ID --after=NEXT_AFTER_CURSOR --limit=100
./build/fmaster_cli 127.0.0.1:8091 blob-get logs SEQ_ID --stale
./build/fmaster_cli "$master" allocate logs SEQ_ID auto 10 --request-id=upload-001-next
```

`GetBlob` 返回已保存的 Blob、`applied_lsn` 和本地 `leader` 状态。`ListBlobChunks` 按 `hash(index)` 递增返回完整 ID，默认每页 100 个、最多 1024 个；`after_cursor` 是排他的哈希空间游标，不是 Chunk index。只有还有后续结果时返回 `next_after_cursor`，每页分别建立读取点，不固定多页快照。

FHA 的 `LocateChunk` 要求完整 ID 已登记在对应 Blob 清单中，再根据 Space/PG 返回当前路由；不能只拼出合法格式的 ID 就认为它已分配。目录记录的是**已分配 ID**，`blob-get`、`blob-chunks` 或 `locate` 成功都不代表 FServer 文件已创建，文件存在性仍由 FServer 判断。

## C++ SDK

```cpp
#include "sdk/space_client.hpp"

chunkstore::SpaceClient client("127.0.0.1:8090", "logs");
auto blob = client.create_blob(2, "upload-001", 1); // FHA：指定 shard 1 和稳定重试 ID。
auto& chunk = blob.chunks.front();
// 持久保存 Blob 序号、start_cursor、完整 Chunk ID 与 next_cursor。
chunk.create();
chunk.append(0, std::string_view("hello"), 1000);
chunk.freeze(5);

if (blob.next_cursor) {
    auto next = client.allocate_chunks(blob.seq_id, *blob.next_cursor, 2, "upload-001-next");
}
auto metadata = client.get_blob(blob.seq_id); // 默认 leader 读取屏障。
auto page = client.list_blob_chunks(blob.seq_id, std::nullopt, 100);
if (page.has_next_after_cursor()) {
    auto next_page = client.list_blob_chunks(blob.seq_id, page.next_after_cursor(), 100);
}
auto reopened = client.open_chunk(chunk.id());
auto bytes = reopened.read(0, 5);
```

`create_blob(count, request_id, shard_id)` 返回 `CreatedBlob { seq_id, space_id, start_cursor, chunks, next_cursor }`，后两个参数可省略，Space 来自 `SpaceClient` 构造参数。`allocate_blob/allocate_blobs` 也接受可选 request_id 和 shard_id；两个 `allocate_chunks` 续分配重载都接受可选 request_id。需要完整 Blob 元数据时用 `get_blob(seq_id, allow_stale=false)`；`list_blob_chunks(seq_id, after_cursor, limit, allow_stale=false)` 返回分页回复。底层 `master::Client` 同时提供对应 Protobuf 请求/回复包装。

句柄持有可复用的副本客户端，后续追加、读取、冻结直接访问 FServer。`allocate_chunk()` 和 `allocate_chunks(count)` 调用 `CreateBlob` 并只返回句柄。`allocate_chunks(seq_id, count)` 在 FHA 模式中继续持久化游标，在旧模式中选择首批起点；含 start_cursor 的版本使用明确游标。SDK 不自动重试写请求，结果不确定时由调用方用相同 request_id 和相同参数重试。

每个 `SpaceClient` 按有序副本地址列表缓存最多 256 套 `ReplicatedChunkClient`，不同 Chunk 和 PG 可以复用相同的客户端。缓存按插入顺序淘汰，不改变读请求优先访问的副本顺序。缓存锁只用于创建句柄和查看统计；句柄的 create/append/read/freeze 不访问缓存，也不获取这把锁。并发未命中允许重复构造，但缓存只保留一份。活跃句柄持有共享引用，在缓存淘汰或 `SpaceClient` 销毁后仍可继续使用。

SDK 会先校验整批回复的 ID、游标、Space ID 与规格一致性，再填充客户端缓存；错误批次整批拒绝。

`replica_pool_stats()` 返回 `hits`、`misses` 和 `cached_clients`；前两者统计句柄构造时的缓存查询，不统计数据 I/O。缓存命中意味着复用客户端和 Channel，bRPC 底层连接管理仍遵循自身规则。

## 持久化和验证

所有模式都以 `FSPACE07` 保存本地 `spaces.pb`。目录含 Space 规格、全局 PG 归属、恢复状态和路由覆盖、Pool、应用 FHA 注册信息，以及用于标识配置和 Blob 目录归属的字段。单机分配器将序号预留段保存在同一文件中。

已有 `reserved_blob_sequence > 0` 的本地分配目录不能切换为 FHA 目录，预留段无法重建准确的 Blob/Chunk 历史。FHA 目录中的序号游标、Blob、Chunk ID 和重试记录保存在五副本 metaspace 的日志/checkpoint 中，不能仅备份 FMaster 的本地文件就认为已备份这些数据。

默认 FHA 模式将 Space/PG、节点与盘、修复状态作为一个配置快照提交到 KV。配置 shard 的主节点接受管理命令，备节点通过 FHA 重建 Store 投影及本地 `configuration.pb` 备份，不再分别手工创建 Space。`topology.pb` / `spaces.pb` 只保留迁移前文件和所有权标记；不能用它们独立恢复写服务。Blob 保存的 Space 身份/规格与投影不一致时，续分配和定位拒绝服务。查询投影允许落后；当前仍禁止全部 PG 解绑。分片布局、首次导入和配置备份的边界见 [FHA 说明](fha.md)。

FSM 的 Batch Set 最多 4096 个不同 key，整个命令受 metadata Chunk 容量限制。日志支持滚动和基于持久化 Checkpoint 的 GC；Checkpoint 已分段写入多个 Chunk，去重记录默认保留 24 小时。FSM 仍在内存中，恢复仍需要完整 Checkpoint image 和重建 map 的空间，不能当作无界 Blob 目录。容量统计与提交前限额见 [容量保护](capacity.md)。

Space 目录有独立 revision。创建、绑定、解绑支持末尾 `--expected-revision=N`，从 `spaces/space/pg-pool` 查询该版本。序号段预留不改变配置版本。

测试覆盖 20/44/8/56 位边界、哈希与逆函数、独占冲突、默认 200 PG、非连续绑定、碎片回收、全局一千万 PG 上限、255 个用户 Space 上限、游标耗尽、并发分配及真实 SIGKILL 后恢复。真实集群测试覆盖 SDK 多副本读写、冻结、修复与回收站恢复。

## 分配性能测量

```sh
cmake --build build --target space_bench -j
./build/space_bench 127.0.0.1:8090 logs 1000 1
./build/space_bench 127.0.0.1:8090 logs 100 1024
```

`space_bench` 使用真实 bRPC 请求申请 Blob 序号、规划 Chunk 路由并构造 SDK 句柄，输出每秒 Blob/路由数、每 Blob 的 P50/P99 延迟、PG 分布与客户端缓存统计。它会消耗 Blob 序号，不创建或写入 Chunk 文件，因此结果是分配链路性能，不能用作磁盘写入吞吐。已有数据路径测试和 `chunk_bench` 继续覆盖存储 I/O。

历史本机对比（2026-11-27，合并 CreateBlob 接口之前的两阶段申请版本，未使用 FHA）：Release 构建，loopback bRPC，1 个 FMaster、3 个 FServer、3 副本、200 个绑定 PG，串行客户端。每种配置运行 3 次，表中速率与延迟取三次的中位数；短时测量仅用于观察当时的分配路径变化。该数据不代表当前 FHA 多数派日志和 Blob 目录的性能，本次没有据此宣称吞吐提升。

| 工作负载 | 修改前 | 修改后 |
|---|---:|---:|
| 1,000 个 Blob，每个 1 Chunk：路由/秒 | 8,961 | 11,520 |
| 同上：每 Blob P50 | 92.2 μs | 65.4 μs |
| 同上：覆盖 PG 数 | 1 | 196～200 |
| 同上：最繁忙 PG 的 Chunk 数 | 1,000 | 12～13 |
| 100 个 Blob，每个 1,024 Chunk：路由/秒 | 176,640 | 306,673 |
| 同上：每 Blob P50 | 4.76 ms | 2.85 ms |

批量场景每次生成 102,400 个路由，优化后缓存统计为 6 次未命中、102,394 次命中，保留 6 套客户端。三副本的地址顺序有六种排列，因此保留六套并保持原有首读副本顺序。FMaster 本批内每个 PG 只做一次副本选择。这里没有 Chunk 数据写入或 fsync 的性能数据，不代表存储吞吐提升相同比例。
