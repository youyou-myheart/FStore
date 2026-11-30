# FHA：分片选主、日志与 KV 状态机

本版实现五副本 PaxosChunk、可追加 Manifest、日志与 checkpoint、日志心跳与自动选主、分片接管、静态 Blob 分桶，以及由 leader 提交、follower 追尾应用的 KV 状态机。

默认启用 KV FSM。`Propose` 在日志取得 3/5 持久化确认后执行 `apply`，完成后回复客户端；follower 只读追尾已确认的日志，按 LSN 顺序应用到自己的 KV。FMaster 使用 `--fha-config` 且保持 `kv_fsm: true` 时，`CreateBlob`、`AllocateBlobs` 和 `AllocateChunks` 已接入该状态机，持久保存 Blob 元数据、分配游标及准确的 Chunk ID 列表。Space/PG 配置、拓扑和恢复调度状态仍由各 FMaster 的本地 Store 管理，尚未复制。

## 数据结构

```text
Blob seq_id ──固定 hash──> bucket ──启动配置──> FMaster shard
                                                 │
                                      PaxosChunk（5 个固定投票副本）
                                                 │ 选定 Manifest ID
                                                 ▼
                                      ManifestChunk（单任期追加）
                                         ├── 前一任期 Manifest ID
                                         ├── LogChunk ID + 起始 LSN
                                         └── CheckpointChunk ID + 覆盖 LSN
```

Blob 分桶采用 `hash_chunk_index(seq_id) % bucket_count`。它与数据 Chunk 的全局 PG 路由独立；静态桶区间必须完整覆盖、不重叠。所有承载相同 shard 的 FMaster 必须使用相同的桶配置、Paxos root ID、容量、五个投票节点及 FSM 模式。

meta space 是 FServer 下独立的系统命名空间，文件位于数据目录的 `.meta_space/`。它不占用当前普通 SpaceCatalog 中的用户 Space ID，不经普通 PG 修复或回收站流程；初始五副本位置由配置指定。本版不支持通过普通 Space 命令修改这些投票成员。

## 条件写与共识

FServer 的 `MetaChunkService` 只有 `Create`、`Read`、`Write`。Prepare/Accept 是 FHA 内部的算法阶段，编码为普通条件写的内容，不是独立 RPC。

`Write(space="meta", chunk_id, offset, length, data, seal)` 的 offset 是逻辑字节尾部，length 必须与 data 相同。尾部匹配才追加完整记录；精确重复的记录可重试，内容不同则冲突。`seal` 通过同一写接口持久化封存，使后续新追加失败。FServer 不解析 Paxos 协议记录的内容，只由 FHA 解释。

每个文件使用带长度、offset、CRC32C 和完成标记的记录。写入完整记录并 fsync 后才发布内存结果和确认；不完整物理尾部在恢复时截断，完整记录校验错误则拒绝服务。文件和目录创建也完成持久化。普通 `--append-sync=none` **不会**降低 meta space 的确认强度。

PaxosRoot 使用递增轮次和带随机启动身份的 proposer 构成 ballot，以单副本读状态、条件追加实现 promise/accept。每个 slot 选定的业务值只有 Manifest ID。阶段推进要求三个不同固定副本的有效确认；Prepare 恢复最高 accepted 值，不能用新的 Manifest 覆盖已选定的值。成功后追加 chosen 协议标记，稳定状态的恢复不反复写入所有历史 slot；丢失标记时仍按 Paxos 恢复。

正常日志追加不修改 PaxosChunk。网络失败可能造成操作结果不确定；后续恢复允许保留完整但未收到成功回复的尾部，不允许丢失已确认的数据。调用方不能把超时解释成“肯定没有写入”。

## Propose 与状态机

leader 的提交顺序为：

```text
Propose(shard, key, value)
  → 校验并编码 Set(key, value)
  → 以新 LSN 写 LogChunk，取得 3/5 持久化确认
  → FSM.apply(lsn, command)
  → 返回成功及 LSN
```

`Set` 将 key 对应的 value 新建或覆盖；key 和 value 支持任意二进制内容及空字符串。`encode_set_batch()` 将 1..4096 个不同 key 的更新编码为一条命令，以一个 LSN 原子应用。Batch 在修改 live KV 前申请所有替换节点和字符串，之后通过节点转移和 value 交换完成更新，不复制整张表。命令与快照采用带版本和校验和的编码，不能把任意日志字节当成 Set 应用。非法命令在写日志前拒绝。每个 shard 串行执行 propose、apply、checkpoint 和恢复，只有当前 leader 能 propose。

日志未取得多数派确认时，当前 leader 不执行 apply 并停止主节点服务。日志已经持久化但 apply 失败时，也不返回成功；该 FSM 暂停读取和提交，恢复后才能继续。自定义 FSM 的 apply 必须保证失败不改变状态。超时、断连或 apply 失败的操作可能已进入持久化历史并在接管后生效。通用 `Propose` 没有请求 ID 去重，重复 Set 同一值也可能覆盖其间的其他写入；Blob 分配接口另提供下述持久化 `request_id` 去重。

follower 定时读取已选定 Manifest 及其日志，只应用多数派确认的完整连续记录。单个副本提前写入的尾部不能直接进入 follower FSM。日志滚动时继续读取前后 LogChunk；有 checkpoint 时恢复其覆盖的状态，再应用后续日志。已应用的 LSN 不重复执行，较旧的观察结果或 checkpoint 不会使本地状态回退。此过程不写日志、不封存 Chunk，也不会发起 Prepare/Accept；选主另走接管流程。

“多数派确认”可以由三个副本上相同的完整记录直接证明，也可以由随后发布的心跳 LSN、checkpoint 引用或下一个 LogChunk 的起始 LSN 证明：协议仅在此前的日志追加成功后才允许发布这些记录。追尾仍要求至少三个副本响应并校验它们的前缀相容，因此两个投票节点失联、可读副本集合变化时，不必要求所有旧日志再次同时出现在当前三个可读副本上。没有确认依据的少数派尾部保持未应用。

`LocalGet(shard, key)` 返回本地 FSM 的 `found`、`value` 和 `last_applied`，leader 和 follower 均可调用。它允许陈旧结果，不提供线性一致性；刚启动尚未完成恢复或 FSM apply 失败时返回不可用。`status` 中的 `last_applied` 是已完成 apply 的位置，`leader` 和剩余检测窗口均不能作为强一致读取凭证。

`Snapshot(shard)` 只允许 leader 调用，从当前 FSM 生成快照，以其精确 `last_applied` 写入 CheckpointChunk，再发布 Manifest 引用。快照不增加业务 LSN。重启和选主先恢复 checkpoint、重放后续日志，完成 FSM 恢复后才允许 leader 提交。

C++ 接口在 `fha_fsm.hpp` 与 `fha_shard.hpp`：

```cpp
// 在 shard 的固定 OS 工作线程上创建并使用。
auto fsm = std::make_unique<chunkstore::fha::KvFsm>();
chunkstore::fha::Shard shard(replicas, root_id, node_id, capacity, std::move(fsm));
// 首次建集群先显式 bootstrap；已有 root 不重复初始化。
shard.campaign();
const auto lsn = shard.propose(chunkstore::fha::encode_set("key", "value"));
const auto batch_lsn = shard.propose(chunkstore::fha::encode_set_batch(
    {{"blob/123", "metadata"}, {"chunk/123/0", "chunk-id"}}));
const auto value = shard.get("key"); // 本地读，不建立读取屏障。
shard.snapshot();
// follower 所在线程周期调用 shard.catch_up()。
```

业务可实现 `Fsm::validate(command)`、`apply(lsn, command)`、`snapshot()`、`restore(lsn, snapshot)` 和 `last_applied()`，并交给 `Shard`。`restore(0, {})` 代表恢复初始空状态。内置 `KvFsm` 使用有序内存 KV，apply 要求连续 LSN；最近一次相同 LSN、相同命令的重复应用可以接受，跳号或内容不同则拒绝。快照完整校验后才替换 KV。FSM 和日志对象在同一个固定 OS 线程创建、调用和销毁，控制层借用 RPC 参数，在该线程编码命令和释放临时结果。

旧的任意字节 `Append`/`Checkpoint` 仅在显式配置 `kv_fsm: false` 时可用，此时恢复结果由调用方处理。默认 KV 模式拒绝这两个接口，必须使用 `Propose`/`Snapshot`。同一 shard 的所有 FMaster 必须一致设置；已有任意字节日志不能直接切换成 KV 模式，没有自动数据迁移功能。

## FMaster Blob 目录

每个 shard 的 KV 保存以下业务状态，`fmaster/` 前缀保留给 Blob 目录，普通 `Propose` RPC 禁止覆盖该前缀：

| 内容 | 持久化范围 |
|---|---|
| 布局标识和序号游标 | bucket 总数、桶归属、shard/root 与投票端点的布局标识；该 shard 最后发放的 seq_id |
| Blob 元数据 | seq_id、Space ID/名称/规格、shard_id、创建时间、已分配 Chunk 数、起始/后续游标、Blob revision |
| Chunk 清单 | 每个 Blob 实际分配过的完整 Chunk ID，按 `hash(index)` 排序 |
| 分配批次和重试身份 | 起始游标对应的准确 ID 批次，以及可选 request_id 对应的请求和结果 |

`CreateBlob` 将序号游标、Blob、首批 Chunk ID、批次记录及可选重试身份放入同一个 Batch Set，再经一次 propose 提交。`AllocateBlobs` 同样提交序号游标和整批空 Blob；`AllocateChunks` 原子追加清单并更新 `chunk_count`、`next_cursor`、Blob revision。预规划失败不会提交部分清单；取得成功回复时整批数据已经进入本机 FSM 和多数派日志。这里的 `chunk_count` 是已分配 ID 数，不表示 FServer 文件已经创建。

seq_id 仍为非零 **48 位**，没有增加 shard 位段。每个 shard 从自己的持久化游标递增检查候选，只发放满足 `hash_chunk_index(seq_id) % bucket_count` 落入其桶范围的序号。固定、独占的桶归属使不同 shard 的序号集合不相交。首次提交保存布局标识，之后布局不匹配会拒绝业务访问；不能直接修改桶数、桶归属、root 或投票端点来做在线扩缩容。

创建请求可指定 `shard_id`。省略 shard、提供 `request_id` 时，使用 request_id 的固定 FNV-1a 64 位结果，再经 `hash_chunk_index` 映射到桶，保证换节点重试仍选择同一 shard；两者都省略时选择当前 FMaster 上的一个本地 leader。已有 Blob 的请求由 seq_id 固定路由。接口没有自动寻找远端主节点、重定向或重试；请求必须发送到相应 shard 的 leader 所在 FMaster。

`CreateBlob`、`AllocateBlobs`、`AllocateChunks` 支持可选 `request_id`，长度不超过 128 字节，字符集为字母、数字及 `_.:-`。同一 shard 下，相同 ID 和完全相同的请求参数返回原分配结果；换操作或改参数返回冲突。重试须保留字段及显式 shard 的设置，不能把原来省略的字段随意改为显式值。记录与分配结果一起持久化，主备切换后仍有效。重试返回原 ID，Chunk 路由按当前本地配置重新解析。未传 request_id 时，结果不确定的创建重试可能得到新 Blob，自动续分配重试可能再分配一批 Chunk。

FHA 模式下，`AllocateChunks` 省略 `start_cursor` 时使用 Blob 已保存的 `next_cursor`。显式传入当前 next_cursor 可继续分配；传入已提交批次的起点且数量一致则返回原批次，PG 后续新增绑定不会改写这些 ID。其他游标或已用批次的不同数量返回冲突。SDK、CLI 和分页示例见 [Space 与 PG](spaces.md)。

`GetBlob` 和 `ListBlobChunks` 默认要求 leader 先成功写入一次多数派日志心跳作为读取屏障，再读取已应用的 Blob 状态。`LocateChunk` 也执行这个屏障，并要求 ID 在 Blob 清单中真实登记。两种 Blob 查询可用 `allow_stale=true`（CLI 为 `--stale`）读取本地 follower 状态，返回 `applied_lsn` 和本地角色；刚启动未恢复完成时仍不可读。分页每次建立各自的读取点，不提供跨多页快照。通用 `LocalGet`/`fha_cli get` 仍始终是本地读。

本地 `spaces.pb` 一旦启用 Blob 目录，就用 `FSPACE05` 持久保存 FHA 所有权标记，阻止以后重启改走旧分配器而重复发号。已有旧式 `reserved_blob_sequence > 0` 的目录不能直接启用 FHA：旧记录没有准确的逐 Blob/Chunk 历史，需要显式迁移，本版没有迁移工具。未启用 FHA 的新旧分配接口保持原行为，新 Blob 查询接口则要求 FHA。

所有主备必须预先配置相同的 Space ID、名称、规格，以及兼容的 PG 绑定、放置和拓扑。Blob 保存创建时的 Space 身份和规格，续分配/定位发现本地配置不一致会拒绝；这项检查不能替代配置复制。当前 FHA 模式禁止所有 `pg-unbind`，待元数据和迁移协调协议具备后才能解除。换主后的 Blob 清单可以恢复，但完整的 Space/PG 管理高可用仍未完成。

## 日志心跳与自动选主

主节点在固定 shard 工作线程上定期向当前 LogChunk 追加心跳，默认间隔 **100 ms**，仍要求 3/5 持久化确认。心跳是独立类型的完整记录，不增加业务 LSN，重放时校验后跳过。正常路径只发送新记录及其期望 offset；不修改 PaxosChunk，不需要重新读取整块日志。心跳失败则停止本轮主节点服务。

follower 默认每隔 100 ms 只读追尾并 apply，然后观察已选定 Manifest、当前 LogChunk 的 ID 和长度来更新进度。KV 模式需要读取日志正文；当前会扫描所需 Manifest 和日志，没有实现按 offset 增量读取或游标缓存。旧的任意字节模式只观察长度，使用 `Read(head_only=true)` RPC，返回容量、封存状态和逻辑长度；存储端仍扫描校验文件，尚未实现常数时间的长度缓存。

只有多数派可确认的进度增长才更新本地计时器：

```text
progress = (root slot, LogChunk 序号, 多数派前缀长度)
```

长度取至少三个副本支持的前缀，单个副本的未提交尾部不续租。日志滚动由 LogChunk 序号递增体现，不能仅比较字节长度。重复、倒退、查询失败或未决 root 的回复不续租。新任期尚未激活时，已认证的新 root 可以提供一次等待窗口，复制日志的多数派进度继续增长时也可续期。KV 模式此时只观察存活进度，不 apply、不将 FSM 标为可用；确认激活后才能应用数据。缺少 quorum、数据损坏以及 apply 失败不会走这条待激活路径。

默认连续 **1 s** 没有新进度，follower 加少量随机退避后发起选举；每次仍创建并持久化新的 Manifest 后才能竞争 root。失败的选举有退避，不忙循环。尚未 bootstrap 的 root 不会自动创建。新主继续完成旧 Manifest/日志的多数派封存和恢复；仅选定新 root 还不能立即服务。

这是基于日志进度的故障检测窗口，不是允许无屏障本地读的时间租约。调度、磁盘或网络延迟可能造成误判，安全性仍由 Paxos 和日志封存保证。1 s 是触发超时的阈值，不是接管完成时间上限。维护任务执行完成后等待配置间隔，慢 I/O 会拉长实际心跳周期。

自动模式默认单次存储 RPC 超时 100 ms，并要求它不超过选举超时的十分之一，避免少数故障节点反复消耗整个检测窗口。一次激活开始时探测可用副本，前驱恢复、checkpoint 和日志复制、Activation/Ready 发布沿用本次可用集合，法定票数仍固定为 3，避免每复制一条记录都重复等待同一故障节点。这个集合只在本次激活有效，后续追加和心跳重新尝试全部五个副本。

`status` 输出观察到的任期、日志序号/长度、无进度时间、剩余检测窗口、最后错误、自动选举计数，以及 `fsm_enabled`、`last_applied`。主节点成功写心跳后直接用本地缓存的已确认尾部更新这些指标。follower 在上述待激活场景可以只观察进度，其余追尾错误及 apply 失败不会据此续期。

## 初始化、接管和持久化顺序

每个 root 首次使用前必须显式 `bootstrap`，要求五个节点可访问，且各自的 root 不存在或为空。已有历史则拒绝 bootstrap。普通竞选和读取不会自动重建丢失的投票历史；失去本地历史的节点不能作为空白投票副本重新加入。磁盘整体丢失或成员替换需要后续专门的恢复/重配置流程。

竞选者先生成唯一 Manifest ID，在多数派写入包含前驱 Manifest 的头部，再通过 Paxos 竞争新的 root slot。只有自己的 Manifest 被选中才激活：

1. 在多数派封存旧 Manifest，获取相容的最长完整记录前缀。
2. 封存该前缀引用的日志和 checkpoint，恢复 checkpoint 及其后的连续日志。
3. 沿前驱链处理“已发布 root、尚未完成激活就崩溃”的任期。
4. 将恢复得到的 checkpoint 和日志后缀复制到新任期的多数派 Chunk，再依次写入 `Activation(last_lsn)` 和 `Ready(last_lsn)`。每一步均要求多数派成功后才能进入下一步。`Ready` 表明此前的 Activation 已经取得多数派确认。
5. 确认接管未被更新的任期取代，恢复 FSM 并应用全部后缀，才允许提交；任意字节模式返回恢复结果给调用方。

旧主在封存多数派形成之前确认的追加，会包含在新主恢复的数据中；封存后旧主无法再取得追加多数派。新的候选若被后续接管者封存，也不能继续激活写入。

新 Manifest 的头部保留前驱 ID，完成激活后，恢复只使用当前任期复制好的 checkpoint 和日志，不再递归重读前驱历史。这固定了接管时选定的日志边界，避免旧任期隐藏在少数副本上的未确认尾部后来重新出现、改变已经应用的历史。若候选在写出 Activation 前崩溃，接管者忽略未完成的复制，继续恢复前驱；follower 必须看到多数派 Activation 或带确认含义的 Ready，才应用新任期的数据。旧格式 Manifest 可以在接管时恢复并转换为新任期，但不能直接作为新 FSM 的实时追尾格式。

checkpoint 数据先在多数派持久化并封存，再向 Manifest 发布引用。其 LSN 必须等于调用方当前已应用的日志尾部。日志满时滚动新 Chunk；引用必须先于其中的数据写入。

`status` 只是本地角色观察，不是租约或线性一致读的证明。`LocalGet` 明确提供允许陈旧结果的本地读取；Blob 的默认查询通过独立的多数派心跳屏障确认当前可服务的已应用状态，不使用剩余检测时间授权读取。

## 启动与命令

FServer 随 `chunk_server` 提供 meta 服务，仍然只使用 bRPC `baidu_std`。先启动五台不同的 FServer。两个 FMaster 使用分别的本地数据目录和下列配置；第二份配置仅更换 `node_id`：

```protobuf
node_id: "master-a"
bucket_count: 1024
meta_endpoints: "10.0.0.1:8080"
meta_endpoints: "10.0.0.2:8080"
meta_endpoints: "10.0.0.3:8080"
meta_endpoints: "10.0.0.4:8080"
meta_endpoints: "10.0.0.5:8080"
capacity: 8388608
rpc_timeout_ms: 100
heartbeat_interval_ms: 100
election_timeout_ms: 1000
automatic_election: true
kv_fsm: true
shards { id: 1 root_chunk_id: "paxos-shard-1" buckets { begin: 0 end: 512 } }
shards { id: 2 root_chunk_id: "paxos-shard-2" buckets { begin: 512 end: 1024 } }
```

```sh
./build/fmaster --data-dir=/data/master-a --listen=10.0.1.1:8090 --fha-config=/etc/fstore/fha-a.pbtxt
./build/fmaster --data-dir=/data/master-b --listen=10.0.1.2:8090 --fha-config=/etc/fstore/fha-b.pbtxt

# 每个 root 仅在第一次建立集群时初始化。
./build/fha_cli 10.0.1.1:8090 bootstrap 1
./build/fha_cli 10.0.1.1:8090 bootstrap 2
# bootstrap 后自动选主；campaign 也可显式发起接管。
./build/fha_cli 10.0.1.1:8090 campaign 1
./build/fha_cli 10.0.1.1:8090 set 1 'blob:12345' 'metadata-value'
./build/fha_cli 10.0.1.1:8090 get 1 'blob:12345'
./build/fha_cli 10.0.1.1:8090 snapshot 1
./build/fha_cli 10.0.1.1:8090 route 12345
./build/fha_cli 10.0.1.1:8090 status 1

# 接管在返回前已完成 FSM 恢复，也返回 checkpoint 及其后的日志。
./build/fha_cli 10.0.1.2:8090 campaign 1
./build/fha_cli 10.0.1.2:8090 get 1 'blob:12345'

# 所有主备已具有一致的 logs Space/PG 配置，且 shard 1 在 master-a 上为主。
./build/fmaster_cli 10.0.1.1:8090 blob-create logs 10 --shard=1 --request-id=upload-123
./build/fmaster_cli 10.0.1.1:8090 blob-get logs SEQ_ID
./build/fmaster_cli 10.0.1.1:8090 blob-chunks logs SEQ_ID --limit=100
./build/fmaster_cli 10.0.1.1:8090 allocate logs SEQ_ID auto 10 --request-id=upload-123-next
# 仅检查 follower 已应用的状态，允许落后。
./build/fmaster_cli 10.0.1.2:8090 blob-get logs SEQ_ID --stale
```

`get` 是本地读取，可能尚未追上最新提交；返回的 `last_applied` 可用于观察进度。所有 `bytes` 字段按 Protobuf JSON 输出 Base64，包括 `get` 的 value。CLI 通过参数传递文本；需要嵌入零字节的 key/value 时直接使用 bRPC 的 bytes 字段。`set`、`snapshot` 发往当前 leader，不提供自动重定向或超时重试。

初次配置验证包括五个不同的规范化端点、唯一 root/shard ID、完整桶覆盖和合法容量。`election_timeout_ms` 至少为心跳间隔的三倍；`automatic_election: false` 关闭自动竞选，保留心跳和追尾，适合手动接管测试。每个本地 shard 使用固定 OS 工作线程，FHA 对象和定时器状态在该线程构造、执行和销毁；RPC 使用等待期间有效的借用描述符，任务结果在 owner 线程销毁。此处不代表整个 FServer/bRPC 已经满足全链路同线程内存回收。

## 本版边界与验证

正常路径、故障矩阵、参考模型及运行方法见 [FHA 测试覆盖](fha_tests.md)。

- 五个固定投票副本，正常提交与接管需三个；初始 bootstrap 需五个。
- 每个 metadata Chunk 最大 8 MiB；日志支持滚动，Paxos/Manifest 暂无压缩和自动滚动；达到容量拒绝继续追加。
- FSM checkpoint 目前必须装进单个 CheckpointChunk，编码和记录头也占用容量；KV 总量超过快照容量时需要后续分片快照支持。
- 恢复前驱链最多 64 层；未实现 Manifest 压缩、旧日志/checkpoint/失败候选的回收。
- Blob 序号、清单和游标已随 FHA 自动选主恢复；没有业务 SDK 主节点重定向、在线布局变更或投票成员变更。
- FileReplica 目前串行扫描完整记录进行验证，网络阶段也有串行调用；follower 追尾仍读取完整日志数据。单条命令内支持 Batch Set，尚未实现跨 RPC 的 propose 合并、增量日志读取或无锁 KV，没有宣称吞吐提升。
- Space/PG 配置、拓扑和恢复调度仍需后续接入复制。请求去重及逐 Chunk 记录会持续增加 KV；本版没有记录回收和分片 checkpoint，不能把当前单 Chunk 快照能力视为无界元数据容量。

测试包含持久化 CAS、重复/冲突写、封存、截断尾部、CRC 损坏、Paxos 并发竞选及丢回复、显式 bootstrap、Manifest 发布顺序、接管过程中再次接管、checkpoint 重放、旧主隔离和恢复后续写。

`fha_fsm` 与 `fha_fsm_shard` 覆盖 Set 编码、二进制 KV、覆盖、LSN 连续性、快照校验、写日志后 apply 的顺序、失败后的隔离、待激活时不提前应用，以及 follower 追尾恢复。`fha_fsm_onebox` 启动五个实际 FServer 和两个实际 FMaster，验证 `set/get/snapshot`、follower apply、主备切换和进程重启后 KV 恢复；还会 SIGSTOP 两个 FServer，验证真实 RPC 超时下的追尾与接管稳定性。

`fmaster_blob_catalog` 覆盖原子清单、request_id 参数绑定、持久化续分配、PG 扩展后的批次重试、分页、读取屏障、布局/Space 一致性及不确定写恢复；`fmaster_blob_planner` 覆盖预规划和 `FSPACE05` 模式防护。`fmaster_blob_fha_onebox` 使用五个实际 FServer、两个实际 FMaster 和两个 shard，覆盖准确 ID 清单、主备切换、checkpoint/全进程重启、3/5 提交与 2/5 拒绝，以及失败请求在新 leader 上按原 ID 重试。

`fha_onebox` 测试启动五个实际 FServer 和两个实际 FMaster，验证主进程 SIGKILL、两个存储节点失联后的多数派提交、三个失联后的拒绝、全部进程重启后的日志恢复及独立 shard。运行：

`fha_lease_onebox` 使用相同规模的真实集群，验证空闲心跳、无业务 LSN 增长、只读追尾、日志滚动、主进程 SIGSTOP 后自动接管、SIGCONT 后旧主隔离，以及两个投票节点暂停造成真实 RPC 超时时的稳定性。

```sh
cmake --build build -j
ctest --test-dir build -R '^fha_' --output-on-failure
```
