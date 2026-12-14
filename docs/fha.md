# FHA：分片选主、日志与 KV 状态机

应用自定义状态机可直接使用 [FHA 的 Go SDK 与 C ABI](fha-sdk.md)。该入口采用固定的五个 FServer，不依赖上层分布式 KV 接口。

普通元数据 Chunk 现已接入 [在线副本巡检](chunk-scrub.md)：写入达到固定 3/5 quorum 后确认，失败位置从当前 Chunk 的后续写入集合移除，LogChunk 到 4 MiB 再轮换；封存后由 RecoveryMonitor 补齐。LogChunk 轮换仍使用当前 Manifest，不触发 Paxos 选主。PaxosChunk 的投票历史独立管理，不使用普通复制修复；成员替换通过 [ChangeMember](fha-membership.md) 的 Manifest 意图、旧 Root 终止记录和新 Root 初始化完成。

部署已拆分：FMaster 使用一组 FHA 保存集群资源，FMeta 每个 shard 使用独立 FHA 保存 Blob/Chunk；FConfigSync 负责推送资源投影。下文历史 FMaster 多 shard 启动/控制示例须显式加 `--role=legacy`。新部署见 [FMaster/FMeta 说明](fmeta.md)。

本版实现五副本 PaxosChunk、可追加 Manifest、日志与 checkpoint、日志心跳与自动选主、分片接管、静态 Blob 分桶，以及由 leader 提交、follower 追尾应用的 KV 状态机。

默认启用 KV FSM。`Propose` 在日志取得 3/5 持久化确认后执行 `apply`，完成后回复客户端；follower 只读追尾已确认的日志，按 LSN 顺序应用到自己的 KV。FMaster 使用 `--fha-config` 且保持 `kv_fsm: true` 时，`CreateBlob`、`AllocateBlobs` 和 `AllocateChunks` 已接入该状态机，持久保存 Blob 元数据、分配游标及准确的 Chunk ID 列表。Space/PG、FServer/磁盘拓扑和恢复调度状态也通过 KV/FHA 提交，本地 Store 是内存投影，本地文件只保存已提交配置的备份。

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

系统 `metaspace` 自动登记到 SpaceCatalog，保留 ID 255 和全局最后 200 个 PG，固定五副本。所有 FHA 文件位于 `.meta_space/pg-<PG_ID>/<id>.meta`；用户不能绑定 Pool 或分配 Blob。初始五副本由配置指定，不经普通 PG 修复或回收站流程，详见 [metaspace](metaspace.md)。

## 条件写与共识

FServer 的 `MetaChunkService` 数据接口是 `Create`、`Read`、`Write`，另有恢复与回收接口 `Fence`、`Inventory`、`CloseJournal`、`InstallRoot`、`RetireJournal`。Prepare/Accept 是 FHA 内部的算法阶段，编码为普通条件写的内容，不是独立 RPC。

`Write(space="metaspace", pg_id, chunk_id, offset, length, data, seal)` 的 offset 是逻辑字节尾部，length 必须与 data 相同。尾部匹配才追加完整记录；精确重复的记录可重试，内容不同则冲突。`seal` 通过同一写接口持久化封存，使后续新追加失败。FServer 不解析 Paxos 协议记录的内容，只由 FHA 解释。

每个文件使用带长度、offset、CRC32C 和完成标记的记录。通过 pwritev 写入完整记录并 fdatasync 后才发布内存结果和确认；不完整物理尾部在恢复时截断，完整记录校验错误则拒绝服务。fdatasync 同步数据和读取必需的文件长度；文件/目录创建、类型 xattr、回收和 PG fence 仍使用完整 fsync。普通 `--append-sync=none` **不会**降低 metaspace 的确认强度。

`MetaChunkService` 的文件操作在独立的固定 OS 线程执行，RPC handler 在有界队列入队后直接返回，由 I/O worker 完成框架响应，避免持久化同步阻塞共享的网络工作线程和超时回调。Chunk 的全部读写按完整 ID 的元数据桶映射到同一个固定 OS owner，空闲后不迁移。同一队列按发布顺序执行；不是按客户端发送时间排序。PG 范围的 fence/inventory 使用独立协调线程，单 Chunk I/O 回到 owner，跨队列仍由 FileReplica 的 PG gate 和桶锁保证隔离。慢盘仍可能让同一工作线程或需要同一 PG gate/桶锁的请求排队；这不是磁盘延迟保证，也没有修改 bRPC 的内部调度器。

FServer 默认 `--meta-io-workers=16`（1～64）、`--meta-read-workers=0`（兼容参数，0～64，非零时增加读写共享 owner，不再建立独立读池）、`--meta-io-poll-us=50`（0 或 16～1000，0 关闭轮询）、`--meta-io-requests=256`、`--meta-io-mib=64`。owner 只在同一 owner 连续完成短读后的短暂空闲期轮询；多个 owner 交替完成读批次时跳过本次忙等，轮询中发现其他读 owner 活跃也立即退出，每个 MetaService 同时最多一个轮询线程；持久化同步后通过 MPSC 通知等待。最后两项是**每个工作线程**的在途请求数和字节预算，包含正在执行的请求，不只是等待队列。预算按请求编码长度、固定描述符开销和预计响应数据计费，读取预留结果及网络副本的空间；它不是整个进程 RSS 上限，bRPC 解析/发送内存和 FileReplica 缓存另计。满额立即返回 `UNAVAILABLE`，不会调用底层写入，FServer 不会自行重试。`MetaService::io_stats()` 提供在途请求、在途预算、拒绝次数，以及合并写次数 `group_commits`、参与请求数 `grouped_requests`、排序等待数 `ordered_waiting` 的汇总快照。

网络分发线程通过 `--rpc-workers=8` 单独配置（4～256），与需要等待磁盘的 I/O 线程数分开。默认情况下，RpcReplica 为固定 OS owner 选择 8 个命名长连接组之一；同一 endpoint 最多使用这 8 组 FHA 连接，避免所有并发请求共用一条连接，也没有每次 RPC 借还连接池的互斥开销。owner 数量超过 8 时共享连接组，组内仍支持并发 RPC。连接组只影响传输，不改变副本身份、PG epoch、CAS 或重试规则。

SDK 可在创建通道时传入 `RpcReplicaOptions{.connection_lanes = 16}`，范围 1～64，旧构造接口和默认 8 组保持兼容。更多组会增加连接资源，也可能提高尾延迟；不同配置混用时，进程对同一 endpoint 最多使用 64 个 FHA 命名组。当前参数通过 C++ 构造接口指定，FMaster/FMeta 现有默认调用仍为 8 组。分段诊断工具及吞吐/尾延迟取舍见 [RPC 分段诊断](fha-latency-performance.md)。

Linux 的 MPSC 通知和睡眠登记共用一个原子状态，使用私有 futex 和单调时钟绝对超时。除上述主动轮询外，睡眠前最多做 12 次短暂停顿、两次 `sched_yield`，让已经可运行的生产者完成交接；不进行无限轮询。其他平台保留标准库信号量。

读取未命中缓存时，单次使用最多 64 KiB 的局部缓冲，合并相邻帧头、数据、帧尾的 pread；跨越多个帧或缓冲区仍验证完整相交帧的校验和。CRC32C 使用 bRPC/butil 的平台优化实现，磁盘格式和增量 CRC 语义不变，旧格式 golden 测试逐字节验证。每个 FD 缓存槽额外保留至多 4 KiB 已验证的小范围数据，64 桶 × 4 槽共固定 1 MiB；每次访问仍检查文件 inode、长度、mtime、ctime，重新加载时清空缓存。追加后的长度和 sealed 状态始终从最新描述符返回，缓存只复用未改变的前缀。内存预算与实测见 [RPC 恢复与性能验证](fha-rpc-recovery-performance.md)。

RPC 超时不取消已经接收的条件写，结果可能稍后持久化；仍由 FHA 的 quorum/CAS 语义处理不确定结果。关闭时必须先 `Server::Stop/Join`，在网络调度器仍可运行时完成已接收请求，再析构服务、join I/O 线程。操作的临时缓冲区由 I/O 线程创建并在原线程销毁，同一线程复制到框架响应；不会将存储线程申请的字符串直接移交网络线程释放。后台 Chunk I/O 已回到固定 owner；共享缓存最终析构与普通 Chunk 数据面的内存归属差距仍见 `thread-memory.md`。

PaxosRoot 使用递增轮次和带随机启动身份的 proposer 构成 ballot，以单副本读状态、条件追加实现 promise/accept。普通 slot 选定 Manifest ID；最后一个 slot 也可以选定指向新 Root 的终止转移记录。阶段推进要求三个不同固定副本的有效确认；Prepare 恢复最高 accepted 值，不能用新的 Manifest 覆盖已选定的值。成功后追加 chosen 协议标记，稳定状态的恢复不反复写入所有历史 slot；丢失标记时仍按 Paxos 恢复。

Prepare 新写入 type=4 状态摘要，外层 ballot 是新承诺，payload 携带本 slot 已接受值及 ballot、该副本已知的最高 Chosen Manifest（或终止记录）及其确认位图。旧 type=1 Prepare 仍可读取。摘要没有取代完整历史恢复，不能据此截掉其他 slot 的承诺和未决值；旧版本 reader 不识别新类型，启用前需升级所有 FHA 进程。

每个副本单独固定本轮的追加位置：读取共识状态时同时取得逻辑长度 `Lᵢ`，
以 `offset=Lᵢ` 条件写入 Prepare；它的实际编码长度为 `Pᵢ`。收到成功确认后，
保存 `accept_offsetᵢ=Lᵢ+Pᵢ`，Accept 直接使用这个位置，不再读长度。
例如逻辑长度 1000、Prepare 长度 120，Accept 从 1120 开始，不额外加 1。
长度不包含 FileReplica 物理文件头或外层持久化帧。不同副本的历史及 Prepare
摘要可能不同，因此 `Lᵢ` 和 `Pᵢ` 都不能用一个全局值代替。

只有本轮 Prepare 已确认的副本才发送 Accept。中途插入了更高承诺、Chosen
标记或转移记录，固定 offset 的 CAS 就会失败；该副本本轮不计票。如果剩余
确认不足 quorum，重新读取状态并开始新 ballot 的 Prepare，不能在原 ballot
下只刷新尾部后继续 Accept。Prepare/Accept 丢回复仍按结果不确定处理，后续
Prepare 必须保留最高已接受值。读取状态已经带回长度，无须另外发送 Stat RPC。

正常日志追加不修改 PaxosChunk。网络失败可能造成操作结果不确定；后续恢复允许保留完整但未收到成功回复的尾部，不允许丢失已确认的数据。调用方不能把超时解释成“肯定没有写入”。

## 复制 KV 接口

业务通过 `src/kv/replicated_kv.hpp` 中的 `chunkstore::kv::DB` 访问复制 KV。一个业务 Shard 下接一个 DB，DB 下接一个 FHA 实例；`meta::Shard` 接收 `kv::DB&`，用 `Get/Scan/WriteBatch/Write` 操作目录，不构造 FHA command 或直接调用 `Instance::propose()`。FMaster 拓扑模块也使用 KV，其下有独立的 FHA 实例。

```text
业务 Shard（meta::Shard）
  └── KV（kv::DB）
        └── FHA（fha::Instance）
              ├── LOG（ShardJournal / Manifest / checkpoint）
              └── FSM（KvFsm）
```

| C++ 接口 | 行为 |
|---|---|
| `Put(key, value)` | 写入或覆盖，成功返回 LSN |
| `Delete(key)` | 删除；key 不存在也可成功，并提交一个 LSN |
| `Write(batch)` | 原子提交一个非空 WriteBatch，整批一个 LSN |
| `Get(key, options={})` | 默认线性一致读；不存在返回 `std::nullopt`，空 value 与不存在区分 |
| `Scan(prefix, after, limit, options={})` | 按字节序扫描前缀，游标排他；每页最多 4096 项 |
| `CheckReadLease()` | 本地检查 leader、有效读 Lease 和 FSM 已追平，返回 `(config_epoch, slot)` |
| `ValidateReadLease(term)` | 读后再次检查 leader、有效 Lease、FSM 已追平及 term 不变 |
| `ReadBarrier()` | 兼容旧调用名，只做 `CheckReadLease()`，不发 RPC、不写日志 |
| `CheckpointAsync()` / `Checkpoint()` | 持久保存当前 FSM 及精确 applied LSN；需要 leader，后者为同步封装 |
| `GetState()` | 查询本地角色和 applied LSN，仅用于诊断 |

```cpp
namespace kv = chunkstore::kv;
// shard 必须绑定 KvFsm；选主、追尾由 FHA ControlService 调度。
// DB、WriteBatch 以及返回值均在 shard 的固定 OS owner 线程使用和释放。
kv::DB db(shard);
const auto first_lsn = db.Put("key", "value");
const auto value = db.Get("key");  // 默认读前、读后检查 leader/Lease/term；读取不发存储 RPC。

kv::WriteBatch batch;
batch.Put("blob/123", blob_metadata);
batch.Put("chunk/123/0", chunk_id);
batch.Delete("obsolete/key");
const auto batch_lsn = db.Write(batch);

const auto stale = db.Get("key", {kv::ReadConsistency::Local});
const auto rows = db.Scan("blob/", std::nullopt, 100);
db.Checkpoint();
```

WriteBatch 支持 `Put/Delete/Clear/Count/Empty/Contains`，同一 key 多次出现时按顺序执行、最后一次操作生效。最多 4096 个操作，命令必须装入配置的 LogChunk；空批次拒绝提交。Put/Delete 混合批次在申请全部替换内存后才修改 live KV，内存分配失败不能先删除旧 key。Delete 在 FSM 中删除记录，尚不回收历史日志文件。

所有写入固定要求 3/5 日志持久化与本机 FSM apply，未提供关闭同步或 WAL 的选项。KV 层不自动重试，也不提供通用 request_id 去重；超时可能已经持久化，FMaster 的 Blob 去重记录仍由业务层与分配结果一起放进 WriteBatch。返回值和错误沿用项目 C++ 风格：写入返回 LSN，读取返回 optional/vector，错误抛 `kv::Conflict/Unavailable/Corrupt` 等异常，非法参数抛 `std::invalid_argument`。

默认 `ReadOptions` 使用 `Linearizable`：KV Get/Scan 先检查 leader、有效读 Lease 并保存 term，读取 FSM 后再次检查角色、Lease 和 term，全部通过才返回。Blob 元数据查询只在读取 FSM 前检查 leader 和 Lease。两条路径均为本地检查，不再为每条查询写心跳。显式 `Local` / `allow_stale` 保留 follower 陈旧读；刚启动尚未恢复或 apply 失败时 Local 也不可读。Scan 每页独立检查，不提供跨页快照。完整协议、时钟条件和升级边界见 [读 Lease](fha-read-lease.md)。

这是类似 RocksDB 常用操作的 C++ 封装，没有依赖 RocksDB，也没有实现其 ABI、线程安全共享 DB、Column Family、事务、MVCC Iterator 或内存读快照。DB 借用 FHA Instance，后者必须活得更久；上层 ShardService 按 `Instance → DB → meta::Shard` 创建、反序销毁，均在同一个固定 OS 线程上。跨 shard 原子写和 KV 层的自动 leader 重定向尚未提供；业务异步入口与同步等待适配器见 [异步接口](async-data-path.md)，checkpoint 已支持分段写入，恢复仍需与快照大小成比例的内存，见 [性能与回收](fha-performance.md)。

普通 Put 和不同 key 的纯 Put 批次继续生成原有 `FKS1` Set/Batch Set 格式；Delete 或含重复 key 的批次使用新增 opcode 3，附每项 Put/Delete 类型。新程序兼容旧日志与快照；首次使用这些新操作前须升级承载该 shard 的全部 FMaster，旧程序不能解析 opcode 3。KV 层负责编码，业务无需了解字节格式。

## 用户操作与 FHA 内部操作

所有记录继续使用 `FJM1 | operation:u8 | payload_length:u32 | payload | CRC32`。外层类型由公开的 `JournalOperation` 定义；用户命令里的 `FKS1` Put/Delete/Batch 属于 KV 自己的类型空间，FHA 不解释它们。

| 位置 | 类型 | 内容 |
|---|---|---|
| Log | UserCommandV2=23 | 日志 LSN、commit_lsn、业务 apply_lsn、commit_apply_lsn、command |
| Log | HeartbeatV2=24 | 相同四个 LSN 字段，无 command；日志 LSN 递增，业务 LSN 不变 |
| Manifest | Control=18 / ControlCommitted=19 | 控制命令及其提交证明 |
| Manifest | CheckpointDigest=20 | checkpoint 命令 ID、快照长度和 CRC32C |

旧 UserCommand=4、Heartbeat=6 保留读取兼容；新格式的字段定义见 [流水写协议](fha-pipeline.md)。

Checkpoint、StepDown、TransferLeader、ChangeMember 统一走 Manifest。Checkpoint 带 `at_lsn=N`，主备在 apply(N) 后、apply(N+1) 前各自生成本地快照；其他三种不带 LSN，确认后立即处理。只有 leader 发布共享快照。命令意图不等于快照完成，必须发布完整 CheckpointSet 才能回收旧 WAL。

`StepDown` 先撤销本地主写，再发布终止意图，失败或丢回复也保持退主。指定接班节点使用 `TransferLeader` RPC / CLI，目标 follower 发现 Manifest 意图后执行正常选主和 Lease 排空流程。FMaster 调度器采用这条链路。

新 Manifest 使用 HeaderV6，包含显式日志提交水位，见 [流水写与单副本追尾](fha-pipeline.md)；旧 Log 控制记录保留读取兼容；升级边界、编码、执行队列、幂等恢复和本地快照目录见 [Manifest 控制命令](fha-manifest-controls.md)。业务 LSN 只在用户命令上增加，不因内部控制出现 FSM LSN 空洞。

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

用户日志未取得多数派确认时，当前 leader 先封存旧块并持久化边界，在新 LogChunk 按原 LSN 重写未确认批次；切换或重写仍失败才停止主节点服务。成功前不执行 apply，具体边界见 [流水写与单副本追尾](fha-pipeline.md)。日志已经持久化但 apply 失败时，也不返回成功；该 FSM 暂停读取和提交，恢复后才能继续。自定义 FSM 的 apply 必须保证失败不改变状态。超时、断连或 apply 失败的操作可能已进入持久化历史并在接管后生效。通用 `Propose` 没有请求 ID 去重，重复 Set 同一值也可能覆盖其间的其他写入；Blob 分配接口另提供下述持久化 `request_id` 去重。

follower 定时读取已选定 Manifest 及其日志，只应用多数派确认的完整连续记录。单个副本提前写入的尾部不能直接进入 follower FSM。日志滚动时继续读取前后 LogChunk；有 checkpoint 时恢复其覆盖的状态，再应用后续日志。已应用的 LSN 不重复执行，较旧的观察结果或 checkpoint 不会使本地状态回退。此过程不写日志、不封存 Chunk，也不会发起 Prepare/Accept；选主另走接管流程。

“多数派确认”可以由三个副本上相同的完整记录直接证明，也可以由随后发布的心跳携带的 LSN、checkpoint 引用或下一个 LogChunk 的起始 LSN 证明：协议仅在此前的日志追加成功后才允许发布这些记录。追尾仍要求至少三个副本响应并校验它们的前缀相容，因此两个投票节点失联、可读副本集合变化时，不必要求所有旧日志再次同时出现在当前三个可读副本上。没有确认依据的少数派尾部保持未应用。

`LocalGet(shard, key)` 返回本地 FSM 的 `found`、`value` 和 `last_applied`，leader 和 follower 均可调用。它允许陈旧结果，不提供线性一致性；刚启动尚未完成恢复或 FSM apply 失败时返回不可用。`status` 中的 `last_applied` 是已完成 apply 的位置，`leader` 和剩余检测窗口均不能作为强一致读取凭证。

`Snapshot(shard)` 只允许 leader 调用，先封存旧 Log，将精确 `last_applied` 写成 Manifest 控制命令，再发布新 LogRef；主备在同一 LSN 生成快照，leader 写入 CheckpointChunk 并发布完整引用。快照不增加业务 LSN。重启和选主先恢复 checkpoint、重放后续日志，完成 FSM 恢复后才允许 leader 提交。

C++ 接口在 `src/fha/fha_fsm.hpp` 与 `src/fha/fha_instance.hpp`：

```cpp
// 在 shard 的固定 OS 工作线程上创建并使用。
auto fsm = std::make_unique<chunkstore::fha::KvFsm>();
chunkstore::fha::Instance instance(replicas, root_id, node_id, capacity, std::move(fsm));
// 首次建集群先显式 bootstrap；已有 root 不重复初始化。
instance.campaign();
const auto lsn = instance.propose(chunkstore::fha::encode_set("key", "value"));
const auto batch_lsn = instance.propose(chunkstore::fha::encode_set_batch(
    {{"blob/123", "metadata"}, {"chunk/123/0", "chunk-id"}}));
const auto value = instance.get("key"); // 本地读，不建立读取屏障。
instance.snapshot();
// follower 所在线程周期调用 instance.catch_up()。
```

业务可实现 `Fsm::validate(command)`、`apply(lsn, command)`、`snapshot()`、`restore(lsn, snapshot)` 和 `last_applied()`，并交给 `fha::Instance`。`restore(0, {})` 代表恢复初始空状态。内置 `KvFsm` 将完整 key 哈希到 64 个独立有序内存 map，桶哈希与业务 shard 路由哈希独立；同一 owner 管理全部桶，apply 要求连续 LSN；最近一次相同 LSN、相同命令的重复应用可以接受，跳号或内容不同则拒绝。跨桶 WriteBatch 保持原子性；Scan 和快照归并各桶，保持全局字节序和原有 FKV1 格式，快照完整校验后才整体替换 KV。FSM 和日志对象在同一个固定 OS 线程创建、调用和销毁，控制层借用 RPC 参数，在该线程编码命令和释放临时结果。

旧的任意字节 `Append`/`Checkpoint` 仅在显式配置 `kv_fsm: false` 时可用，此时恢复结果由调用方处理。默认 KV 模式拒绝这两个接口，必须使用 `Propose`/`Snapshot`。同一 shard 的所有 FMaster 必须一致设置；已有任意字节日志不能直接切换成 KV 模式，没有自动数据迁移功能。

## 业务 Shard 的 Blob 目录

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

`GetBlob` 和 `ListBlobChunks` 默认在读 FSM 前检查 leader 和有效读 Lease。`LocateChunk` 也执行同样检查，并要求 ID 在 Blob 清单中真实登记。两种 Blob 查询可用 `allow_stale=true`（CLI 为 `--stale`）读取本地 follower 状态，返回 `applied_lsn` 和本地角色；刚启动未恢复完成时仍不可读。分页每次建立各自的读取点，不提供跨多页快照。通用 `LocalGet`/`fha_cli get` 仍始终是本地读。

本地 `spaces.pb` 一旦启用 Blob 目录，就用 `FSPACE05`（同时复制配置时为 `FSPACE06`）持久保存 FHA 所有权标记，阻止以后重启改走旧分配器而重复发号。已有旧式 `reserved_blob_sequence > 0` 的目录不能直接启用 FHA：旧记录没有准确的逐 Blob/Chunk 历史，需要显式迁移，本版没有迁移工具。未启用 FHA 的新旧分配接口保持原行为，新 Blob 查询接口则要求 FHA。

Blob 保存创建时的 Space 身份和规格，续分配/定位发现内存投影不一致会拒绝。默认模式通过下述配置复制恢复主备视图，不需要分别手工创建 Space。当前 FHA 模式仍禁止所有 `pg-unbind`，待已有 Chunk 迁移和元数据协调协议具备后才能解除。

## 配置以 KV/FHA 为准，本地文件为备份

`kv_fsm: true` 时默认开启 `replicate_configuration: true`。`configuration_shard_id` 默认选择配置中最小的 shard ID，所有主备必须保持一致。该 shard 中保留的 `fmaster/configuration` key 保存一个 protobuf `ConfigurationSnapshot`，包含 FServer/磁盘配置、Space 规格、全局 PG 绑定/放置、故障起始时间、修复任务和进度。独立的 configuration revision 在每次持久变更时增长；某次修复进度变更即使不改变公开 Space revision，也参与 CAS，不能被过期快照覆盖。

配置修改、Space 创建/绑定和修复状态推进都走同一提交顺序：校验并准备候选状态 → 配置 shard owner 核对 expected revision → KV.Put/FHA 多数派持久化并 apply → 原子替换本地 `configuration.pb` → 发布本地内存投影。备份包含格式版本、长度、CRC32C 和完整快照；替换使用临时文件、文件 fsync、rename、目录 fsync。Topology 与 SpaceCatalog 一起发布，避免两份文件只成功一份。`topology.pb` 和 `spaces.pb` 不再逐次更新；后者保留 `FSPACE06` 所有权标记，旧程序必须拒绝加载。

配置命令需要发往 **configuration shard 的 leader**，它可能与某个 Blob shard 的 leader 不在同一台 FMaster。没有自动转发。配置 follower 从已提交的 KV 追尾重建内存并刷新本地备份；`list`、`spaces`、`pgs` 等查询读取本地投影，允许落后，不提供跨 shard 的线性一致快照。Blob 的读 Lease 针对 Blob shard，不会升级本地拓扑查询的一致性。FServer 的 PG fencing 仍承担数据路径的旧拓扑隔离。

重启后先读备份，但在 FHA 确认或补齐前不提供配置服务。FHA 不可用时不会切到本地文件独立写。FHA 提交失败或结果不确定时，内存/备份不提前推进，等待从已提交 KV 刷新；如果 FHA 已提交但本地备份落盘失败，该节点停止配置服务，需要重启后从 FHA 恢复更新。单个备份损坏会拒绝加载，可在保留故障文件后使用新目录重新加入；不能把损坏或缺失的备份解释为“创建一个空集群”。

首次启用时，只有尚无已提交配置的 leader 可以把本地启动配置导入 FHA。建议先启动并完成首个 FMaster 的 bootstrap/选主和配置导入，再启动空目录的备节点；若首次同时启动多台，启动配置应一致。已有权威 KV 时，备节点不需要 `--config`，空目录也能重建完整拓扑、Space 和 PG。已有有效配置备份不能反向初始化一个空 FHA；只有迁移时的 revision=0 初始种子允许首次导入。已有旧式 Blob 预留仍须显式迁移。

心跳容量、在线状态保持本地瞬时数据，不把每次心跳写进 FHA。配置 leader 的修复调度器汇总持续故障时间，随后通过 KV 提交修复阶段、游标和统计；follower 不执行修复任务。接管后保留持久故障时间，但需要重新探测 FServer 才调度。Store 使用能跨 bthread 调度的锁；FHA owner 对 Store 采用 try-lock，避免配置请求持锁等待 owner 时反向死锁。发生这种竞争时 Blob 规划可返回 CONFLICT，调用方重试原请求。

`replicate_configuration: false` 仅保留旧模式/基础 FHA 测试用途；进入 `FSPACE06` 模式后关闭它不能恢复独立本地配置服务。这一版按完整配置快照写一个 KV value，仍受配置的 metadata Chunk 容量、单条 8 MiB 编码上限约束，不支持无限增长的 PG override/修复历史。Checkpoint 已支持分段；配置本身仍需要拆分 KV key 才能突破单条命令限制。

## 日志心跳与自动选主

主节点在固定 shard 工作线程上检查续约；默认最近 **100 ms** 没有成功用户日志写时，才向当前 LogChunk 追加心跳，仍要求 3/5 持久化确认。重复心跳抑制从确认时间计算，读 Lease 仍从发送时间计算。心跳是独立类型的完整记录，会增加日志 LSN，不增加业务 apply_lsn，重放时不交给用户 FSM。正常路径只发送新记录及其期望 offset；不修改 PaxosChunk，不需要重新读取整块日志。心跳失败则停止本轮主节点服务。

单个存储位置失败不会让后续心跳反复选主。每个普通元数据 Chunk 独立保存本地可写位置集合；失败或丢回复的位置不再参与该 Chunk 的后续追加，只有新 Chunk 才重新尝试配置中的全部位置。集合缩小不会降低 quorum：剩余两份确认仍然失败且不 apply。新 leader 创建新的 Manifest/Log，不恢复旧 Chunk 的本地追加状态。

RPC 传输失败后，端点有 1 秒的本地冷却，避免对离线节点重复等待超时。Paxos 读取如果已有 quorum，不绕过冷却；如果不足 quorum，只对被本地冷却拦截的位置各做一次并发的新读取，沿用原 RPC 超时。真正失败的 RPC 不在本轮重复发送，缺失的历史不自动创建，损坏的历史仍报错。探测仍需三个不同投票位置的真实响应，并校验原有成员身份与证书；迁移后旧 Root 的封存验证和正文读取使用同一份已固定的 endpoint/epoch。

LogChunk 的轮换目标为 `min(4 MiB, 配置容量)`，计入 FJM1 帧头、LSN、载荷与校验和。下一条完整记录将越过目标时先封存旧日志的 quorum，再发布新 LogRef、写新日志，不拆分 entry。为兼容既有请求上限，单条超过 4 MiB 但不超过配置容量的记录单独占一块，下一次追加再轮换。Manifest 容量接近轮换水位时才需要新世代，并预留 LogRef/CheckpointRef 的空间；FSM Checkpoint 使用分段封存和整组引用发布，见 [性能与回收](fha-performance.md)。

follower 默认每隔 100 ms 只读追尾并 apply，然后观察已选定 Manifest、当前 LogChunk 的 ID 和长度来更新进度。KV 模式的 V5/V6 LogChunk 每轮只读一个副本的增量正文，保留待 apply 后缀，按显式 commit_lsn 释放已提交前缀。Manifest/Root 仍校验 quorum。旧的任意字节模式只观察长度，使用 `Read(head_only=true)` RPC，返回容量、封存状态和逻辑长度；存储端已有 FD、长度和定位索引缓存，冷加载仍校验文件。

只有多数派可确认的进度增长才更新本地计时器：

```text
progress = (root slot, LogChunk 序号, 已证明提交的前缀长度)
```

V5/V6 按显式提交水位计算前缀，旧格式仍读取 quorum；单个副本的未提交尾部不续租。日志滚动由 LogChunk 序号递增体现，不能仅比较字节长度。重复、倒退、查询失败或未决 root 的回复不续租。新任期尚未激活时，已认证的新 root 可以提供一次等待窗口，复制日志的多数派进度继续增长时也可续期。KV 模式此时只观察存活进度，不 apply、不将 FSM 标为可用；确认激活后才能应用数据。缺少 quorum、数据损坏以及 apply 失败不会走这条待激活路径。

默认连续 **1 s** 没有新进度，follower 加少量随机退避后发起选举；每次仍创建并持久化新的 Manifest 后才能竞争 root。失败的选举有退避，不忙循环。尚未 bootstrap 的 root 不会自动创建。新主继续完成旧 Manifest/日志的多数派封存和恢复；仅选定新 root 还不能立即服务。

上述 `ProgressLease` 是 follower 的故障检测窗口，不授权读。独立的 `LeaderLease` 只在日志 quorum 持久化后授予 leader 本地强读权限，默认协议窗口 500 ms；leader 失效或窗口过期后拒绝强读。新候选封存前驱后还须等待 1 s 排空旧读 Lease，才能服务。检测超时可能误判，安全性依赖 Paxos、封存以及读 Lease 的时钟约束。1 s 检测阈值不是接管完成时间上限。维护任务执行完成后等待配置间隔，慢 I/O 会拉长实际心跳周期；慢到耗尽读 Lease 时不会降级返回旧数据。

自动模式默认普通存储 RPC 超时 100 ms，并要求它不超过选举超时的十分之一，避免少数故障节点反复消耗整个检测窗口。一次激活开始时探测可用副本，前驱恢复、checkpoint 和日志复制、Activation/Ready 发布沿用本次可用集合，法定票数仍固定为 3，避免每复制一条记录都重复等待同一故障节点。这个探测集合只用于固定物理布局；动态 PG 路由按每个 Chunk 独立访问五个位置，避免把某个 PG 的故障位置套用到其他 PG。当前 Chunk 的失败位置仍持续排除，新 Chunk 才重新尝试配置中的五个位置。

`status` 输出观察到的任期、日志序号/长度、无进度时间、剩余检测窗口、最后错误、自动选举计数，以及 `fsm_enabled`、`last_applied`。主节点成功写心跳后直接用本地缓存的已确认尾部更新这些指标。follower 在上述待激活场景可以只观察进度，其余追尾错误及 apply 失败不会据此续期。

## 初始化、接管和持久化顺序

首次部署的 seed root 必须显式 `bootstrap`，要求五个节点可访问，且各自的 root 不存在或为空。已有历史则拒绝 bootstrap。ChangeMember 使用独立的目标准备流程：先在新配置中确认至少三个有持久化创建保护的 Root 文件，再写旧 Manifest 意图、选定旧 Root 终止记录，最后在新 Root 选定 Manifest。普通竞选和读取不会自动重建丢失的投票历史；失去本地历史的节点不能作为空白投票副本重新加入。单个根文件丢失或成员替换使用 ChangeMember，不能直接重建旧根。新建 Paxos 根持久化 `.paxos` 创建保护文件，根丢失后普通 Create、bootstrap 和 journal repair 均不能将其补成空白投票者。整盘丢失时不能将空盘直接复用为旧成员身份。

竞选者先生成唯一 Manifest ID，在多数派写入包含前驱 Manifest 的头部，再通过 Paxos 竞争新的 root slot。只有自己的 Manifest 被选中才激活：

1. 在多数派封存旧 Manifest，获取相容的最长完整记录前缀。
2. 封存该前缀引用的日志和 checkpoint，恢复 checkpoint 及其后的连续日志。
3. 沿前驱链处理“已发布 root、尚未完成激活就崩溃”的任期。
4. 将恢复得到的 checkpoint 和日志后缀复制到新任期的多数派 Chunk，再依次写入 `Activation(last_lsn)` 和 `Ready(last_lsn)`。每一步均要求多数派成功后才能进入下一步。`Ready` 表明此前的 Activation 已经取得多数派确认。
5. 存在前驱时，封存完成后保守等待 1 s，期间继续写候选日志心跳，但不对外服务，确保旧主的 500 ms 读 Lease 已过期。
6. 确认接管未被更新任期取代，恢复 FSM 并应用全部后缀，再写一次 quorum 心跳建立本任期读 Lease，随后发布 leader；任意字节模式返回恢复结果给调用方。首次空 Root 无前驱，省去第 5 步。

旧主在封存多数派形成之前确认的追加，会包含在新主恢复的数据中；封存后旧主无法再取得追加多数派。新的候选若被后续接管者封存，也不能继续激活写入。

新 Manifest 的头部保留前驱 ID，完成激活后，恢复只使用当前任期复制好的 checkpoint 和日志，不再递归重读前驱历史。这固定了接管时选定的日志边界，避免旧任期隐藏在少数副本上的未确认尾部后来重新出现、改变已经应用的历史。若候选在写出 Activation 前崩溃，接管者忽略未完成的复制，继续恢复前驱；follower 必须看到多数派 Activation 或带确认含义的 Ready，才应用新任期的数据。旧格式 Manifest 可以在接管时恢复并转换为新任期，但不能直接作为新 FSM 的实时追尾格式。

Checkpoint 的分块发送、本地批次落盘、并发限制和独立 RPC 预算见 [Checkpoint I/O](checkpoint-io.md)。

checkpoint 数据先在多数派持久化并封存，再向 Manifest 发布引用。其 LSN 等于开始切换 KV 代际时已应用的日志尾部；后台上传期间允许继续提交后续 LSN。日志满时滚动新 Chunk；引用必须先于其中的数据写入。

`status.leader` 只是本地角色观察，`lease_remaining_ms` 仍表示进度检测窗口，都不能替代读授权。`LocalGet` 明确提供允许陈旧结果的本地读取；Blob 默认查询使用 `LeaderLease`，不使用 follower 的剩余检测时间授权读取。续约失败或 apply 失败立即撤销授权；仅仅时间到期会拒绝读，但不必立即把诊断角色改为 follower。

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
checkpoint_rpc_timeout_ms: 500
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

# 在配置 shard 的主节点创建 logs 一次，等待备节点投影追上；这里 shard 1 在 master-a 上为主。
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

- 每个 Root 固定五个投票副本，正常提交与接管需三个；通过终止转移记录切换到新的五成员 Root。变更需至少三个保留且未被排除的旧成员确认；新配置准备与启用需三个有创建保护的副本，首次部署 bootstrap 仍需五个。变更计票按成员身份映射，follower 重试不会主动竞选。
- 每个 metadata Chunk 最大 8 MiB；Log 滚动，Manifest 接近容量时切换世代，PaxosRoot 与 Manifest 历史仍没有压缩。
- FSM Checkpoint 流式写入最多 4096 段，KvFsm 使用流式恢复；在线快照采用两代 64 桶内存有序表与删除墓碑，仍受总内存容量上限约束。
- 未完成激活的前驱链最多 64 层；已完成快照覆盖的日志、旧快照和已物化前驱的数据可回收。协议 Manifest/Root、回收标记及未引用的失败候选 Manifest 仍保留。
- Blob 序号、清单和游标已随 FHA 自动选主恢复；没有业务 SDK 主节点重定向或在线桶布局变更；投票成员可通过 ChangeMember RPC/CLI 显式变更。
- FileReplica 已缓存 FD/尾部，Journal 并行提交 quorum，follower 增量追尾，业务写合并心跳。仍存在存储互斥锁、串行控制 RPC，未实现跨 RPC propose 合并或无锁 KV。
- 请求去重默认保留 24 小时并复制清理。配置、修复历史和业务 Chunk 清单仍消耗 KV 容量，分段 Checkpoint 不能让内存状态机容量无限增长。详细参数与回收安全顺序见 [性能与回收](fha-performance.md)。

测试包含持久化 CAS、重复/冲突写、封存、截断尾部、CRC 损坏、Paxos 并发竞选及丢回复、显式 bootstrap、Manifest 发布顺序、接管过程中再次接管、checkpoint 重放、旧主隔离和恢复后续写。

`fha_fsm` 与 `fha_fsm_shard` 覆盖 Set 编码、二进制 KV、覆盖、LSN 连续性、快照校验、写日志后 apply 的顺序、失败后的隔离、待激活时不提前应用，以及 follower 追尾恢复。`fha_fsm_onebox` 启动五个实际 FServer 和两个实际 FMaster，验证 `set/get/snapshot`、follower apply、主备切换和进程重启后 KV 恢复；还会 SIGSTOP 两个 FServer，验证真实 RPC 超时下的追尾与接管稳定性。

`fmaster_blob_catalog` 覆盖原子清单、request_id 参数绑定、持久化续分配、PG 扩展后的批次重试、分页、读取屏障、布局/Space 一致性及不确定写恢复；`fmaster_blob_planner` 覆盖预规划和 `FSPACE05` 模式防护。`fmaster_blob_fha_onebox` 使用五个实际 FServer、两个实际 FMaster 和两个 shard，覆盖准确 ID 清单、主备切换、checkpoint/全进程重启、3/5 提交与 2/5 拒绝，以及失败请求在新 leader 上按原 ID 重试。

`fha_onebox` 测试启动五个实际 FServer 和两个实际 FMaster，验证主进程 SIGKILL、两个存储节点失联后的多数派提交、三个失联后的拒绝、全部进程重启后的日志恢复及独立 shard。运行：

`fha_lease_onebox` 使用相同规模的真实集群，验证空闲心跳、无业务 LSN 增长、只读追尾、日志滚动、主进程 SIGSTOP 后自动接管、SIGCONT 后旧主隔离，以及两个投票节点暂停造成真实 RPC 超时时的稳定性。

```sh
cmake --build build -j
ctest --test-dir build -R '^fha_' --output-on-failure
```

### metaspace PG 路由与恢复

普通 FHA Chunk 和旧 PaxosRoot 均通过当前 PG 路由访问。活动 Root 先 ChangeMember，终止 Root 归档后随 PG 迁移；启动通过 PG 新位置读取旧 Root 的转移链。完整协议、epoch 隔离、冷启动路由确认和故障测试见 [FHA PG 恢复](fha-pg-recovery.md)。

容量统计、提交前预算、大 Checkpoint 的 `restore_from` 流式恢复，以及 `recovery-status` / `gc` 命令见 [容量与恢复运维](capacity.md)。
