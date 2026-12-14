# FHA 日志、追尾和 Checkpoint

本轮修改保留固定 3/5 持久化确认和 owner 线程 apply。没有关闭 metadata 的 fsync，也没有把剩余可用副本数当成新的 quorum。

## 正常读写

- FileReplica 按 Chunk ID 划分 64 个内存桶，每桶缓存最多 4 个文件描述符（合计 256 个）、已验证逻辑尾部和每 64 KiB 的物理定位索引。正常 Append/Stat 不再扫描历史正文；冷缓存、启动恢复和历史 offset 重试仍验证文件记录。每次访问检查 inode、长度和修改时间，防止沿用被替换文件的缓存。RangeRead 验证读取帧的 CRC。Stat 不能代替磁盘巡检。
- FHA 将已排队请求聚合为最多 128 条的一批，最多 16 批同时向五个位置发送；固定三个成功且所有前批已提交后才能推进提交前缀。FServer 等待乱序 offset 的缺口，连续写入。Paxos Prepare/Accept 保留即时 CAS，见 [流水写与单副本追尾](fha-pipeline.md)。
- 异步请求、请求/响应对象、日志缓冲和队列节点由固定 FHA owner 创建和销毁；完成回调只发布完成标志并唤醒 owner，不执行 delete。销毁会 Join 剩余 RPC，避免回调访问失效内存。
- follower 保存已验证 Manifest 前缀及各 Log 的接收位置、已提交位置和待 apply 后缀。V5 日志正常只读一个副本，仅取新尾部，按显式 commit_lsn 提交；apply 失败、Manifest 变更和读取失败会重建游标。若读取过程中日志刚被 GC，下次追尾重新读取当前 Manifest 并恢复新快照。
- 近期成功的业务日志写代替重复心跳。默认从最近一次成功确认起 100 ms 内没有成功写才追加 Heartbeat。用户记录和心跳携带之前已完成 quorum 的 commit_lsn；批内后一个 LSN 不能证明前一个已经提交。读 Lease 仍从发出写请求时计时，不使用收到响应时刻延长窗口。

## Chunk ID 元数据分桶

FServer 的 FHA FileReplica 用完整 Chunk ID 的稳定哈希选择桶。桶哈希与 PG 放置哈希采用不同混合，避免同一个 PG 的 Chunk 只集中在少数桶。分桶仅改变内存组织，Chunk ID、文件路径、PG 映射和磁盘格式不变，重启直接扫描旧文件重建索引。

每桶独立持有递归互斥锁、Journal/Paxos 索引、回收标记和 FD/尾部缓存；桶之间按缓存行对齐。追加的 offset 检查、写入、fsync、发布长度在同一桶锁内完成。同一 Chunk 的 CAS 和幂等重试仍串行；不同桶可以并行读写，包括属于同一 PG 的 Chunk。哈希碰撞仍会串行，本方案不是无锁实现。

锁顺序为 PG 共享门闩 → 桶锁。普通操作持 PG 共享门闩，不互相串行化；`fence_pg` 获取该 PG 的独占门闩，等在途操作完整结束后持久化新状态。Fence 提前登记等待意图，阻止新操作持续进入造成饥饿；在途 callback 内的同 Chunk 嵌套调用复用共享门闩，仍能完成。`access`/`recovery_access` callback 必须同步执行，只能操作指定 Chunk 或查询其 PG，不能跨 Chunk 嵌套调用或升级为 fence。PG 目录首次打开由独立 `call_once` 保护。

Inventory 每次只持一个桶锁，按 ID 合并有界结果，保留分页排序。它不提供跨桶、跨页的全局瞬时快照；PG 修复仍依赖 fence 和后续核对。回收标记保存在各桶中；兼容原有磁盘 `retirements` 日志，其追加使用专用锁，普通 Append/Stat/Read 不获取此锁。后台删除按桶、PG、ID 维护游标，流量准入等待发生在桶锁之外。

持久化错误采用原子、不可清除的失败标记：任何失败都会阻止后续服务，直到重启恢复；另一个桶的成功写不能将它清掉。正常在途 fsync 不设置失败标记。每次追加仍完成 fsync 才确认。

分桶不是线程 owner 改造。FileReplica 容器节点和 FD 缓存仍可能由不同 RPC 线程更新、销毁，不能据此宣称满足全链路同线程申请/释放；相关范围见 [thread-memory.md](thread-memory.md)。

## FSM 按 key 分桶

每个 `KvFsm` 内部是 64 个独立的有序 map，不再由一棵大树保存全部 KV。完整二进制 key 经 FNV-1a、独立盐值和 64 位混合选择桶；空 key、NUL 和高位字节都参与计算。桶哈希与上层 Pool/Shard 的路由哈希分开，避免同一 shard 的 key 集中到少数桶。`KvFsm::bucket_count` 是内存布局常量，与拓扑配置的 `bucket_count`、PG 数量、业务 shard 数量没有对应关系。

Get/Put/Delete 只查一个桶。覆盖写直接用 `string_view` 查找，避免为已有 key 再分配副本；`size()` 使用提交时更新的总数，`bucket_sizes()` 可在 owner 线程查看每桶条目数。每桶仍是有序 map，点查询平均查找规模从 N 缩到 N/64，但需要计算 key 哈希。

所有桶仍由同一个固定 shard owner OS 线程创建、操作和销毁，读写路径没有新增 mutex；分桶不改变 FHA 的有序 apply；日志网络写可以流水并发，FSM 仍按连续提交前缀顺序执行。WriteBatch 先在临时桶中分配全部替换节点和重试命令，再通过无分配的节点转移、字符串 swap 和删除提交，最后推进 LSN；分配失败不会暴露部分桶的新状态。恢复同样先构造完整的临时桶集合，校验通过后整体交换，旧节点在同一个 owner 上释放。

Scan 对各桶执行 lower_bound/upper_bound，以最多 64 个栈上游标作胜者树归并（每行最多更新 6 级比较），保留全局字节序、排他游标、prefix、字节预算和 has_more；不会为了排序再构造全量大 map。Snapshot 复用归并游标流式输出，继续使用原有全局有序 `FKV1` 字节格式和 CRC，旧快照可直接恢复，重放时重新分桶。恢复检查全局顺序而非仅检查桶内顺序，防止接受跨桶乱序或重复 key。分桶会增加有序 Scan 的归并成本；它仍是内存引擎，尚未变成落盘 LSM。

## 分段 Checkpoint 与发布

`Fsm::snapshot_to(sink)` 提供流式输出，KvFsm 每次最多输出 64 KiB。每段不超过 `min(4 MiB, Chunk capacity)`（含记录开销），最多 4096 段；不再受单个 8 MiB Chunk 的总快照上限限制。每段仍使用原有 Checkpoint 帧及 CRC。

每段按 128 KiB 连续追加发送，使用进程级有界并发与字节调度；本地快照每 512 KiB 同步。普通日志和心跳预算不变，快照数据使用独立预算，详见 [Checkpoint I/O 调度](checkpoint-io.md)。

发布顺序：公布最终 commit_lsn → 封存旧 Log → Manifest Checkpoint 控制命令及提交 marker → 新建从 `checkpoint_lsn + 1` 开始的 Log → StagingRef 预登记各段 ID → 各段写入并封存 quorum → CheckpointDigest → CheckpointSet 发布完整段列表、长度和 LSN。主备各自在指定 LSN 生成本地快照并比较摘要，见 [Manifest 控制命令](fha-manifest-controls.md)。最后的引用达到 quorum 后，旧日志和旧快照才能进入回收。后台分段写失败保留当前 FSM 与 WAL，允许后续重试快照；Manifest 不确定写失败仍停止本世代服务。后继从已提交日志或完整快照恢复，未发布的分段不会被当成快照。StagingRef 让后继能够回收中途失败的快照段。

新操作号：CheckpointSet=15、BaseCheckpointSet=16、StagingRef=17。旧版本遇到新操作会拒绝解析；启用前应升级 FHA 读写端和 FServer/FMaster 的回收协议，不能将生成新格式的数据降级给旧版本读取。

序列化和分段之间检查续约时机，必要时写递增日志 LSN 的心跳（不增加业务 apply_lsn），不让纯 CPU 序列化持续占住 owner 而不续约。存储自身无法及时取得 quorum 时仍然不能保证读 Lease 可用。

KV 模式 Campaign 在恢复诊断载荷超过 8 MiB 时返回 `payload_omitted=true` 和 `checkpoint_bytes`，避免把整个大快照塞入一条 RPC；服务端仍完整 restore/apply 后才返回 leader。

FHA Config 的 `checkpoint_interval_ms` 默认 60000，0 禁用自动快照，其他值至少 1000。到期后仅在用户 LSN 有变化或累计日志超过半块水位时生成快照，避免空闲 shard 每分钟制造新文件。FMeta 使用 Topology.metadata 中同名参数，由 FConfigSync 传递；这两个参数应在首次部署布局时指定，目前沿用 MetadataLayout 身份校验，不支持在线修改已初始化的 FMeta 布局参数。FMaster 的独立 FHA 启动配置可在重启时调整。手工 Snapshot 仍可调用。KvFsm 通过两层 KV 在精确 LSN 切换，后台流式生成避免额外构造整份快照字符串；恢复使用流式解析并建立新 KV 表。旧代、墓碑与新代在快照期间并存，仍需预留内存容量。详见 [两层快照](checkpoint-io.md#两层-kv-与精确-lsn)。

## 日志回收与 PG 修复

每个 owner 的维护轮次最多处理一个历史 Chunk；不完整任务重试全部五个当前位置，避免 PG 迁移后沿用旧位置的确认。成功发布快照后回收覆盖 LSN 之前的 Log/Checkpoint；新世代 Ready 后，它拥有独立复制的基线，可以回收前驱世代的数据文件。Manifest 与 PaxosRoot 协议证明仍保留。后继从 Manifest 链重新发现待回收引用，无需独立持久化任务表。

FServer 先将 Chunk ID 和回收时刻追加到带 CRC 的 `retirements` 文件并 fsync，再把数据文件移动到 `.trash`。服务重启重放标记，并完成中断的移动。读写、Create 和修复安装均不能重新激活已回收 ID；PaxosRoot 有持久类型保护，禁止此路径回收。

Inventory 会暴露回收标记。普通 ChunkScrubber 遇到部分副本已回收时传播标记；PG 迁移也将标记同步给保留和替换位置，避免从落后副本复制回旧日志。正常 GC 遇到 PG fence 等待恢复完成，恢复操作必须携带匹配 token。

后台按有限批次扫描回收站，至少保留 24 小时后物理删除；FServer 将这部分删除量计入既有 Trash 限流队列。标记继续保留，防止旧副本复活：当前标记索引、Manifest/Root 历史和未被引用的失败候选 Manifest 尚无压缩/回收，不能声称所有元数据空间永久有界。

## request_id 去重

Blob 和 Pool KV 的默认去重有效期为 **24 小时**。首次提交结果、到期时间和按时间排序的索引作为同一 WriteBatch 进入 FHA；期限内相同请求返回原结果，不同请求使用同一 ID 报冲突。到期后同一 ID 可以作为新请求使用，业务自身的名称唯一性、游标等约束仍有效。

`dedup_retention_ms` 在 FHA Config 或 Topology.metadata 配置，默认 86400000，0 表示新记录永久保留。修改配置不追溯延长或缩短已经持久化的到期时间。旧版本没有到期字段的记录，在有界后台扫描发现后获得一整个配置保留期，再通过 FHA 发布到期信息。

维护每轮最多处理 64 个到期条目，通过 FHA Delete 批次删除结果和索引；follower 只 apply 复制的命令，不根据本机时钟独立删除。批次未提交时本机 FSM 不提前变化。到期使用系统时间；运维应保持节点时钟正常。只清理去重数据，不删除 Blob、Chunk 清单或用户 KV。单个用户 KV 批次最多 4090 次操作，为内部去重和布局字段预留编码空间。

## 验证

- `fha_storage_faults` 验证写满 4 MiB 的 1024 次 Append+Stat 没有历史 pread，同时保留每次 fsync；原有短写、同步失败和恢复测试保留。
- `fha_storage_concurrency` 用同步点控制实际 fsync，覆盖跨桶并行、同桶串行、PG fence 与嵌套调用、并发 CAS/重试、跨桶持久化失败保持、分页/回收/重启和缓存淘汰；同步点不是磁盘性能模拟。
- `fha_manifest` 覆盖两个慢副本不阻塞 quorum、单副本有序补写、队列上限及 owner 线程销毁。
- `fha_fsm` 新增桶分布、上层路由与桶哈希独立、碰撞/二进制 key、跨桶 Scan 参考模型、FKV1 字节兼容、跨桶 WriteBatch 和恢复的逐分配失败回滚测试；继续检查 owner 线程约束。
- `fha_fsm_shard` 检查空闲追尾无正文重传、单条增量、quorum 变化和游标重置。
- `fha_checkpoint_gc` 覆盖大于 8 MiB 的快照、回收后追尾/接管、发布失败、LSN 0、快照期间续约、回收标记重启与 24 小时边界。
- `named_space_kv` 覆盖去重到期、永久保留、旧记录迁移、主备切换和删除 quorum 失败。
- `metadata_pg_recovery` 使用真实进程检查 200 个 metaspace PG 迁移、崩溃恢复、旧 Root 重定位，并检查回收标记同步且旧 WAL 不复活。

`benchmarks/fha_storage_bench.cpp` 使用真实 FileReplica、保留 fsync，比较日志前 128 次与末 128 次 Append+Stat 延迟。该结果是运行环境内的单副本微基准，不是整套集群的吞吐承诺。

2026-12-03 在同一 Cloud 执行环境对本轮修改前后的实现各运行三次，取三次结果的中位数：

| 单副本 4 KiB Append＋Stat，fsync 开启 | 修改前 | 修改后 |
| --- | ---: | ---: |
| 日志前 128 次 P50 | 1.894 ms | 0.262 ms |
| 日志末 128 次 P50 | 23.193 ms | 0.325 ms |
| 整轮操作数/秒 | 76.4 | 2706.8 |

测试共追加 1024 次（4 MiB），重点观察追加成本随历史长度增长的变化。硬件、文件系统和负载会影响绝对数值；这里没有测量分布式提交或普通 Pool 的端到端吞吐。原始六轮结果保存在本次工作区验证产物 `storage-benchmark.json`。

## 分桶并发微基准（2026-12-03）

`fha_storage_concurrent_bench [threads] [operations/thread]`：每线程一个独立 Chunk，运行 256 次 4 KiB Append＋Stat，追加经过 epoch 检查且每次真实 fsync。使用 PG 目录布局，文件创建、重启扫描及清理不计入吞吐。与 `3193cfb` 的原始 FileReplica 在同一环境交替运行三轮，取各组吞吐的中位数；测量时没有同时运行 onebox。

| 并发线程 | 原全局锁（次/秒） | 64 桶（次/秒） | 比值 |
| --- | ---: | ---: | ---: |
| 1 | 3,697 | 3,562 | 0.96× |
| 4 | 3,700 | 8,579 | 2.32× |
| 8 | 2,971 | 10,507 | 3.54× |
| 16 | 2,813 | 11,484 | 4.08× |

8 线程使用的 8 个固定 ID 分布到 8 个桶，16 线程分布到 15 个桶。单线程本次中位数约低 3.7%；分桶主要消除并发请求等待其他 Chunk 落盘的时间，不能保证单线程收益。16 线程的增幅已明显放缓，继续扩桶不能线性提升磁盘同步能力。

结果仅代表本机单副本 FileReplica，不包含网络、3/5 quorum、FHA/FSM 或普通 Pool 的端到端延迟。原始 24 组数据位于本次工作区产物 `fha-metadata-buckets-20261203/concurrent-benchmark.json`。

## FSM 分桶微基准（2026-12-03）

`fha_fsm_bench 200000` 在同一个固定 owner 线程预装 20 万个 key，key 长 23 字节、初始 value 长 32 字节。分别测量 100 万次随机 Get、20 万次随机覆盖 Put、256 条/页的完整 prefix Scan、快照生成和恢复；命令编码和查询序列在计时前准备。每次操作仍执行真实 KvFsm 逻辑和校验，但不包含 FHA 日志、网络和 fsync。与分桶前的原始源码/头文件交替运行三轮，以下为各指标中位数。

| 指标 | 单 map | 64 桶 |
| --- | ---: | ---: |
| 随机 Get | 823,632 次/秒 | 836,705 次/秒 |
| 随机覆盖 Put | 612,217 次/秒 | 655,254 次/秒 |
| 全量有序 Scan | 2,060,420 条/秒 | 1,662,100 条/秒 |
| Snapshot | 83.2 ms | 156.7 ms |
| Restore | 161.1 ms | 179.8 ms |

64 个桶平均 3,125 条，最少 3,000、最多 3,255 条。该组 Get 约提高 1.6%，Put 约提高 7.0%；Scan 吞吐约下降 19.3%，Snapshot 耗时约增加 88.3%，Restore 耗时约增加 11.6%。这是局部数据结构变化，不能宣称整体读写、快照都提速。点操作缩小了搜索树；有序扫描/快照增加跨桶归并与访问开销，哈希和每桶树头也有成本。当前优先保留旧 FKV1 全局顺序和升级兼容性，没有另加全局有序索引，也没有更换磁盘快照格式。

原始六组数据位于本次工作区产物 `fha-fsm-buckets-20261203/fsm-benchmark.json`；新旧快照大小均为 10,195,973 字节，UT 另行校验 FKV1 完整字节兼容。数字受机器和负载影响，不能视为分布式 KV 吞吐承诺。
