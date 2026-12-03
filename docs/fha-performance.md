# FHA 日志、追尾和 Checkpoint

本轮修改保留固定 3/5 持久化确认和 owner 线程 apply。没有关闭 metadata 的 fsync，也没有把剩余可用副本数当成新的 quorum。

## 正常读写

- FileReplica 保存最多 128 个文件描述符、已验证逻辑尾部和每 64 KiB 的物理定位索引。正常 Append/Stat 不再扫描历史正文；冷缓存、启动恢复和历史 offset 重试仍验证文件记录。每次访问检查 inode、长度和修改时间，防止沿用被替换文件的缓存。RangeRead 验证读取帧的 CRC。Stat 不能代替磁盘巡检。
- Journal 同时向五个位置发起 bRPC 写，三个成功即可推进已提交长度。每个位置仅有一个在途写，后续按 offset 排队，最多 64 条；失败或长期落后的位置退出本 Chunk，下一 Chunk 重新尝试。Paxos Prepare/Accept 协议没有改变。
- 异步请求、请求/响应对象、日志缓冲和队列节点由固定 FHA owner 创建和销毁；完成回调只发布完成标志并唤醒 owner，不执行 delete。销毁会 Join 剩余 RPC，避免回调访问失效内存。
- follower 保存已验证 Manifest 前缀及各 Log 的 offset/LSN，仅取新尾部。未确认数据不推进游标；apply 失败、Manifest 变更和读取失败会重建游标。若读取过程中日志刚被 GC，下次追尾重新读取当前 Manifest 并恢复新快照。
- 近期成功的业务日志写代替重复心跳。默认 100 ms 内没有成功写才追加 Heartbeat。后一个 UserCommand 的 LSN 证明前一个用户命令已经提交，避免忙碌时缺少独立心跳而阻塞 follower apply。读 Lease 仍从发出写请求时计时，不使用收到响应时刻延长窗口。

## 分段 Checkpoint 与发布

`Fsm::snapshot_to(sink)` 提供流式输出，KvFsm 每次最多输出 64 KiB。每段不超过 `min(4 MiB, Chunk capacity)`（含记录开销），最多 4096 段；不再受单个 8 MiB Chunk 的总快照上限限制。每段仍使用原有 Checkpoint 帧及 CRC。

发布顺序：CheckpointBarrier → Manifest StagingRef 预登记每段 ID → 各段写入并封存 quorum → 新建从 `checkpoint_lsn + 1` 开始的 Log → 一条 CheckpointSet 发布完整段列表、长度和 LSN。最后的引用达到 quorum 后，旧日志和旧快照才能进入回收。中间失败会停止本世代服务；后继从已提交日志或完整快照恢复，未发布的分段不会被当成快照。StagingRef 让后继能够回收中途失败的快照段。

新操作号：CheckpointSet=15、BaseCheckpointSet=16、StagingRef=17。旧版本遇到新操作会拒绝解析；启用前应升级 FHA 读写端和 FServer/FMaster 的回收协议，不能将生成新格式的数据降级给旧版本读取。

序列化和分段之间检查续约时机，必要时写同一 LSN 的心跳，不让纯 CPU 序列化持续占住 owner 而不续约。存储自身无法及时取得 quorum 时仍然不能保证读 Lease 可用。

KV 模式 Campaign 在恢复诊断载荷超过 8 MiB 时返回 `payload_omitted=true` 和 `checkpoint_bytes`，避免把整个大快照塞入一条 RPC；服务端仍完整 restore/apply 后才返回 leader。

FHA Config 的 `checkpoint_interval_ms` 默认 60000，0 禁用自动快照，其他值至少 1000。到期后仅在用户 LSN 有变化或累计日志超过半块水位时生成快照，避免空闲 shard 每分钟制造新文件。FMeta 使用 Topology.metadata 中同名参数，由 FConfigSync 传递；这两个参数应在首次部署布局时指定，目前沿用 MetadataLayout 身份校验，不支持在线修改已初始化的 FMeta 布局参数。FMaster 的独立 FHA 启动配置可在重启时调整。手工 Snapshot 仍可调用。KvFsm 流式生成避免额外构造一份完整快照字符串；目前恢复仍会拼装完整镜像并建立新 KV 表，因此恢复峰值内存仍与快照大小相关，FSM 也仍是内存有序表。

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
- `fha_manifest` 覆盖两个慢副本不阻塞 quorum、单副本有序补写、队列上限及 owner 线程销毁。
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
