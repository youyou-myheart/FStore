# 容量、恢复与回收运维

提供内存 KV 的容量统计、提交前 admission、FServer 文件系统水位保护、大 Checkpoint 流式恢复，
以及恢复进度、Checkpoint/WAL 回收的 bRPC/CLI 查询与控制。状态机继续使用内存后端。

## Shard / FHA

FMaster 的 FHA 配置文件可配置：

```protobuf
fsm_byte_limit: 536870912       # 每个 Shard 的估算存活 KV 预算：512 MiB
proposal_byte_limit: 67108864  # 每个 Shard 的 pending command 预算：64 MiB
```

FMeta 通过 FConfigSync 接收 `Topology.metadata` 中同名字段，现在支持在线修改并在现有
Shard owner 上生效；恢复不会因新限额小于已有数据而丢失或跳过已提交数据。
拓扑 FHA 自身的启动限额仍使用 `--fha-config`。在线配置和 Volume 用法见
[在线容量与盘级调度](volume-operations.md)。

默认 `fsm_byte_limit=0`（不限），`proposal_byte_limit=64 MiB`，后者保持原有 proposal
字节上限且必须大于零。限额按 Shard 分别计算，不是整个 FMeta 进程的 RSS 上限。
运维需要按每进程托管 Shard 数量预留总内存、恢复空间、bRPC 请求和其他索引开销。

`fha_cli FMETA_ENDPOINT status SHARD_ID`（FMaster 的 FHA 端口同样支持）返回：

| 字段 | 含义 |
| --- | --- |
| `kv_keys`, `kv_key_bytes`, `kv_value_bytes` | FSM 中全部键的数量及逻辑字节，包含业务和内部键 |
| `kv_estimated_bytes` | key/value 逻辑字节 + 每键固定估算 128 B；不是 allocator 或 RSS 测量 |
| `kv_retry_identity_bytes` | 为最后一次 apply 幂等校验保留的命令字节，单独统计 |
| `dedup_keys`, `dedup_bytes` | 按内部命名空间识别的 receipt、过期时间和 GC 索引，已经包含在 KV 总量中 |
| `pending_proposals`, `pending_proposal_bytes` | FHA 中排队及 in-flight 的请求数量/编码命令字节 |
| `reserved_fsm_bytes` | 已受理、尚未完成的写请求预留的正向 KV 增长 |
| `rpc_write_bytes` | Shard 入口已受理、尚未完成的写请求 payload，包括等待行锁的请求 |
| `capacity_rejections`, `rpc_capacity_rejections` | 进程启动以来两个 admission 层的拒绝计数 |
| `fsm_byte_limit`, `proposal_byte_limit` | 实例的有效限额 |
| `local_checkpoint_lsn/bytes/id/crc` | 最近执行的本地 Checkpoint 信息 |
| `recovery_checkpoint_bytes` | 最近一次 recovery 输入的完整 Checkpoint image 字节；不是当前驻留量 |

FSM 的统计随成功 apply 和 restore 更新，状态查询是 O(1)，不遍历 64 个 map。
计数不会在失败的 apply/restore 或相同 LSN 的幂等重试中重复更新。

写入先经过 Shard RPC 字节预算，再获取 Blob/KV 异步行锁，最后在 propose 内验证和预留：

1. RPC 等待队列和 FHA proposal 队列各自受 `proposal_byte_limit` 约束。这是两个不同的
   payload 预算；不能将任意一个当成整个进程的内存使用量。单个 RPC 的解码发生在入口检查前。
2. 在分配用户 LSN、发出日志写入前，检查 `当前 KV 估算 + pending 预留 + 新增预留`。
   超限返回 `RESOURCE_EXHAUSTED`，不占用用户 LSN，不向日志写入这个请求。
3. 无 pending 时，按该原子批次的正向净增长预留，允许 Delete 同时保留较小的去重 receipt。
   存在其他 pending 时，为 Put 的完整
   key/value/节点占用预留，不提前借用其他 pending 操作将来释放的空间。
   这是保守 admission，可能拒绝最终净增长不大的重叠批次。
4. Apply 完成或请求失败后释放预留。已提交 apply、follower replay 和 Checkpoint restore
   不检查用户写入预算。超限恢复后仍能读，Delete 和无正向增长的操作仍可提交。
   pending 命令字节预算仍适用，足够小的错误配置也会拒绝 Delete。
5. 心跳、Seal、选举等内部控制不消耗用户 FSM 的增长预算。磁盘耗尽或 quorum 不可用仍会
   使这些操作失败；容量控制不能替代实际故障处理。

默认 24 小时去重有效期和已有日志 GC 保持不变。内部 GC 的删除同样能够释放 KV 预算。
逻辑 payload 统计不覆盖 string capacity/allocator fragmentation。后续批次已增加大快照流式恢复；
重建 map 的峰值仍存在，继续采用内存后端，没有引入 RocksDB。具体边界见下文。

## FServer 文件系统

启动选项：

```sh
chunk_server DATA_DIR HOST:PORT --server-id=s1 \
  --disk-min-free-mib=1024 --disk-min-free-percent=5 --disk-resume-mib=128
```

保留空间为 `max(min_free_bytes, 文件系统总量 × min_free_percent / 100)`；默认两个值均为
零，关闭拒写保护。注册了 `--server-id` 的节点默认仍提供统计；没有心跳服务且未配置
保护的独立节点不启动无消费者的采样线程。百分比范围 0..99，MiB 参数均允许零。
水位触发后，空间超过保留量加 `disk-resume-mib` 才恢复 admission，避免反复开关。
这批是一个拒写水位加恢复迟滞，不是分优先级的多档空间配额。

支持 DATA_DIR 单盘模型，也支持显式注册多个独立 Volume；不自动探测目录内嵌套挂载。
同一文件系统上的普通数据与 `.meta_space` 共用预算，不同文件系统分别计费。新建文件、普通追加、FHA CAS/日志
追加和修复安装，在第一个数据变更 syscall 前预留；连续聚合请求按整组预留。
成功/失败的尝试都不会立刻返还给缓存的可用空间。后台采样时对跨采样窗口的 in-flight 和
刚完成 IO 继续保守扣除，防止旧的 `available` 被多次消费。小写入按 4 KiB 估算。
历史幂等写重试不重复预留。容量拒绝发生在 storage mutation 状态置位前，不会永久毒化存储。
FHA 将容量不足视为该副本暂时不可写；五副本中两副本满盘，剩余三副本仍能完成 quorum。

后台约每秒采样 `statvfs(DATA_DIR)`；写入不调用 `statvfs`。配置了保护时，采样失败或超过
5 秒未更新会拒绝新增写入。没有配置保护时写请求只走关闭分支，不获取容量锁。
配置保护时预算操作用一个很短的文件系统级互斥区，磁盘 IO 不在锁内。

读取、Stat、Sync、Freeze/Seal、删除、回收站到期删除不申请新增 payload 预算，能在触及
保留水位时继续工作。这些操作也可能需要文件系统元数据空间，所以实际 ENOSPC 仍可能
失败。保留量是 headroom，无法保证不受其他进程写盘、inode 耗尽或文件系统额外分配影响。
修复接收端按块预留；普通数据用匿名临时文件，MetaSpace 安装前单独预留完整文件。
没有缩短回收站的 24 小时保留时间，也不自动删除尚未过期的数据。

## 查询与调度

```sh
fmaster_cli FMASTER_ENDPOINT storage [SERVER_ID]
fmaster_cli FMASTER_ENDPOINT capacity [SERVER_ID] --json
fha_cli FMETA_ENDPOINT status SHARD_ID
```

`storage` 返回实际数据文件系统的 `storage_capacity`，通过心跳上报；`capacity` 仍查询
运维配置的各个盘路径。多个路径可能处于同一文件系统，不能相加当成独立容量。
FMaster 在新增分配和故障 PG 选择替换节点时排除没有写入余量的目标，但不会把它当作
故障源节点；存量读取仍可用。已有 PG 内单 Chunk 修复仍按原拓扑进行，由接收端保护空间，
不会仅因水位不足自动迁移整个 PG。
新放置需要 FServer 或目标 Volume 显式上报容量健康且允许写入。报告缺失时不分配新副本，仍可从健康副本读取。修复的精确全 PG 空间预留尚未实现，接收端
会继续按块保护实际空间。

存储字段包括：`total_bytes/available_bytes/floor_bytes`、`pending_bytes/spent_bytes`、
`enabled/healthy/write_allowed`、`rejections/observed_unix_ms`，以及后台文件清单：

- `files/file_bytes/allocated_bytes`：目录下普通文件数、文件逻辑大小和 `st_blocks × 512`。
- `trash_bytes/meta_bytes/repair_bytes`：文件名/路径类别，彼此可能重叠，不能相加到总量。
  `repair_bytes` 仅包括有名称的 `.repair/.creating` 文件；匿名 O_TMPFILE 和 memfd 不在清单中。
- `scan_unix_ms/scan_errors`：最近一次遍历完成时间和该轮错误数。

每秒最多推进 2048 个目录项；一轮完成后至少隔 60 秒再开始。扫描不跟随符号链接；结果是
非原子盘点，过程中被创建/删除的文件可能到下一轮才体现。有错误的轮次可能是部分清单，
应结合时间和错误数使用。没有在写路径或查询时全量扫描，也没有开启 HTTP builtin services。
FServer 退出时唤醒并回收监控线程；扫描临时路径对象在监控线程分配和释放。

## 验证

`capacity` 单测覆盖增量计数、幂等重放、损坏 snapshot、并发预留、未提交 Delete 不能借出
预算、超限恢复、两副本满盘仍能 quorum 提交、采样/完成竞争、恢复迟滞、拒写后读写可恢复。
`fmaster_recovery` 覆盖满盘节点能做源、不能做目标。
`capacity_onebox` 使用五个真实 FServer 和两个 FHA 实例，验证容量错误码、杀主后超限恢复、
RPC 入口字节预算拒绝且不占用 LSN、磁盘保护、心跳查询及回收站保留。
磁盘拒写通过配置水位触发，不会把测试主机的盘填满。

性能验收前必须显式构建 `fha_rpc_bench`（该目标是 `EXCLUDE_FROM_ALL`），避免用旧客户端
二进制验证新版本。`benchmarks/fha_rpc_gate.py --extended --rounds 5` 保存每轮吞吐、延迟、
错误和 CPU 限流数据，以五轮中位数对照既定门槛；开启磁盘保护时也需要单独验收。
新旧回退定位可使用 `fha_rpc_compare.py` 的持续服务、ABBA 和同二进制对照，
本次结果与 fsync 等待分析见 [性能定位记录](capacity-performance.md)。

## 第二批：大 Checkpoint 流式恢复

FSM 新增 `restore_from(lsn, bytes, source)`。内置 KvFsm 按片段解析 FKV1，校验格式、全局键序、
LSN、最后一条命令的身份和整幅快照 CRC，全部校验成功且 source 正常结束后才替换 live KV。
中途缺块、截断、损坏或 source 抛错不会发布部分恢复状态。CRC32 使用查表实现，仍是原有
IEEE 多项式和字节编码；既有日志和快照格式不变。

超过 8 MiB 的已发布分段 Checkpoint 在选主、复制基线和 follower 追尾恢复中使用可重复读取的
source，不再拼接完整 image。每次只读取一个分段并以最多 64 KiB 交给解码器；分段仍保留
原有多数派读取、封存及完整帧校验。候选主复制成功后，返回的 source 指向新一代的 Checkpoint，
不会继续依赖待回收的祖先分段。source 不持有 GC 租约，应在对应分段仍被保留时使用。

不超过 8 MiB 的快照保留原有 Campaign 诊断 payload；大型快照返回 `payload_omitted=true`、
实际 `checkpoint_bytes` 和 LSN。自定义 FSM 未重写 restore_from 时使用兼容的整幅缓冲实现。
内存 FSM 仍需构建新的 KV map；暖 follower 的原 map 在成功前保留，峰值可能同时包含两份
map、单条 key/value、最近命令以及分段读取缓冲。这不是固定 RSS 的恢复引擎。

复制基线尚无 LogRef 时，只把多数派实际确认、包含 StagingRef 的 Manifest 增长计入
`observed_activation_bytes`，重复观察同一位置不会续期。恢复 FSM/重放日志期间按需写正常
日志心跳，避免长恢复触发反复竞选。这些进度只用于故障检测，不能授权用户读取；恢复完成、
重新确认日志心跳及建立读 Lease 后才发布本地主身份。

## 第三批：恢复与回收运维

```sh
fha_cli FMETA_ENDPOINT recovery-status SHARD_ID
fha_cli FMETA_ENDPOINT status SHARD_ID
fha_cli FMETA_ENDPOINT snapshot SHARD_ID
fha_cli FMETA_ENDPOINT gc SHARD_ID 16
```

FMaster 的 FHA 端口同样支持这些命令。`recovery-status` 是独立的 bRPC 查询，读取受保护的
标量副本，不排在 Shard owner 的恢复任务后面。返回选举、复制 Checkpoint、恢复 Checkpoint、
重放日志、完成/失败等阶段，附尝试次数、快照总字节/已处理字节、replayed_entries、applied_lsn、
target_lsn、耗时及多久没有更新。字节进度代表处理进度，不是持久化确认；COMPLETE 也不是
leader/读 Lease 凭证。重启清空这些运行态指标，普通 propose 不更新恢复指标。
同一阶段的进度通知最多每 50 ms 一次，阶段切换立即发布，避免逐条重放时获取查询锁。

`status` 新增当前本地 Journal 的 `shared_checkpoint_lsn/bytes/parts`、
`wal_bytes_since_checkpoint`、`journal_live_chunks`、`gc_pending_chunks`、`gc_attempts`、
`gc_retired_chunks`、`gc_retries` 和 `gc_ancestry_pending`。这些是 O(1) 的本代 Journal 状态，
不是全机文件数；新的 Manifest 代会重置回收累计数。没有本地主 Journal 的 follower 使用
recovery-status 和已有 local_checkpoint 字段查看恢复结果。

`gc` 只允许当前 leader 调用，budget 为 1..1024 个候选 Chunk，每次最多展开一代祖先目录。
它复用自动回收协议：只有已发布 Checkpoint 或完成激活的独立基线覆盖的历史才能退休；
保留 PaxosRoot/Manifest 发现证据和当前数据。五个当前 PG 位置都确认退休后才计入
retired_chunks；缺位置或暂时不可写会留在待重试队列。gc_ancestry_pending 表示仍有尚未展开
的祖先，因此 pending=0 本身不保证全部历史已处理。长批次按需续日志心跳，控制命令仍会
占用 owner，建议小批量触发。RPC 超时后可安全再次执行 gc；成功可能返回零。

退休仍进入 FServer 的 24 小时回收站，不提供跳过 TTL 的强删操作。手动 GC 不增加业务 LSN，
不替代已配置的去重记录过期清理；新接口需升级对应服务端，沿用现有集群访问范围。

`fha_stream_restore` 单测覆盖所有字段跨片段、二进制键、截断/损坏及 source 最终抛错，
并用 12 MiB 快照和 256 KiB 单次分配上限验证没有整幅 image 分配。Checkpoint/GC 测试
覆盖大快照接管、长重放心跳、缺位置回收重试和旧 WAL 回收后的冷恢复；真实 bRPC 测试
在 owner 的存储 IO 被阻塞时查询恢复进度，并验证手动 GC 的边界。onebox 同时覆盖 FMeta 代理。

容量恢复基准可显式构建 `fha_restore_bench`：先执行 `create FILE KEYS VALUE_BYTES`，再分别
在新进程执行 `restore FILE buffered` 和 `restore FILE stream`。它比较同一个解码器的两种
输入方式，输出恢复时间与 Linux 峰值 RSS；不包含创建数据的内存，也不代表整个五副本 RPC 链路。
