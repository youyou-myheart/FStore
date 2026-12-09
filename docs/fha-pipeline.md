# FHA 批量流水写与单副本追尾

本轮失败切块重写、正常切块和合并落盘的结果见 [切块性能与故障验证](fha-rollover-performance.md)。文末保留的是 `1c4cb0a` 提交前的历史测量，不能作为当前版本的验收结果。

## 提交路径

固定 shard owner 把当前已经排队的用户命令合为一批，最多 128 条，不设置凑批定时器。每个 shard 最多 16 批在途；每批向五个位置发送一次追加 RPC，固定三个持久化成功才构成 quorum。不同批次可以同时发往同一个 LogChunk。

KV 继续在 propose 前取得异步行锁，并持有到 apply 完成。不同 key 不再共用覆盖整个 propose 的提交锁。FHA 在入队时分配业务 LSN，`propose_stamped_async(encoder)` 把实际分配的 LSN 交给编码器生成去重回执；编码失败不消耗 LSN。

每批按顺序预留连续 offset。即使后批先收到 ACK，也必须等前面的批次达到 quorum 后才能推进提交前缀、顺序 apply、回复用户。每个 WriteBatch 仍是一条原子 FSM 命令；把多个命令聚合到一次网络写，并不把这些命令变成一个跨请求事务。

FHA 队列最多容纳 2048 个请求、64 MiB 编码命令；FMeta 每 shard 的 RPC 描述符上限同步为 2048。单个慢副本最多保留 16 个未完成写，超过窗口退出当前 Chunk 的后续写入集合。达到 quorum 后尚未结束的 RPC 继续由 owner 持有，直到回调完成再释放。回调只通知 owner，不 apply、不释放应用对象。

切 LogChunk 和管控操作会排空此前的提交。目标大小仍为 4 MiB，记录不能拆开；单条大于目标但不超过配置容量的命令单独占块。仍能取得固定 3/5 时，失败位置退出当前 Chunk，其余位置继续写；新 Chunk 重新尝试全部位置。

### 正常切块与写失败切块

正常写满切块使用 leader 已确认的连续字节长度。向旧块各副本读取 Head，并在该长度封存；三个副本成功后发布新 LogRef。FHA 不再通过 RPC 回读旧块正文；FServer 的缓存未命中时仍校验物理文件。若无法取得该长度的封存 quorum，才回到完整读取、校验前缀的恢复路径；选主接管仍执行完整恢复校验。

用户日志整批未取得 quorum 时，不在旧块的不确定 offset 上继续写。owner 保留所有在途批次的编码缓冲区和原始 LSN，暂停后续 offset 分配，依次：

1. 封存旧块 quorum，并确认其中保留已确认前缀。旧块允许有长短不同的未确认尾部。
2. 在 Manifest 持久化 `LogBoundary`，明确旧块的已确认业务 LSN、字节长度和日志 LSN。
3. 创建新 LogChunk 并持久化其 LogRef。
4. 按原顺序把失败批次及其后的在途批次重写到新块，保持原编码、原 LSN；各批重新达到 quorum 才顺序 apply、回复用户。即使后批先在旧块成功，也必须经过此步骤。

封存、边界记录、新 LogRef 的持久化顺序不能交换。恢复和 follower 只使用旧块边界之内的数据；新块承载重写后缀，避免同一业务 LSN 被 apply 两次。中途崩溃可恢复全部已确认数据，未回复请求仍可能提交或未提交。每个批次最多主动重切一次，重写仍失败、无法封存 quorum 或无法发布 Manifest 时停止该世代服务，交给选主恢复；不无限重试，不降低 quorum。

RPC 传输失败后的普通请求有 1 秒端点冷却。失败切块为每个位置提供一次绕过冷却的 `probe_head_async`，仍受正常 RPC 超时限制；只有真实探测响应成功才清除冷却。否则刚超时的三个位置会连封存探测都被跳过，暂时故障恢复后也无法重写。动态 PG 路由同样透传此探测，保持原 epoch 检查。

这里重试的是内部同一批次，KV 层不会把一个已返回失败的用户调用作为新命令自动重提。连续失败后客户端仍应按既有幂等约定处理不确定结果。

## FServer 处理乱序

日志追加使用 `WriteRequest.wait_timeout_ms`。0 保留即时 CAS；非零时，未来 offset 的请求停留在 Chunk 所属固定 OS 线程的有界队列中。只有 `offset == 当前逻辑长度` 才能新追加；历史 offset 走原有完全相同重试检查。

缺口补齐后按 offset 连续执行。owner 对已经到达、连续、同 PG epoch、未超时的请求一次选取最多 128 条，用 `pwritev` 写入并共用一次 fdatasync，没有等待凑批的定时器。每条请求仍保留独立物理帧及校验，历史 offset 完全相同重试仍然有效。fdatasync 成功后才更新可见长度、回复整组；IO 失败则整组不确认，存储保持故障锁定直到重启。只有一条已到达的连续请求时，不建立排序队列，直接执行原单请求路径。单请求也将 header/payload/trailer 合并为一次 pwritev，保留独立帧与短写重试。数据追加与 seal 使用 fdatasync，仍持久化数据和读取所需的文件长度；创建、类型 xattr、目录发布、PG fence 与回收标记保留 fsync。普通 Stat/Read/CAS RPC 不经过日志排序回调，也不写排序专用字段；请求槽仍保持 64 位平台原有的 160 字节。读完成后默认短轮询 50 μs，同一服务最多一个 owner 轮询，跨 owner 的并发读会抑制轮询；轮询过程中检测到另一个 owner 完成读，会立即退出，不继续耗完预算。`--meta-io-poll-us=0` 可以关闭，范围仍为 0 或 16–1000 μs。

缺口超时返回 `UNAVAILABLE` 并移除请求，后续到来的前缀不会复活它。等待请求持续占用请求数和字节预算；队列满立即拒绝。RpcReplica 的日志流水写使用其配置的 RPC 超时，上限 60000 ms。等待期间不占住 bRPC worker，也不为每条请求建立线程。

这个模式只允许用于已注册的普通 Journal。Paxos Prepare/Accept 不使用等待队列，仍是立即比较 offset 的 CAS。无论网络如何乱序，副本文件只能是连续前缀；落后副本可以短，但不会在中间补零或留下洞。

## 日志格式

新世代使用 `HeaderV6=26`，读取兼容 V5。V6 增加失败切块边界；外层仍是原来的大端长度与 IEEE CRC32：

```text
FJM1 | operation:u8 | payload_bytes:u32 | payload | crc32:u32
```

`UserCommandV2=23` 的 payload 为：

```text
lsn:u64 | commit_lsn:u64 | apply_lsn:u64 | commit_apply_lsn:u64 | command
```

`HeartbeatV2=24` 使用相同四个整数，没有 command。每条新记录固定开销 45 字节，整数均为大端。

Manifest 中的 `LogBoundary=25` payload 为：

```text
committed_apply_lsn:u64 | committed_bytes:u64 | committed_lsn:u64 | old_log_chunk_id
```

它只允许用于当前 LogRef，不能重复；后续 LogRef 必须从 `committed_apply_lsn + 1` 开始。它不是新的用户记录，也不消耗业务 LSN。

- `lsn` 是本 Manifest 世代内的日志序号，用户记录和心跳都递增，跨 LogChunk 连续。
- `commit_lsn` 是发送这一批之前已经完成 quorum 的连续日志前缀；不是最大的单条 ACK，也不能包含本批自身。
- `apply_lsn` 保留现有 FSM/KV 的业务序号；只有用户命令递增，心跳不调用用户 apply。
- `commit_apply_lsn` 是同一提交点对应的业务前缀，允许从 checkpoint 基线开始，保持已有 Blob 回执、KV revision 和 checkpoint LSN 语义。

例如同一批的日志 101–110 发送时只确认到 100，这十条记录都携带 `commit_lsn=100`。看到 110 不能推断 109 已提交。下一批或空闲心跳才会发布新水位。

## follower 追尾

V5/V6 LogChunk 正常每轮只向固定的一个位置读取增量尾部。读到的记录先校验 CRC、连续 LSN 和提交水位，保存在 owner 内存；只有提交前缀内的用户命令才进入 FSM。收到的未提交后缀会被缓存，下一轮从已接收位置继续读取，不要求重读它。每个 LogChunk 的后缀受其容量约束，当前容量上限 8 MiB。

读取失败时换源；至少两轮无新增数据且持续 200 ms 时也尝试其他位置，避免一直读到能响应但落后的副本。换源会校验重叠的待提交后缀，较短的副本不能清空缓存。损坏记录导致本轮失败，下轮从其他位置重建游标；已经 apply 的业务 LSN 不回退。

承载水位的记录本身可以只到达一个副本：它声明的只是更早已完成 quorum 的历史。该记录自己的 command 仍不能提前 apply。leader 在 quorum 和本机 apply 完成后就回复，不等待 follower 得到水位。因此最后一批写入后 follower 可以暂时落后，默认空闲 100 ms 后的心跳会公布水位。

退主、成员转移、checkpoint 停止旧 Log 前显式发布一次最后的提交水位。新 LogRef、已发布 checkpoint 和 Ready 基线也提供相应的已提交历史边界。精确业务 LSN 的 checkpoint 控制仍在对应 apply 边界执行。

Root 发现、Manifest 控制证明以及选主恢复仍保留 quorum 校验；这次减少的是正常 LogChunk 正文读取。`ShardJournal::tail()` 保留显式 quorum 诊断语义；运行中的 FSM follower 使用 `tail_incremental()` 单副本路径。旧世代没有显式水位，仍按旧协议读取。

新 leader 必须封存并恢复 quorum，保留所有已确认数据；不能把某个 follower 最后看到的 `commit_lsn` 当作截断点，因为最后一次已确认写可能尚未公布水位。

## 验证与兼容

`fha_async` 覆盖 2048 请求分成 16 个 128 条批次、连续 offset、倒序 ACK、单副本读取、待提交缓存，以及只写到一个副本的水位记录可以确认旧前缀但不能提交自身。`fha_storage_rpc_io` 覆盖真实 bRPC 16 条倒序到达、缺口补齐、超时丢弃、幂等重试和 Paxos 隔离。已有恢复、checkpoint、成员变更和故障模型继续验证已确认数据不丢失。

`fha_pipeline_bench <window> <operations> <value_bytes> <五个 endpoint>` 测量单 shard 的真实五副本持久化 KV 提交；同一源文件可用于串行版本对照。`fha_rpc_gate.py` 继续检查小 RPC 和五副本日志写的既定性能门槛。

`fha_manifest_faults` 在失败切块的每个持久化边界模拟写前失败及落盘后丢回复，恢复必须保留全部已确认前缀，且无重复 LSN。`fha_async` 还覆盖 16 个在途批次、倒序完成、旧尾部已被 follower 缓存以及重写期间新请求到达。`fha_storage_faults` 覆盖 pwritev 的 EINTR、短写、零进展、部分帧和 fsync/fdatasync 失败；这些是系统调用契约测试，不将短写模型当作断电落盘粒度。

`fha_pipeline_faults` CTest 启动五个真实 FServer，覆盖普通/热点混合读写、checkpoint/GC、单节点 SIGKILL 后原目录重启、三个节点 SIGSTOP 1.5 秒触发 1 秒 RPC 超时后恢复。它验证主备最终全量 KV、连续唯一 LSN、未重新选主及回收完成，性能数值只记录，不作为共享 CI 的时间断言。重启场景通过原连接确认 bRPC 重连成功后再检查 GC。

持续测试可以执行：

```sh
python3 tests/integration/fha_pipeline_faults.py build \
  --scenario steady --operations 2097152 --checkpoint-interval 65536 \
  --output /tmp/fha-sustained
```

测试保持 4096 个活跃 key（hot 场景 64 个），每 64 次完成写验证一次强读，定期快照、回收、校验 follower。输出吞吐、p50/p99/max、checkpoint 耗时、GC 数量和读 Lease 拒绝计数；运行时不要同时编译或跑其他压测。

新程序兼容旧世代；旧程序会拒绝 V6 操作号，不能忽略边界记录继续回放。应先升级支持乱序日志追加的 FServer，再升级承载同一个 shard 的全部 FHA 进程，之后才能创建 V6 世代，不能降级给旧二进制读取。

旧格式中恰好填满 Chunk 的命令可能无法容纳新增的 24 字节水位。接管时保留这类基线命令的旧封装，由 Activation/Ready 的 quorum 证明其已提交；V5 的正常写入后缀不允许旧封装。这样升级不会丢失或拒绝原先合法的大记录。

### 历史结果：1c4cb0a 提交前，2026-12-07

以 `b57743c` 为独立构建基线，同机五个 FServer 进程、4 CPU quota、相同 Release 编译器和依赖，保留 fsync 与固定 3/5。全量 CTest 76/76；变更路径的四组 ASan/UBSan 检查通过。

五项既定小 RPC 门槛在七轮中位数上全部通过：Stat 单并发 27,740/s、4 KiB 读单并发 23,816/s、读 16 并发 55,264/s、写 16 并发 12,189/s、256 B 五副本日志写 8 并发 4,343/s。16 并发读相对本次基线短测低 3.8%，加长到每轮 16 万次、七轮对照后差约 -0.7%，保留原始差异，不宣称严格零回退。

同一份单 shard KV 压测，256 B value、8192 次操作、五轮中位数：

| 用户请求窗口 | 基线 次/s | 当前 次/s |
|---|---:|---:|
| 1 | 1,548 | 1,688 |
| 16 | 1,595 | 16,088 |
| 128 | 1,585 | 49,106 |
| 2048 | 1,611 | 57,023 |

另一次 32,768 条连续写跨越多个 LogChunk，返回 LSN 连续且零错误，吞吐 25,629/s、p99 459 ms。切块仍有排空、封存和读取旧块的成本，不能把短测的 57,023/s 当作长时间稳态吞吐；这些同机结果也不代表五台物理机的生产容量。

### 历史结果：同日复测，仍为本轮修改前

保持相同源码和测试条件，重新构建两版，完成 144 次有效测量，均无请求错误。五项小 RPC 门槛仍全部通过，七轮中位数依次为 31,088/s、23,915/s、52,161/s、12,194/s、4,598/s。

这次短测中非聚合 4 KiB 并发写相对基线低 9.2%。补做七轮加长对照（每轮 32,000 次写）后，基线 13,193/s、当前 12,420/s，仍低 5.9%；原因尚未定位，不能宣称完全无回退。加长并发读对照为基线 51,670/s、当前 52,484/s。

聚合 KV 写五轮中位数：128 请求窗口为 53,606/s（基线 1,656/s），2048 窗口为 65,580/s（基线 1,634/s）。跨块写补做三轮，中位数为 40,986/s、p99 240 ms，基线 1,585/s。正常切块仍使用 `seal_read_async()` 多次全量回读旧块，后续需优化这部分开销。

加长小 RPC 写最初未扣除预热数据，超过单 Chunk 的 8 MiB 上限，两版均拒绝超限写。该组无效测试不计入性能结果；修正为每线程 2000 次写、16 并发后完成上述对照。
