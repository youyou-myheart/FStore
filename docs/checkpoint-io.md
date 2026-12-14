# Checkpoint I/O 调度与超时预算

Checkpoint 的本地文件和五副本共享文件可能争用同一底层文件系统。一次向五个副本各发 4 MiB，再叠加主备本地大文件的最终 `fsync`，会放大同步落盘长尾。以下调度仅覆盖 Checkpoint，不改变普通 Log/Paxos 的确认规则。

## 写入路径

- 逻辑格式仍是最多 4096 个分段，每段最多 4 MiB（小容量 Chunk 沿用容量上限）。每段仍是一条带 LSN、长度、CRC 的完整 FJM1 Checkpoint 记录。
- 传输把一段拆为连续 offset 的 128 KiB 条件追加。每条追加仍在 `fdatasync` 后 ACK；不使用页缓存确认，也不允许空洞。
- 每个 FHA 进程的全部 Shard 合计最多两个在途 Checkpoint 写 RPC。每块排空已发出的调用，再发送下一块；失败位置从本段剩余写入中排除，quorum 始终为 3。普通 Log 的 16 并发流水线不进入这个调度器。
- 每进程以 256 MiB/s 平滑调度快照字节，计入副本物理发送量和本地文件写入量，不积累空闲时的突发额度。这是发送端的快照预算，不等同于 FServer 的节点级 8:1:1 配额，也不是跨 FMeta 的全局磁盘上限。
- 本地 Checkpoint 合并 FSM 产生的小块，每 512 KiB 写入并 `fdatasync`。最终仍执行文件 `fsync`、原子 rename、目录 `fsync`；批次失败不能替换旧 `checkpoint.current`。
- 本地生成和远程上传在每个 Shard 按需启动的固定后台 OS 线程上执行；原 Shard owner 继续派发业务和维护 lease。后台线程拥有自己的传输实例、编码缓冲区和 RPC 对象，所有完成通知只携带借用描述符与标量结果。

## 预算与失败边界

普通 Log、Paxos、心跳和读请求仍使用 `rpc_timeout_ms`，自动选主默认 100 ms。只有 Checkpoint 数据追加使用 `checkpoint_rpc_timeout_ms`，默认 `min(500 ms, election_timeout_ms / 2)`，自动模式不允许超过选举窗口的一半。它是启动期 FHA Config 参数；FMeta 当前采用该默认值。创建、封存、校验和 Manifest 发布仍保留普通预算。

一次超时可能在服务端迟到落盘。客户端不能把它当作成功，不能释放尚被 transport 借用的对象，也不能据此发布快照。只有完整写入、封存及内容验证后，才能发布整组 Checkpoint 引用并推进 WAL GC。只写入部分分段时，旧 Checkpoint 与已提交 WAL 仍是恢复来源。

快照写超时只排除当前快照段的失败位置，不触发同 endpoint 普通日志/心跳通道的一秒冷却；普通 RPC 自身的失败检测与冷却规则保留。

并发上限计数的是客户端在途 RPC；客户端超时并不取消内核中已经开始的 I/O。服务端仍通过原有有界 owner 队列排空这些操作。同步 POSIX I/O 本身不可抢占；预算不是存储延迟的保证。共享磁盘长期超过普通心跳预算时仍会按原规则退主。

## 两层 KV 与精确 LSN

生产 RPC 路径的 `KvFsm` 在已提交且已 apply 的 LSN N 切换代际：旧层只读，新层初始为空。切换只交换 64 个桶并保存 N 的重试身份，不复制全部 KV；FHA 的 term、lease、apply LSN、watch 索引及去重语义保持连续。前后使用相同的 FKV1 镜像编码。

- Put 只修改新层。Delete 在旧层仍有该 key 时写新层墓碑；读到墓碑立即返回不存在，不能回退旧层。空字符串仍是正常 value。
- Get 先新后旧。Scan 合并两代的桶内有序游标，跳过被新值/墓碑遮住的旧值；正序、倒序、范围、前缀和分页均保留字节序。
- 后台只借用不可变旧层，生成 N 的本地文件及共享分段。申请/释放旧层节点都在 Shard owner；后台缓冲区和独立 transport 都在后台线程申请/释放。错误用固定字符数组传回，异常对象不跨线程析构。
- 每个本地 Shard 最多一份旧层。后台读取结束后，owner 每次最多处理 128 个节点，并以 256 KiB 为批次字节目标（至少允许一个节点）。新层已有值或墓碑时丢弃旧节点，否则通过 map node handle 移入新层；合并期间继续接受读写。下一次快照等合并结束才启动。
- 容量估算计入两代保留的物理节点、重复值和墓碑。快照期间覆写会增加占用；旧层尚被借用时不能靠删除旧值立即释放它。

Leader 先发布 N 的 Manifest 控制、续写 LogRef 和分段 StagingRef，然后交给后台执行。上传期间可以提交 N+1 及后续写入，并多次切换 LogChunk。完成后短暂关闭新 proposal 的准入（新请求挂入 owner 本地异步等待队列），等待已在途 proposal 排空，检查当前 leader、lease 和原 Manifest，再由 owner 发布 digest 与 CheckpointSet，并唤醒等待请求。Manifest 追加单独串行化，避免发布和切 LogRef 重用 offset。心跳及 GC 使用同一准入门，防止其等待 I/O 时处理到快照完成通知而重入临时控制状态。后台五个位置使用开始时捕获的同一份 PG 路由，遇到 epoch 变化整轮失败并等待下一轮使用新配置，不允许各位置独立刷新后混算 quorum。后台数据写失败不会破坏当前 FSM 或删除 WAL；Manifest 发布失败仍按不确定控制写处理并退主。

GC 只清理开始时记录的 N 以前的集合，保留全部 N 以后的 LogChunk；恢复按 N+1 对应的续写 LogRef 开始，不再假定它是 CheckpointSet 前最后一个 LogRef。上传期间新增的日志字节也保留在下一次快照的计数中。

Follower 在 apply 到相同 N 时切层并后台生成本地镜像，随后继续 apply；完成后验证 leader 的 digest。若尚未完成上一代却到达第二个精确边界，则先完成并回收上一代，不能越过新边界再伪造旧 LSN 的快照。切主/恢复前取消并排空旧后台任务，防止悬空视图和跨世代发布。

`KV::CheckpointAsync()`、FHA `snapshot_async()` 和 Shard Snapshot RPC/定时快照使用上述路径；显式同步封装会等待结果。没有后台 transport factory 的本地 FileReplica、自定义 Replica/FSM 保留同步兼容路径。当前并非任意自定义状态机都支持代际切换。

## 验证入口

- `fha_checkpoint_io`：本地批次同步上限、小写合并、落盘失败/校验失败不替换已发布文件、临时文件重启恢复。
- `fha_checkpoint_gc`：128 KiB 请求边界、两个并发上限、lease maintenance、分段中途失去 quorum 后恢复已提交数据、GC 安全边界。
- `fha_storage_rpc_io`：实际 bRPC 与真实文件系统；受控暂停同步调用，验证普通 100 ms 与独立快照预算、超时后的迟到落盘和精确重试。
- `fha_fsm`：两代读取、墓碑、空值、正反序扫描、旧层并发序列化、分批合并、容量计数和分配失败原子性。
- `fha_checkpoint_async`：五个真实 bRPC/文件系统副本；受控暂停后台快照，验证在线提交、多次切日志、主备同 LSN 校验、失败后重试、GC 后恢复和退主隔离。
- `fha_control_rpc`：暂停快照后先发 FMaster 使用的 `Status`，再发业务读写，验证两者都能在快照未完成时返回。`Status` 在 Shard owner 上异步读取并复制响应；显式同步调用也包装同一路径。只读状态探测不再成为 FIFO 屏障，改变成员或领导权的控制命令仍保留顺序约束。另覆盖成功、未知 Shard 和协议拒绝的回调。
- `fha_control`：默认预算、选举窗口约束、非法配置。

这些受控故障测试验证正确性，不能替代真实 vecdb 数据跨多个 Checkpoint 周期的观测。现场定位与测量方法见 [RPC 超时诊断](rpc-timeout-diagnostics.md)。

## 升级与复测

FKV1 快照正文及 FJM1 各记录的字段编码保持不变，新 reader 可以恢复原有数据；但在线快照允许多个后续 LogRef 出现在 CheckpointSet 之前，旧 reader 不支持这种发布顺序。同一 FHA 组的 FMaster/FMeta 读写实例需要协调升级，不能混用旧 reader。

在隔离的五节点测试集群上可复测正常落盘下的在线延迟：

```sh
cmake --build build --target fha_checkpoint_bench
./build/fha_checkpoint_bench 100 host1:port host2:port host3:port host4:port host5:port
```

工具创建新的测试 Root，预置约 16 MiB KV，在快照前、快照期间和完成后提交 16 并发写，输出业务延迟，并执行 GC、重新选主、完整 KV 读回校验。它不注入 I/O 延迟；`errors=0` 表示业务请求及校验成功，不能代替逐 RPC 超时 trace。
