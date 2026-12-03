# FHA 测试覆盖

测试分为不需要网络的 C++ 单元测试、真实 bRPC 接口测试和进程级 onebox。具名用例中的矩阵会遍历多个故障位置或副本组合；矩阵组合数不等同于 CTest 测试目标数。

## RPC 超时与失败诊断

`fha_control_rpc` 的手动选主集群使用生产配置的默认 `rpc_timeout_ms=1000`，不再按 Chunk 容量给小 Chunk 设置 50 ms 超时。这个测试包含真实 fsync；曾在原始二进制 KV／快照接管场景连续运行的第 5 轮观察到五个副本同时返回 `E1008: Reached timeout=50ms`，导致 Journal 正确拒绝 quorum 提交。功能测试不应把 50 ms 磁盘延迟当作正确性前提。

进一步的阶段计时确认：这五个 MetaService 是同一进程内的服务对象，共用 bRPC 调度器和 `/tmp` 文件系统，并非五台独立机器。恢复原来的 50 ms 参数、未注入 I/O 延迟时，一批 21 字节心跳写入中，首副本的 `pwrite` 阶段为 0.019 ms、`fsync` 为 84.907 ms；其他四个请求进入 handler 前分别等待约 50.2、50.5、50.5、83.3 ms。该批 Chunk 锁等待均小于 0.001 ms，采样期间 CPU cgroup 没有限流。

另一批后台心跳中，前三个副本分别在 0.727、0.976、1.340 ms 内完成服务端回复 closure，客户端却在 67.975～68.998 ms 才执行超时回调；同批第四个副本的 `fsync` 为 64.786 ms。内核采样观察到 `fsync` 的 `submit_bio_wait` 等块 I/O 等待。当前 bRPC 1.14.1 默认单个 event dispatcher，通过 urgent bthread 分发、可在处理链路内直接调用服务方法；修复前 MetaService 在该方法中同步执行文件 I/O，会将 I/O 长尾传递到同进程网络事件与回调的调度。不能将五个超时解释成五块独立物理盘同时变慢，也不能将增大测试超时视为性能修复。当前证据只定位到虚拟机内文件系统/块 I/O 等待和网络处理延迟，尚不能解释宿主机或物理介质的具体抖动原因。

调度级诊断进一步记录了同一 event-dispatcher bthread 的入队和重新运行：`EventDispatcher → Socket::OnInputEvent → TaskGroup::start_foreground` 切到服务处理任务时，原 dispatcher 通过 `priority_to_run` 回到高优先级队列。此版本的 `TaskControl::push_priority_queue` 只入队，没有 `signal_task` 通知。实测 dispatcher 入队后等待 22.155 ms，期间同一 OS 线程在服务请求的 `fsync` 中等待 22.017 ms，直到该 I/O 返回才恢复 dispatcher。

仅在独立诊断程序中给这条入队路径补 `signal_task(1, tag)`，dispatcher 排队 P99 从 1.188 ms 降到 0.083 ms；但一次真实存储长尾仍使五个副本的 `fsync` 同时达到 178.954～180.721 ms。另一个 shard 的并发写加入后，至少八个 bRPC 工作线程同时阻塞在 `fsync`，dispatcher 又等待 148.657 ms，异步超时回调也延迟到 150～180 ms。这说明唤醒通知和隔离阻塞 I/O 是两个不同问题。该对照不是等负载性能承诺：基线完成 15 轮，补通知版本在第 7 轮因真实超时失败，且后者遇到了更长的底层 I/O 等待。没有把诊断补丁安装到生产 bRPC。

把五个服务对象替换为五个独立的真实 FServer 进程、仍使用 50 ms RPC 超时且不补调度唤醒后，一次失败的客户端超时回调能在 50.113～50.183 ms 执行。该次子进程结束时未导出服务端计时，不能据其断定具体 `fsync` 时长。改为正常退出并导出全部进程计时的下一轮完成 10 个场景、4200 次异步写：客户端 dispatcher 排队 P99 为 0.068 ms，服务端完成到客户端回调 P99 为 0.273 ms，最长 `fsync` 为 16.977 ms，无超时。这些进程仍共用宿主存储，且本轮未再覆盖超过 50 ms 的同步长尾，因此不能宣称进程隔离已消除存储超时。

修复将 MetaChunkService 的全部八种存储 RPC 接入有界固定 OS 线程队列，handler 让出 bRPC 工作线程等待结果，没有安装上述调度器诊断补丁。新增 `fha_storage_rpc_io` 在同一进程启动真实 bRPC 服务，在实际 `fsync` 边界用测试专用链接包装暂停 12 个存储线程，超过该测试设置的 8 个 bRPC 工作线程。保持 I/O 暂停期间必须收到另一服务的正常回复和全部 50 ms 写请求的超时回调；不依赖精确的毫秒级调度断言。解除暂停后核对迟到写入及相同 offset 重试不会重复追加。

该用例另行验证每线程请求数/字节预算包含执行中和排队的任务，超额请求没有写盘副作用；同 Chunk FIFO、CAS 冲突、异常后额度回收；以及带在途和排队写入的 Stop/Join 排空和重新打开文件校验。暂停仅用于并发关系回归，不把注入时长当成真实设备性能或原始故障复现。存储本身超过 50 ms 时写请求仍然应该超时，不能通过提前 ACK 或减少 fsync 消除这种超时。

Journal 的 create/append quorum 错误会携带 Chunk ID、当前逻辑 offset，以及各副本首次退出写集合的原因（每项最多 128 字节）。这些原因在 owner 线程记录和释放，正常成功路径不构造错误字符串。`fha_manifest` 验证逐次失去副本时保留先前原因，且不足三个 ACK 不推进已提交 LSN。

生产 RPC 默认值、3/5 quorum、失败副本退出当前 Chunk 写集合及失去 quorum 后隔离当前代的语义不变。`fha_lease_onebox` 继续使用原来的 100 ms 自动选主 RPC 预算，通过 SIGSTOP 触发真实超时，检查两个超时副本下继续提交、三个超时副本下拒绝提交以及恢复接管。

```sh
ctest --test-dir build -R '^(fha_control_rpc|fha_lease_onebox)$' --output-on-failure -j2 --repeat until-fail:10
```

## 正常路径与故障路径

| 层次 | 测试文件 | 主要验证 |
| --- | --- | --- |
| 存储记录 | `tests/fha/fha_storage.cpp` | 条件写与重试、二进制数据、精确容量和 offset 边界、封存、重启、完整记录损坏拒绝服务、不完整尾部截断、错误锁存 |
| 文件 I/O 故障 | `tests/fha/fha_storage_faults.cpp` | 在真实 FileReplica 的系统调用边界注入错误，验证短写/EINTR 重试、空间不足及 fsync 失败后的确认和恢复行为 |
| Paxos | `tests/fha/fha_paxos.cpp` | 选主、并发竞争、最高 accepted ballot 恢复、跨 slot 恢复、丢回复、缺失 chosen 标记、bootstrap 部分失败、容量耗尽和非法确认位图 |
| Manifest 与日志 | `tests/fha/fha_manifest.cpp`、`tests/fha/fha_manifest_faults.cpp` | 日志滚动、checkpoint 发布、接管复制与 Activation/Ready、旧主隔离、隐藏少数派尾部、读错误以及各持久化阶段中断 |
| KV FSM | `tests/fha/fha_fsm.cpp` | Set/Batch Set 混用、二进制数据、连续 LSN、重复 apply、批次重复 key/容量边界、逐分配点失败时的原子性、快照恢复、排他游标扫描及线程归属 |
| 复制 KV API | `tests/kv/replicated_kv.cpp` | Put/Delete/有序 WriteBatch、缺失与空值区分、强读屏障与 Local 读、分页、快照接管、旧主隔离、丢持久化确认后的整批恢复、容量与 owner 线程保护 |
| FHA Instance 与 FSM | `tests/fha/fha_shard.cpp`、`tests/fha/fha_fsm_shard.cpp`、`tests/fha/fha_shard_faults.cpp` | 日志多数派成功后才 apply；apply/restore 失败隔离；follower 不回退、不重复执行；未激活时不应用；不同 quorum 间接管 |
| 参考模型 | `tests/fha/fha_model.cpp` | 三个固定种子、360 步混合操作，使用真实 FileReplica，并逐步对照独立 KV 和 LSN 模型 |
| 选主计时 | `tests/fha/fha_lease.cpp` | 启动等待、精确超时边界、重复/倒退进度、日志滚动、729 组进度顺序、截止时间和时长溢出 |
| 配置 | `tests/shard/fha_control.cpp` | 默认值、合法边界、端点和桶映射、40 组非法配置、异常文件 |
| bRPC | `tests/fha/fha_storage_rpc.cpp`、`tests/shard/fha_control_rpc.cpp` | 响应协议校验、错误码、二进制 KV、shard 隔离、follower apply、快照接管、旧模式及失去多数派 |
| Blob 预规划与模式保护 | `tests/common/fmaster_blob_planner.cpp` | 零/多 Chunk 预规划不消耗旧序号、失败不修改结果和目录、健康/repair 检查、Space/PG/ID 校验、FSPACE05 重启保护、持久化失败和旧目录迁移边界 |
| 业务 Shard → KV → FHA | `tests/fmeta/fmaster_blob_catalog.cpp` | Blob/准确 ID/游标原子提交、请求去重、分页、PG 扩展后批次重试、快照接管、强读与陈旧读、跨 shard 唯一序号及布局/Space 不一致拒绝 |
| 进程级故障 | `tests/integration/fha_onebox.py`、`tests/integration/fha_lease_onebox.py`、`tests/integration/fha_fsm_onebox.py` | 五个 FServer、两个 FMaster，SIGKILL/SIGSTOP/SIGCONT、真实 RPC 超时、旧主恢复、全进程重启 |
| Blob 进程级集群 | `tests/integration/fmaster_blob_fha_onebox.py` | 五个 FServer、两个 FMaster、两个 shard，真实 Blob 分配/查询/分页/去重、主进程退出后接管、checkpoint 和全进程重启、3/5 与 2/5 行为 |
| Blob 自动接管 | `tests/integration/fmaster_blob_failover_onebox.py` | 五个 FServer、两个 FMaster；逐字段核对 Blob 和完整 ID 清单，最后一次分配确认后立即 SIGKILL，自动接管后查询、重试和续分配，旧主追尾恢复及第二次切换；按副本核对实际 Chunk 内容 |

Paxos 分别在有/无 chosen 标记时遍历全部 `10 × 10` 种三副本 quorum 交集；Shard 再遍历 `10 × 10` 种三副本接管组合。只有两个可用副本时，测试要求拒绝提交，且 leader 不得提前 apply。

Manifest 故障矩阵先记录正常调用实际经过的存储边界，再逐个注入以下两种故障：

- 写入之前失败：该次操作没有产生新的持久化内容。
- 写入已经完成，但回复丢失：调用方不能确定是否成功，恢复可能采纳该条完整记录。

断言关注已确认前缀不能丢失、不能生成缺失的操作、未确认的少数派尾部不能提前进入 follower、失败代不能继续提交，以及新代恢复后能够续写。矩阵没有另写一份 Paxos 或 journal 编码实现来计算预期结果。

参考模型直接从测试输入更新一个独立 KV，不解码生产日志来生成预期值。它混合执行 Set、重复追尾、checkpoint、换主、FHA 对象重建、副本暂时失联和丢回复，并在每一步比较全部已知 key、缺失 key 与 applied LSN。失败消息包含 seed 和 step，可直接复现。

## 原子 Batch Set 与 Blob 目录

复制 KV 的 Put/Delete 混合批次另外覆盖重复 key 的最后操作生效、删除不存在 key、删除全部 key 后非零 LSN 的快照恢复、损坏的操作类型及 Delete 非空 value 拒绝。逐分配点故障注入要求失败时 Delete 和 Put 都不生效，成功时整批一个 LSN。旧的纯 Put 批次与历史编码逐字节相等；checkpoint 校验最后一次 Delete 对应的 key 必须不存在。FMaster Blob 目录测试通过 `kv::DB` 运行，自动接管 onebox 覆盖迁移后的业务链路。

`fha_fsm` 对 batch 同时更新已有 key 和插入新 key，验证只消耗一个 LSN、相同末条命令可重复 apply、旧 Set 编码继续兼容。测试拒绝空批次、重复 key、伪造条数、截断/损坏内容和超过总容量的命令，覆盖 4096 项上限。快照恢复逐项校验最后一批 key/value，与实际 KV 不一致时整体拒绝。前缀扫描覆盖二进制 key、空 key、无游标与空字符串游标的区别、排他分页及查询越界。

内存失败测试只在当前测试线程开启 `operator new` 故障预算，依次让 batch apply 的每一个准备阶段分配失败。每次 `bad_alloc` 后比较完整快照和 applied LSN，要求没有任何部分更新；预算足够时则要求整批生效。该替换仅链接到 FSM 测试程序，不改变生产分配器。

Blob 目录测试分别检查以下业务约束：

- `CreateBlob` 一次提交序号、Blob、首批准确 ID 和重试记录；`AllocateBlobs` 可以创建空清单，之后从持久化游标续分配。
- 同一 request_id 与原参数重试返回原结果，参数不同则拒绝；新增 PG 绑定后，旧游标和原数量仍重放旧 ID，不重新规划另一批。
- Chunk 清单按哈希游标分页；合法格式、合法 PG 内但从未登记的 ID 不能通过 `LocateChunk`。
- follower 必须显式选择允许陈旧读取；默认查询要求 leader 建立读取屏障，旧 leader 被隔离后不能继续返回强读或提交。
- checkpoint 和接管恢复 Blob 数量、准确 ID、游标及去重记录；少数派失败不提前 apply，后续恢复可合法采纳完整的不确定批次，重试不重复发号。
- 两个 shard 按固定 hash 桶分配互不重复的 48 位 seq_id；布局、Space ID 或规格改变时拒绝访问，非法请求不推进分配器。

预规划测试另外验证：FHA 模式禁止旧分配器和 PG 解绑；`FSPACE05` 所有权标记在重启、遗漏 FHA 启动配置后仍生效；模式写盘失败后停止继续操作；文件格式与所有权字段不一致时拒绝加载；已有旧式序号预留必须显式迁移，不能从预留段猜测 Blob 清单。

`fha_control_rpc` 还通过真实 bRPC handler 并发交替发送参数冲突和正常重试，随后提交新 Blob，验证错误路径不会终止进程或重复分配。控制层在等待 owner 释放结果前退出 `catch`，通过 `exception_ptr` 在等待后重新抛出，避免 bthread 跨 OS 工作线程恢复时破坏 C++ 的线程局部异常状态。

`fmaster_blob_fha_onebox` 只在配置主节点创建 Space 和绑定 PG，等待备节点从 FHA 同步；两个 Blob shard 分别由不同 FMaster 主持。它通过真实 CLI/bRPC 检查默认查询与 `--stale`、分页、去重、PG 扩展、未登记 ID 拒绝和重启续分配。主进程被终止后显式 campaign 接管，保存 checkpoint 后终止并重启全部七个进程，再核对清单；随后依次停止两个、三个 FServer，检查 3/5 可提交、2/5 不得提前 apply，恢复副本后用原 request_id 重试。这里使用空 Blob 分配隔离元数据 quorum 与普通数据放置健康检查，不能据此声称所有 Chunk 文件已经创建，也不把此用例当作自动选主计时验证。

`fmaster_blob_failover_onebox` 则启用自动选主，全程不调用 `campaign`。它先比较主备 Blob 的全部字段与分页后的准确 ID 清单，再在最后一次分配取得成功回复后立即杀掉主节点；不会等待该次操作先进入 follower 内存。新主需要从多数派日志恢复该次操作，随后继续强读、新建 Blob、追加分配及去重重试，重试不得增加业务 LSN。测试记录从发出 SIGKILL 到观察到 leader、首次成功读取和首次成功写入的时间，并检查重启旧主追尾和第二次自动切换。第二次先 SIGSTOP 备节点并确认进程已暂停，再让主节点完成最后一笔分配，杀掉主节点后 SIGCONT 备节点，确保覆盖内存 FSM 确实落后的恢复场景。真实 Chunk 样本分别通过三个副本读取并按字节比较，切换后用新主返回的路由继续读写。

自动接管测试保持五个 metadata 投票节点可用。新主接管后继续绑定 PG，两次重新加入前都删除旧主整个本地目录并移除 `--config`，比较恢复后的拓扑、Space、PG 和备份文件字节一致性；还检查备节点拒绝配置写。CLI 在接管后显式连接新主地址，因此验证的是备节点能够恢复并继续服务，不代表 SDK 已实现自动发现新主或透明重试。测试耗时是本机该次样本，不能作为故障切换时延承诺。

`fmaster_configuration` 新增六组配置测试：FHA 提交先于备份、空目录重建和重启等待 FHA、quorum 失败不发布、已提交但回复丢失后的刷新、FHA 已提交但本地备份写失败后重启恢复、版本/布局冲突和所有权标记、owner try-lock 避免等待环，以及故障时间/修复进度复制。进程级 Blob quorum 测试同时验证 2/5 可用时配置修改失败且备份不变。

用户/内部操作新增验证：

- `fha_fsm_shard` 用带计数的 FSM 验证 Put、Delete、重复 key 的 WriteBatch 均进入 apply，心跳、checkpoint barrier、退主不进入 apply；追尾重复读取不重复执行，checkpoint 后的用户 LSN 连续。
- `fha_manifest` 验证内部记录导致的 LogChunk 滚动、退主后禁止追加、新代恢复续写，以及带正确 CRC 的未知操作、错误控制 LSN/载荷、退主后还有记录都被拒绝。
- `fha_shard_faults` 分别在 barrier/退主持久化前失败、持久化后丢失全部确认，要求停止主写、不调用用户 apply；checkpoint 意图不能被误认为已完成快照，接管后仍能恢复用户数据。
- 原 checkpoint 逐持久化边界故障矩阵自动覆盖新增 barrier；`fha_control_rpc` 检查退主 RPC 的成功、非主拒绝、失去多数派仍本地退主及新主续写；`fha_fsm_onebox` 通过实际 CLI 退主、接管并继续复制用户数据。

## 故障注入的范围

逐字节截断测试验证元数据记录格式的恢复规则，不表示某个文件系统一定以该粒度发生物理写入。系统调用包装验证程序收到短写或错误时的处理，不模拟断电后设备缓存的所有行为。进程暂停、退出和重启由 onebox 另行验证；这些测试不能替代实际设备掉电验证。

失败或超时也不表示“肯定没写进去”。测试分别检查当前 leader 没有提前 apply，以及后续恢复对完整不确定尾部的合法采纳。正常返回的 propose 必须已经完成多数派持久化和本地 apply。

## 运行

```sh
cmake --build build -j 4

# FHA 和 Blob 目录的 C++ 单元测试，不监听网络端口。
ctest --test-dir build -R '^(fha_|fmaster_blob_|fmaster_configuration)' -L unit --output-on-failure -j 2

# 复制 KV API 与 FSM 的 Put/Delete、原子性和恢复。
ctest --test-dir build -R '^(replicated_kv|fha_fsm)$' --output-on-failure

# FHA 和 Blob 目录回归，包含 bRPC 和实际进程集群。
ctest --test-dir build -R '^(fha_|fmaster_blob_|fmaster_configuration)' --output-on-failure -j 2

# 只运行 Blob 进程级集群测试。
ctest --test-dir build -R '^fmaster_blob_fha_onebox$' --output-on-failure

# 自动主备切换，保留各进程日志和 JSON 测试结果到指定目录。
FSTORE_TEST_ARTIFACT_DIR=/tmp/fstore-blob-failover \
  ctest --test-dir build -R '^fmaster_blob_failover_onebox$' -V

# 仓库完整回归，保存测试报告。
python3 -B tools/run_tests.py --build-dir build --skip-build --jobs 2
```

文件 I/O 故障测试使用链接器 `--wrap`，只作用于对应测试程序，不修改生产系统调用路径。测试默认清理临时目录并停止子进程；自动接管测试指定 `FSTORE_TEST_ARTIFACT_DIR` 时保留现场和结果文件，仍会停止所有进程。
