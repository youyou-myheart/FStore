# FHA 测试覆盖

测试分为不需要网络的 C++ 单元测试、真实 bRPC 接口测试和进程级 onebox。具名用例中的矩阵会遍历多个故障位置或副本组合；矩阵组合数不等同于 CTest 测试目标数。

## 正常路径与故障路径

| 层次 | 测试文件 | 主要验证 |
| --- | --- | --- |
| 存储记录 | `tests/fha_storage.cpp` | 条件写与重试、二进制数据、精确容量和 offset 边界、封存、重启、完整记录损坏拒绝服务、不完整尾部截断、错误锁存 |
| 文件 I/O 故障 | `tests/fha_storage_faults.cpp` | 在真实 FileReplica 的系统调用边界注入错误，验证短写/EINTR 重试、空间不足及 fsync 失败后的确认和恢复行为 |
| Paxos | `tests/fha_paxos.cpp` | 选主、并发竞争、最高 accepted ballot 恢复、跨 slot 恢复、丢回复、缺失 chosen 标记、bootstrap 部分失败、容量耗尽和非法确认位图 |
| Manifest 与日志 | `tests/fha_manifest.cpp`、`tests/fha_manifest_faults.cpp` | 日志滚动、checkpoint 发布、接管复制与 Activation/Ready、旧主隔离、隐藏少数派尾部、读错误以及各持久化阶段中断 |
| KV FSM | `tests/fha_fsm.cpp` | Set/Batch Set 混用、二进制数据、连续 LSN、重复 apply、批次重复 key/容量边界、逐分配点失败时的原子性、快照恢复、排他游标扫描及线程归属 |
| Shard 与 FSM | `tests/fha_shard.cpp`、`tests/fha_fsm_shard.cpp`、`tests/fha_shard_faults.cpp` | 日志多数派成功后才 apply；apply/restore 失败隔离；follower 不回退、不重复执行；未激活时不应用；不同 quorum 间接管 |
| 参考模型 | `tests/fha_model.cpp` | 三个固定种子、360 步混合操作，使用真实 FileReplica，并逐步对照独立 KV 和 LSN 模型 |
| 选主计时 | `tests/fha_lease.cpp` | 启动等待、精确超时边界、重复/倒退进度、日志滚动、729 组进度顺序、截止时间和时长溢出 |
| 配置 | `tests/fha_control.cpp` | 默认值、合法边界、端点和桶映射、40 组非法配置、异常文件 |
| bRPC | `tests/fha_storage_rpc.cpp`、`tests/fha_control_rpc.cpp` | 响应协议校验、错误码、二进制 KV、shard 隔离、follower apply、快照接管、旧模式及失去多数派 |
| Blob 预规划与模式保护 | `tests/fmaster_blob_planner.cpp` | 零/多 Chunk 预规划不消耗旧序号、失败不修改结果和目录、健康/repair 检查、Space/PG/ID 校验、FSPACE05 重启保护、持久化失败和旧目录迁移边界 |
| Blob 复制目录 | `tests/fmaster_blob_catalog.cpp` | Blob/准确 ID/游标原子提交、请求去重、分页、PG 扩展后批次重试、快照接管、强读与陈旧读、跨 shard 唯一序号及布局/Space 不一致拒绝 |
| 进程级故障 | `tests/fha_onebox.py`、`tests/fha_lease_onebox.py`、`tests/fha_fsm_onebox.py` | 五个 FServer、两个 FMaster，SIGKILL/SIGSTOP/SIGCONT、真实 RPC 超时、旧主恢复、全进程重启 |
| Blob 进程级集群 | `tests/fmaster_blob_fha_onebox.py` | 五个 FServer、两个 FMaster、两个 shard，真实 Blob 分配/查询/分页/去重、主进程退出后接管、checkpoint 和全进程重启、3/5 与 2/5 行为 |

Paxos 分别在有/无 chosen 标记时遍历全部 `10 × 10` 种三副本 quorum 交集；Shard 再遍历 `10 × 10` 种三副本接管组合。只有两个可用副本时，测试要求拒绝提交，且 leader 不得提前 apply。

Manifest 故障矩阵先记录正常调用实际经过的存储边界，再逐个注入以下两种故障：

- 写入之前失败：该次操作没有产生新的持久化内容。
- 写入已经完成，但回复丢失：调用方不能确定是否成功，恢复可能采纳该条完整记录。

断言关注已确认前缀不能丢失、不能生成缺失的操作、未确认的少数派尾部不能提前进入 follower、失败代不能继续提交，以及新代恢复后能够续写。矩阵没有另写一份 Paxos 或 journal 编码实现来计算预期结果。

参考模型直接从测试输入更新一个独立 KV，不解码生产日志来生成预期值。它混合执行 Set、重复追尾、checkpoint、换主、FHA 对象重建、副本暂时失联和丢回复，并在每一步比较全部已知 key、缺失 key 与 applied LSN。失败消息包含 seed 和 step，可直接复现。

## 原子 Batch Set 与 Blob 目录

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

`fmaster_blob_fha_onebox` 在两个 FMaster 上分别创建一致的本地 Space/PG 配置，再让两个 shard 分别由不同 FMaster 主持。它通过真实 CLI/bRPC 检查默认查询与 `--stale`、分页、去重、PG 扩展、未登记 ID 拒绝和重启续分配。主进程被终止后显式 campaign 接管，保存 checkpoint 后终止并重启全部七个进程，再核对清单；随后依次停止两个、三个 FServer，检查 3/5 可提交、2/5 不得提前 apply，恢复副本后用原 request_id 重试。这里使用空 Blob 分配隔离元数据 quorum 与普通数据放置健康检查，不能据此声称所有 Chunk 文件已经创建，也不把此用例当作自动选主计时验证。

## 故障注入的范围

逐字节截断测试验证元数据记录格式的恢复规则，不表示某个文件系统一定以该粒度发生物理写入。系统调用包装验证程序收到短写或错误时的处理，不模拟断电后设备缓存的所有行为。进程暂停、退出和重启由 onebox 另行验证；这些测试不能替代实际设备掉电验证。

失败或超时也不表示“肯定没写进去”。测试分别检查当前 leader 没有提前 apply，以及后续恢复对完整不确定尾部的合法采纳。正常返回的 propose 必须已经完成多数派持久化和本地 apply。

## 运行

```sh
cmake --build build -j 4

# FHA 和 Blob 目录的 C++ 单元测试，不监听网络端口。
ctest --test-dir build -R '^(fha_|fmaster_blob_)' -L unit --output-on-failure -j 2

# FHA 和 Blob 目录回归，包含 bRPC 和实际进程集群。
ctest --test-dir build -R '^(fha_|fmaster_blob_)' --output-on-failure -j 2

# 只运行 Blob 进程级集群测试。
ctest --test-dir build -R '^fmaster_blob_fha_onebox$' --output-on-failure

# 仓库完整回归，保存测试报告。
python3 -B tools/run_tests.py --build-dir build --skip-build --jobs 2
```

文件 I/O 故障测试使用链接器 `--wrap`，只作用于对应测试程序，不修改生产系统调用路径。所有临时文件、监听端口及子进程均由测试创建和清理。
