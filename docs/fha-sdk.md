# 应用直接使用 FHA

应用可以用 [Go 包 fha](../bindings/go/fha) 或 [C ABI](../src/sdk/c/fstore_fha.h) 运行自己的复制状态机。每个应用进程打开同一组，持有一份本地 FSM。FHA 负责选主、租约、复制日志、追尾、Checkpoint 和恢复。命令与快照的编码由应用定义。已有 KV、Blob 客户端和 vecdb 的数据路径保持原样。

## 部署边界

- 一个组使用五个独立 FServer 作为投票和存储位置。应用节点只参与竞选和回放，比如两个应用进程加五个 FServer 即可验证主备。写入需 3/5 持久化确认。只有两个存储副本可用时无法继续提交。
- **动态拓扑订阅与在线换员（已支持）**：SDK 底层已切换为 `fha::RoutedStorage`，当配置 `Master` 时在 `Open` 与后台 `Tick`（每 5 秒）自动调用 `FMaster::ListPGs("metaspace")` 刷新 PG 路由与 `pg_epoch`，感知 PG 迁移；同时支持显式 `RefreshTopology`（`FSTORE_FHA_REFRESH_TOPOLOGY`）、在线换员 `ChangeMember`（`fstore_fha_change_member`）与成员查询 `Members`（`fstore_fha_members`）。
- **流式大快照（突破 64 MiB 上限）**：C ABI `snapshot_to` 直接流式写入 FHA `SnapshotSink`；Go 侧实现可选接口 `StreamingFSM`（`SnapshotTo / RestoreBegin / RestoreChunk / RestoreEnd`）即可进行任意大小快照的 `O(chunk)` 流式采集与恢复。
- **共享 OS 线程池（`fha.WorkerPool`）**：通过 `pool := fha.NewWorkerPool(N)` 并传入 `Options.Pool`，可将百级 `fha.Group` 复用至固定 `N` 条 OS 线程（同时严格保持单 Group 单线程归属不变量），不再受“每 Group 1 OS 线程”限制。
- 集群部署使用 `fha.Options{Master: addr, Group: name, ...}`，C 接口为 `fstore_fha_open`。首次注册时设置 `Provision: true`，由 FMaster 的 `ResolveFHA` 把名称、五个有序投票位置和全局 Shard ID 一起提交。注册后仍需显式 Bootstrap。其他节点和重启时使用默认的 `Provision: false`。
- 独立部署不设置 Master，必须在各进程指定相同的 `ShardID`（1 到 1,048,575）。运维负责在同一组存储节点上保证编号全局唯一。不要和集群自动分配的编号混用。组名与节点名是业务标识，不能用作物理文件名。

## 构建

依赖 Linux、C++20、bRPC、protobuf、Go 1.20+ 和 CGO。按 [Go SDK 构建说明](../bindings/go/README.md) 配置依赖。在 FStore 根目录执行以下命令。

```sh
cmake -S . -B build -DFSTORE_GO_EXECUTABLE="$(command -v go)"
cmake --build build -j4 --target fstore_c
cmake --install build --prefix "$PWD/build/sdk"
export CGO_ENABLED=1
export CGO_CFLAGS="-I$PWD/build/sdk/include/fstore"
export CGO_LDFLAGS="-L$PWD/build/sdk/lib -Wl,-rpath,$PWD/build/sdk/lib"
```

若 CMake 选择 lib64，按实际安装目录调整链接参数。部署时还需确保 bRPC 和 protobuf 可加载。外部工程引入 Go 模块 `github.com/youyou-myheart/FStore/bindings/go`，使用同一版本的头文件和动态库。可直接查看[可编译的 Go 示例](../bindings/go/fha/example_test.go)。

## Go 接口

```go
import "github.com/youyou-myheart/FStore/bindings/go/fha"

type register struct{ value []byte }

func (r *register) Apply(lsn uint64, data []byte) error {
    r.value = data
    return nil
}
func (r *register) Snapshot(lsn uint64) ([]byte, error) { return r.value, nil }
func (r *register) Restore(lsn uint64, data []byte) error {
    r.value = data
    return nil
}
```

以下片段在一个返回 error 的函数中运行。ctx 是 context.Context，voters 是 [5]string，provision 只在首次建组时由指定进程设置。已有组从 Open 开始即可追尾。示例指定主节点主动竞选，备用进程跳过 Campaign 并开启 AutoElection。

```go
state := new(register)
group, err := fha.Open(fha.Options{
    Master: masterAddr, Provision: provision,
    Group: "catalog-control", NodeID: nodeID, Voters: voters,
    AutoElection: standby,
}, state)
if err != nil { return err }
defer group.Close()
if provision {
    if err := group.Bootstrap(ctx); err != nil { return err }
}
if standby {
    // 此处运行服务循环，周期检查 Status，并在接管后处理业务。
    <-ctx.Done()
    return ctx.Err()
}
if err := group.Campaign(ctx); err != nil { return err }

done := group.ProposeAsync(ctx, []byte("v1"))
if result := <-done; result.Err != nil { return result.Err }
value, err := group.Read(ctx, func() ([]byte, error) { return state.value, nil })
if err != nil { return err }
_ = value
return group.Checkpoint(ctx)
```

| 接口 | 语义 |
|---|---|
| Open / Bootstrap | Open 建立本地实例，不保证网络可用。首次建组由一个节点显式 Bootstrap，检查全部五个投票位置。重启、超时、缺失副本都不能当作新建组的理由。 |
| Campaign / StepDown | 主动竞选会隔离上一代，恢复并应用已提交状态。StepDown 主动退主。开启自动竞选的节点之后仍可重新竞选。 |
| CatchUp / Status | Go 每 100 ms 驱动跟随或续约，也可以手动追尾。Status 返回本地角色、可读性、ConfigEpoch、Slot、LSN、最近的本地 Checkpoint LSN 和最近一轮后台错误。Follower 的 LastLSN 反映本地应用进度。 |
| ProposeAsync / Propose | 立即复制输入。异步接口返回可接收一次的结果通道，同步接口等待同一条路径。成功返回 LSN 时，日志已达多数派，且本地 Apply 已完成。 |
| ProposeInTermAsync | 提交时携带预期的 ConfigEpoch 和 Slot。在固定线程上进入原生提交前检查任期和读租约，防止旧任务在本进程重新当选后写入新任期。 |
| ReadTerm | 校验本地主节点的读租约，返回当前 ConfigEpoch 和 Slot。适用于由应用单独加锁的数据，读前读后各检查一次，任一失败或任期不同都要丢弃结果。 |
| ReadAsync / Read | 在同一组的固定线程上读取本地 FSM。读前、读后均校验角色、租约、应用进度和同一任期。返回数据在校验完成前复制。Follower 拒绝强读。 |
| Checkpoint | 由 Leader 显式发起。应用快照按 LSN 生成，原生 FHA 负责分段、校验和恢复。每轮 Leader 维护最多回收一个待清理的旧 Chunk。 |
| Close | 停止接纳新请求，排空已接受的操作，销毁原生实例后释放 Go 回调句柄。可并发重复调用。需要主动交接时先 StepDown。 |

Leader 仅在近期没有成功写入时补写续约日志。本地读租约为 500 ms。开启 AutoElection 后，Follower 约 1 秒未观察到进展，加上竞选抖动，才尝试原生选主。新主接管还受原生隔离、恢复和 1 秒保护期约束，不能承诺 1 秒完成切换。RPCTimeout 默认 100 ms，按整毫秒配置，手动模式上限 60 秒，自动竞选模式上限 100 ms。Status 用于有序观测，读取组内 FSM 仍走 Read。时钟约束见 [FHA 租约设计](fha.md)。

### 应用独立数据的任期检查

Go SDK 固定线程在没有在途提案、FSM 追平且本地主节点租约有效时，使用 `fstore_fha_read_window` 取得原生任期和时间边界并原子发布。每次提交第一条提案、执行控制操作或续约前先撤销快照，批次排空或控制操作结束后才重新获取。关闭时停止接纳。

`ReadTerm` 在调用线程读取快照，用 Linux `CLOCK_BOOTTIME` 检查发送时刻至截止时间的左闭右开区间，再复核快照指针。主机挂起时间也计入租期。读取快照和收到确认都不会延长租约。没有可用快照时通过固定线程的有序 Status 复核，仍须有有效快照才能通过。跟随者返回 `ErrNotLeader`，本地租约失效返回 `ErrNoLease`。

此接口不等待排在前面的新提案提交，不允许从其他线程访问组内 FSM。应用独立数据仍需自行同步，并在换主时封闭和恢复旧日志。C 调用方使用同一快照时也必须在原生组发生变化前撤销发布。更新 Go 绑定时需要一起更新头文件和动态库。

## 状态机和错误处理

1. Go 的 Apply/Restore 收到独立字节切片，可由 FSM 持有。Apply 必须确定性、原子执行。Restore 要替换整个状态，LSN 0 加空数据表示清空。相同 LSN 的 Snapshot 必须产生相同字节，遍历 map 要先排序。可选的 `Validate([]byte) error` 只检查格式，之前的写入此时可能仍在提交。
2. 命令长度为 1 到 `fha.MaxCommandBytes`。Go 等待队列有 2048 个位置，待完成命令负载合计上限 64 MiB，超限返回 ErrBusy。单份应用快照上限 64 MiB。自定义 FSM 的快照为同步采集，慢回调会阻塞本组提交、读取和续约。请勿在回调中重入本组、等待同组请求或执行外部副作用。
3. 队列中已取消的请求会跳过。提交后取消只影响等待，无法撤销持久化。同步调用超时后回调仍可能执行。网络错误、超时或 Apply 失败时，命令可能已经提交。使用可持久化的请求 ID，在 FSM 和快照内保留去重信息。Apply 失败会阻止本节点继续以原主身份服务，修复状态机后需要能重放同一条命令。
4. 用 `errors.Is` 区分 ErrNotLeader、ErrNoLease、ErrUnavailable、ErrConflict、ErrCorrupt、ErrFSM、ErrBusy、ErrInvalid、ErrClosed。SDK 不自动转发应用命令，不为其他 KV 或 Blob 写提供跨系统事务。对外部资源做 fencing 仍需要该资源自身校验任期。

## C ABI

把 `fstore_fha_options` 清零，填写 version、size、group、node_id、五个 voters、callback 和 user。使用 `FSTORE_FHA_ABI_VERSION`。所有操作、回调和销毁都在创建句柄的 OS 线程上进行。回调的输入只在调用期间借用，Snapshot 期间可多次调用 `fstore_fha_image_append` 复制片段。回调失败返回非零并填写 error.message，不能跨 C 边界抛出异常。

- `fstore_fha_open` 后用 `fstore_fha_control` 执行管控操作。C 调用方每 100 ms 在批次间驱动 TICK。
- `fstore_fha_submit` 复制命令并返回本地编号。`fstore_fha_poll` 按提交顺序取回结果，1 表示取到一个结果，需继续检查 result.error，0 表示无结果，-1 表示调用失败。wait 非零时可等待在途任务。
- 强读使用 `fstore_fha_read_begin`、复制本地查询结果、`fstore_fha_read_end`。任何检查失败都要丢弃数据。使用 `fstore_fha_inspect` 观测状态。控制操作或 `fstore_fha_close` 前必须收完所有结果。

## 验证

```sh
cmake --build build -j4 --target chunk_server fstore_fha_go_tests c_abi_test c_header_test
ctest --test-dir build --output-on-failure -R '^(c_abi|c_header|fha_go_sdk|fha_sdk_onebox)$'
```

五 FServer 用例使用隔离的临时数据目录，覆盖异步流水线、快照与追尾、自动接管、读租约过期、取消和并发关闭、Apply 失败重放，以及真实停止两台和三台 FServer 后的写入行为。
