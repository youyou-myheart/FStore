# 异步业务接口

业务接口以 C++20 `async::Task<T>` 为主入口。原有同步方法保留调用签名，作为等待适配器；bRPC wire 协议、返回码、持久化和 quorum 规则不变。

## 接口范围

| 层 | 异步接口 |
|---|---|
| `ChunkClient` | `create_chunk_async`、`append_async`、`read_chunk_async`、`read_with_state_async`、`sync_chunk_async`、`freeze_chunk_async`、`delete_chunk_async`、`restore_chunk_async`；另提供 `seal_chunk_async` |
| `ReplicatedChunkClient` | 创建、追加、`append_once`、同步、指定长度 freeze、quorum 读、逐副本读，均有 `_async` 版本 |
| `SpaceChunk` / `SpaceClient` | Chunk 操作、Blob 创建/查询、分配/续分配、目录分页、路由查询、逻辑长度定稿，均有 `_async` 版本 |
| `meta::Client` / `master::Client` | 各 Blob/Chunk 目录 RPC 的 `_async`；`meta::Client` 还提供全部 KV RPC 的 `_async` |
| `meta::DistributedClient` | `PutAsync/DeleteAsync/WriteAsync/GetAsync/ScanAsync`；全部 Blob API 的 `_async`；路由冷启动和刷新也使用异步 RPC |
| `BlobWriter` | `create_async` 返回 `unique_ptr<BlobWriter>`；`append_async`、`close_async`；读取辅助函数为 `read_blob_chunk_async` |
| 业务 `meta::Shard` | 全部 Blob/KV 命令的 `_async`，拥有请求并返回独立响应 |
| `kv::DB` | `PutAsync/DeleteAsync/WriteAsync/GetAsync/ScanAsync` |
| `fha::Instance` / `ShardJournal` | `propose_async`、`append_async`；Instance 本地 FSM 查询为 `get_async/scan_async` |
| `fha::Replica` / `RpcReplica` | `create_async/create_journal_async/create_paxos_async/read_async/head_async/read_range_async/write_async/retire_journal_async` |

配置、选主、成员变更、checkpoint、修复调度、统计等管控命令允许同步执行。底层 FileReplica/ChunkStore 的本地 POSIX I/O 仍在固定存储线程执行，不等于采用 io_uring。FileReplica 和测试副本的默认 Task 适配器直接执行本地原语，生产 RpcReplica 覆盖为真正的异步 bRPC。

## 调用和驱动

Task 创建时立即开始执行。调用线程可以继续提交请求，通过 `co_await` 组合依赖；网络回调只投递完成节点，业务 continuation 在发起请求的固定 OS 线程执行。应用需要在该线程调用 `async::poll()`，或在最外层使用 `get()` 显式等待并驱动循环。无需为每条请求创建线程。

```cpp
chunkstore::ReplicatedChunkClient client(endpoints);
client.create_chunk_async(id, 1024).get(); // 显式同步边界

// 同一线程先提交有缺口的尾部，再提交前缀。调用本身不会等待缺口填补。
auto tail = client.append_async(id, 4, std::string("tail"), 1000);
auto head = client.append_async(id, 0, std::string("head"), 0);
head.get();
tail.get();

auto read = client.read_chunk_async(id, 0, 8);
while (!read.ready()) {
    chunkstore::async::poll(64); // 可与应用自己的工作循环合并
}
auto bytes = read.get();
```

等待循环只在进程中只有一个活跃的 OS owner Loop 时尝试最多 100 微秒轮询，随后使用原有通知等待；存在多个 Loop 时直接走通知，避免多个调用线程持续抢占 CPU。Loop 数量只在线程创建/退出时更新，不在每次完成时争用全局计数器。主动调用 `poll()` 仍由应用控制自己的调度策略。

正常 RPC 完成不再额外 `brpc::Join()`：bRPC 保证调用 `done->Run()` 前保存 call ID，回调可以销毁 Controller/Closure。回调最后只发布 owner 完成节点；Loop 的发布计数保证线程退出时邮箱仍存活到生产者完成通知。取消后也必须等到完成通知再销毁操作。`PendingWrite` 有独立的借用通知生命周期，仍保留 Join，不能把这项优化机械地套用到它。

同步 `append(...)` 等方法内部等待同一个异步实现。不要在 bthread 中驱动这些固定 OS 线程 Task；bthread 可以迁移。服务端 handler 使用回调分发接口，continuation 在原生工作线程执行。

输入字符串、请求 protobuf 和 IOBuf 引用由 Task 持有，原调用栈上的临时参数不会跨挂起悬空。`read_with_state_async` 可传单次在途调用的 `Cancellation`，它同样必须活到 Task 完成；取消只结束客户端等待，不撤销服务端操作。客户端/Chunk 句柄必须活到 Task 完成；Task 只能在创建线程消费和销毁，跨线程使用会被拒绝。每个结果只能取一次，错误在 `co_await/get()` 时抛出；部分入参检查可能在提交时直接抛出。

未完成 Task 的析构会在 owner 上等待完成，防止丢弃句柄后借用的客户端被提前释放。它不是取消接口，不能依赖析构实现无等待的 fire-and-forget。应用应持有 Task 并限制在途窗口。`BlobWriter` 是顺序写入器，必须等待一次 append/close 完成后再调用下一次；并发变更会明确拒绝。FHA Instance 的 propose 支持 owner 内并发调用、128 条批量聚合及 16 批在途；管控变更仍须排空业务提交，见 [流水写](fha-pipeline.md)。

## Blob / KV 异步行锁

写入在读取旧状态、验证去重结果和 `propose` 之前取得内存行锁，持有到日志 quorum 成功并完成 FSM apply。后来的同一行请求把等待节点注册到该锁上，然后挂起协程，把线程交还给事件循环；不会等待条件变量，也不会忙等。操作成功或抛出异常都会释放锁，并向 owner 投递下一个等待者。交接期间锁仍属于队首，后来者不能插队。最后一个操作释放后删除内存锁记录，不写持久化元数据。

- Blob：创建锁住序号分配器、名称索引和 request_id；续分配、Chunk 长度定稿锁住所属 Blob，续分配同时锁住 request_id。锁覆盖 revision、chunk_count、cursor 的整个读改写过程。
- KV：Put/Delete 按完整 key 加锁，WriteBatch 对所有 key 排序、去重后依次取锁；有 request_id 时同时保护去重记录。排序保证多个批次以相反顺序列出 key 时不会死锁。FIFO 是每把锁的等待顺序，不保证无关行之间的全局先后顺序。
- `kv::DB` 还按实际存储 key 保护全部批次，包括直接使用 DB 的调用者。不同行可并发进入 FHA 的批量流水线；FHA 依次分配 LSN 和 offset，允许最多 16 批在途，提交和 apply 仍按序推进。KV 去重回执在入队编码时使用实际分配的 LSN，避免并发写使预估 LSN 失效。
- 行锁表分成 64 个 owner 本地桶，哈希冲突只共用桶，不共用行锁。等待节点内嵌在协程帧中；锁记录和协程均在固定 OS owner 线程申请、恢复、释放。锁表本身不需要跨线程 mutex。

读不获取写行锁，只读取已 apply 的状态，继续遵守原有 leader/lease 检查。异步返回 Task 表示请求已开始执行或排队，不表示写成功；调用者必须 await/get 取得结果。写失败不撤销已经提交的日志，排队请求在获得锁后重新检查主状态。

## 服务端和内存归属

MetaChunkService 使用启动时预分配的有界描述符，原子位图管理槽位，MPSC 队列分发。handler 校验和入队后立即返回；同一 Chunk 的读写由固定 OS owner 执行文件操作、复制到框架响应并完成 RPC。临时字符串/读缓冲在该 I/O worker 销毁，不再等待 handler 消费结果和第二次释放确认。

FMeta 的数据 handler 使用同样的单向分发，每组 shard 最多占用 2048 个异步描述符。固定 owner 可以同时驱动多条 `Shard → KV → FHA → 日志 quorum → FSM apply` 业务协程；写行冲突按上述规则挂起，等待 I/O 时仍可处理读请求。队首管控命令、到期的维护任务先停止接纳后续业务，排空已开始的业务，再执行选主、checkpoint、去重 GC 等操作，避免改变正在提交的状态。同步管控适配器也遵守这个屏障。

FMeta 的运行时 admission 计数保留到异步完成，配置变更会先排空这些调用。异步回调只归还计数，不携带跨线程析构的业务闭包。网络关闭时先 Stop/Join，再销毁服务并 join 工作线程。MetaChunkService 的进程级描述符数组由创建它的启动线程最终释放；ShardService 的描述符池由各自 shard worker 创建和销毁，包含运行中的 FMeta 重配置。

SDK 多副本读取取消未使用的请求后，在 owner 上消费取消完成并回收 coroutine/请求对象，避免最后一个网络回调销毁共享 Batch。已有普通 FServer、共享缓存等尚未完成 owner 生命周期改造的路径仍列在 [线程内存约束](thread-memory.md)，不能把本次改造理解为全进程已经满足同线程释放或无锁。

## 不变的结果边界

- FHA 写入仍须 3/5 持久化且 FSM apply 成功。异步提交不提前确认。
- 普通多副本追加仍要求全部副本；指定长度 Freeze 仍要求严格多数。BlobWriter 任一追加失败仍走旧 Chunk 定稿与切 Chunk 流程。
- 普通 Chunk 读取先读一个副本；只读状态直接返回，否则并发读取其他副本，任一个只读结果或一致的 quorum 即可满足。逐副本读仍返回所有地址的独立结果。
- 客户端超时不撤销服务端已接收写入，迟到的结果仍可能持久化。SDK 不因改用 Task 而盲目重试模糊失败。
- KV 强读仍在 FSM 前后检查角色、lease 和 term；Blob 强读保留读取前检查。

测试覆盖 owner 线程恢复/析构、通知竞争、异常、嵌套驱动、未完成 Task 排空、真实 bRPC 超时和迟到写入、同线程并发与乱序追加、生命周期命令、quorum/frozen 读取、BlobWriter 切 Chunk、KV/Blob 主备接管；行锁覆盖 FIFO 交接、多行反序、二进制 key、失败释放、批次输入生命周期、Blob 并发续分配/定稿、并发 request_id 去重与实际 LSN。RPC 用例暂停五副本写入响应，验证等待 quorum 时同一 owner 仍能完成读取，且不会读到未提交数据。
