# FServer 的固定 Chunk 线程

FServer 服务运行期间，一个 Chunk 的存储操作始终由同一个 OS 工作线程执行。空闲、负载变化、删除后恢复不会改变归属。重启后重新建立绑定；不承诺两次进程的 OS TID 相同，也不是每个 Chunk 新建一个线程。

普通 Chunk 先用 `hash(完整 Chunk ID) % 4096` 定位桶，桶首次访问时轮转绑定工作线程，此后不再改变；这种方式减少少量 Chunk 直接对线程数取余时的集中碰撞。热路径只读取已有绑定，不再做负载扫描或请求计数 CAS。FHA 元数据使用 `FileReplica::metadata_bucket(id) % owner_count`。两个命名空间各有固定线程池，线程数不在运行期间改变。属于同一个 owner 的多个 Chunk 共用该线程。

## 操作路径

- 普通 Chunk 的 Create、Append、Read、Sync、Freeze、Seal、Delete、Restore 同路由。连续追加仍支持聚合，缺口请求仍按客户端截止时间挂起；等待缺口不占住线程。
- FHA 的 Create、Stat、Read、条件写、关闭和退休进入同一 owner。没有独立读池；条件写的 offset 检查、持久化和长度发布仍保持原语义。
- 存储层入口再次检查归属，后台直接调用也通过借用描述符转交 owner。正常 RPC 已在 owner，直接执行，不增加第二次队列跳转。
- PG 枚举、Fence 和复制协调在独立协调线程执行；单 Chunk 检查、摘要读取、源快照读取/关闭、接收块写入/安装以及超时会话清理回到该 Chunk 的 owner。
- 回收站线程负责扫描和限流等待；每个过期 Chunk 的检查、物理删除和对应目录同步交给 owner。启动扫描在服务接收请求之前执行。

复制源等待目标 RPC 时不占用源 Chunk 线程，否则两个节点同时向对方复制同 owner 的 Chunk 时会相互等待。内部同步维护调用也禁止一个 owner 等待本池另一个 owner；调用者须退回协调线程。存储层锁在转交之后获取，避免持锁跨线程等待。

RPC handler 仍异步返回；网络接收、协议解析、限流调度和响应发送可以在其他线程。这里固定的是 Chunk 存储操作，并非把网络协议栈也放在一个线程上。没有采用 io_uring；执行 POSIX I/O 的 owner 遇到慢磁盘时，归属它的其他 Chunk 也会排队。

## 队列与关闭

元数据描述符启动时预分配，以原子位图领取和归还槽位，MPSC 队列交给固定消费者；每个 owner 的请求数/字节上限继续包含排队和执行中的请求，超额立即拒绝。后台同步维护使用调用者栈上的借用描述符，完成后才销毁，不新增跨线程删除的堆闭包。

先 Stop/Join RPC 服务，再停止并 join 复制、回收和会话清理协调线程，最后停止 owner。这样后台任务不会向已经退出的 owner 投递清理操作。

固定执行线程是内存归属改造的基础，但还不代表全部对象均在分配线程释放。普通 RPC 描述符、自定义读 attachment、共享索引的启动扫描和最终析构等差距仍见 [线程内存约束](thread-memory.md)。

## 参数和验证

`--meta-io-workers` 配置元数据 owner 数。兼容参数 `--meta-read-workers=N` 现在只增加 N 个读写共享的固定 owner，默认 0；不再建立独立读池。MetaService 默认在同一 owner 连续完成短读后的空闲期轮询最多 50 μs，多个 owner 交替完成读批次时跳过本次轮询；同一服务最多一个轮询线程，写入 fsync 后不忙等。

普通 `--poll-workers=N` 只改变前 N 个 owner 的等待方式，不改变 Chunk 的映射；一个热点 Chunk 未映射到这些线程时不会享受轮询。启用轮询不再使请求优先迁往空闲轮询线程。

`chunk_owner_test` 通过真实 bRPC 和文件系统调用记录 OS TID，覆盖读写、空闲后继续请求、同 owner 慢写、其他 owner 继续服务、双向复制、摘要、元数据复制和两类回收站 TTL 清理。`fha_storage_rpc_io_test` 覆盖队列上限、超时后的存活请求、CAS 顺序与关闭排空。性能使用 [FHA 五项基准](fha-rpc-performance.md) 单独测量，不与编译/CTest 并行。
