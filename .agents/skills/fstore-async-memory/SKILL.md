---
name: fstore-async-memory
description: 修改 FServer、FMeta、FHA、SDK 的异步读写、行锁、队列、polling、对象池和线程归属时使用；检查固定 OS owner、同线程申请释放、背压、超时取消和关闭排空。
---

# 异步与线程内存

先读 [异步接口](../../../docs/async-data-path.md)、[固定 Chunk 线程](../../../docs/chunk-owner.md)、[线程内存约束](../../../docs/thread-memory.md)。这些文档包含现有覆盖范围和未解决差距；检查实际调用路径后再声明保证。

## 画清一条请求

列出 RPC 接收 → admission/限流 → Chunk 或 Shard owner → 存储/FHA → 完成通知 → 回收。标明每一步的 OS 线程、持有资源、挂起点、唤醒和有界队列。

- 所有非管控业务以异步接口为主；保留的同步 API 只在明确的最外层调用同一异步核心。
- 同一个 Chunk 在一个进程生命周期内固定 owner，所有前台与后台单 Chunk 操作走相同路由；不是每个 Chunk 建一条线程。
- bthread/goroutine 可能迁移，不能代替固定 OS owner。Go C ABI 桥按 SDK 契约固定 owner，框架自身内存单独说明。
- 异步返回句柄不表示写成功；await/get 后仍按原来的持久化、quorum 和 FSM apply 条件确认。

## 内存与退出

为请求帧、任务节点、缓冲区、容器节点、文件版本和自定义 attachment 指定创建/析构 owner。移动闭包、shared_ptr 或换对象池并不会自动改变归属。

- 异线程最后一个使用者只发布归还通知；对象、动态成员和底层 free 在 owner 执行。
- 回收通知不能因队列满而丢失或回退到异线程 delete；通知节点尽量内嵌。慢回调通过在途数/借出字节背压控制。
- RPC 超时/取消/调用 done 不等于 transport 已经不再引用缓冲区；等待真实完成。
- 退出先停止接纳，维持网络完成与 owner 循环，排空借用和回收，再销毁池并 join；核对 outstanding 归零。
- 控制块、异常路径、超时清理、后台修复和回收站物理删除也纳入检查。回收通知不应被数据面的 8:1:1 流量额度阻塞。

## 行锁、分桶与等待

Blob/KV 的读改写在读取旧值及 propose 之前取得行锁，持有到提交并 apply；等待者注册 continuation 后挂起，解锁交给队首。多 key 排序去重，失败释放，防止后来者插队与死锁。

Chunk 元数据、FSM、行锁的分桶应保留原子批次与有序 Scan 语义。测量哈希、跨桶合并扫描和后台维护的成本，不能把“增加桶数”直接当成性能提升。

同步本地 POSIX I/O 可以在固定存储 worker 中执行，不能搬回 RPC 分发线程。禁止一个 owner 持锁等待同池另一个 owner；复制协调在协调线程等待网络，单 Chunk I/O 回 owner。polling 是工作线程的等待方式，与 bRPC 连接池是两件事。

## 验收

覆盖实际 OS TID、相同 Chunk 空闲后归属、双向复制、quorum 提前返回、最后一次异线程引用、取消/迟到完成、停机排空和压力背压。记录吞吐、P99、队列长度、借出字节与停止时间。用 [测试](../fstore-testing/SKILL.md) 和 [性能](../fstore-performance/SKILL.md) 验证，明确局部保证，保留尚未完成的生命周期问题。
