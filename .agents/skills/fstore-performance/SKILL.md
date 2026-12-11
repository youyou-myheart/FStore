---
name: fstore-performance
description: 定位 FStore 吞吐或尾延迟回退、FHA RPC 超时，评估异步、polling、分桶、批量和流水线优化；以相同负载的基线、剖析及固定性能门槛验收。
---

# 性能与超时定位

先确定受影响链路与版本，再使用 [FHA RPC 验收](../../../docs/fha-rpc-performance.md)、[超时诊断](../../../docs/rpc-timeout-diagnostics.md) 和对应负载的 benchmark。一次慢请求或几轮复跑通过都不足以断定原因。

## 可比较的基线

- 记录 baseline/candidate commit、Release 构建参数、CPU/cgroup 配额、文件系统、内存、并发、请求尺寸、副本数、限流、sync 策略和运行背景。
- 固定业务语义与成功条件。逻辑字节吞吐和含副本字节吞吐分开；分配/路由/同步/读回是否纳入计时写清楚。
- 使用隔离的构建目录和测试数据。独占压测窗口，不和编译、CTest、另一轮压测同时运行。
- 保留失败轮次、原始结果、p50/p99/max、CPU 限速和各节点日志；按基准脚本的重复轮次、中位数与零错误要求判断，不只挑最好一轮。

```sh
FSTORE_BUILD_DIR=build
FSTORE_PERF_OUTPUT=/tmp/fha-gate-new-run
cmake --build "$FSTORE_BUILD_DIR" --target chunk_server fha_rpc_bench --parallel 4
python3 benchmarks/fha_rpc_gate.py "$FSTORE_BUILD_DIR" --rounds 5 --output "$FSTORE_PERF_OUTPUT"
```

输出目录必须是新目录。脚本还支持旧版本 server/client 同机交替对比，使用前查看 `--help`。

现有固定门槛为 Stat 单并发 **24,549/s**、4 KiB 读单并发 **18,401/s**、4 KiB 读 16 并发 **51,630/s**、4 KiB 写 16 并发 **9,677/s**、256 B 五副本日志写 8 并发 **4,104/s**。以仓库 gate 的实际定义为准，不把回退后的值换成基线。不同机器上的绝对门槛结果和同机相对回退分别报告。

## 用证据拆分延迟

区分客户端排队/序列化、连接与网络、服务端 admission、跨线程队列、owner 等待、pread/pwrite/fsync、结果交接和回收。排查“50/100 ms 为什么超时”时，把客户端 deadline、服务端到达/开始/结束以及迟到提交放在同一时间线上。

- 先检查队列跳转、往返通知、锁竞争、CPU 配额节流、慢盘和共享测试负载。
- 新增 I/O 队列保护网络线程的同时可能增加小 RPC 延迟；减少无必要的二次派发和结果交接，而不是取消磁盘隔离。
- 全局有序 Scan、Checkpoint/GC 的维护工作可能争用 owner；明确它是否与读写共用线程、锁、缓存和内存带宽。
- polling 测空闲 CPU、多个 owner 竞争和尾延迟；bRPC 连接复用/连接池另作实验。
- 批量“有多少取多少”、并发在途、乱序排序、切 LogChunk 等优化，始终保持无洞、提交次序、quorum 和失败重放边界。

一次改变一个可解释的因素，做能够推翻假设的实验。不能通过关闭 fsync、降低 quorum、提前 ACK、跳过 CRC、只拉长超时或隐藏错误来达到原验收条件。

## 输出与其他负载

输出具体热点、测量证据、修改如何减少成本、五项门槛结果、同机前后数据和剩余瓶颈。没有实测则写“尚未性能验收”。普通 Pool、PG 分布、恢复/切日志分别参考 [Pool](../../../docs/pool-performance.md)、[PG 分布](../../../docs/pg-distribution.md)、[切日志](../../../docs/fha-rollover-performance.md)、[容量恢复](../../../docs/capacity-performance.md)，不能用某一项微基准代替全链路结果。
