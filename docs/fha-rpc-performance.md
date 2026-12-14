# FHA RPC 性能验收

以回退前的绝对吞吐作为验收线，不使用回退后的数值替代基线。五项均通过才算通过；功能测试和性能验收独立运行。

| 负载 | 并发 | 最低吞吐（次/秒） |
|---|---:|---:|
| Stat / head | 1 | 24,549 |
| 4 KiB 范围读 | 1 | 18,401 |
| 4 KiB 范围读 | 16 | 51,630 |
| 4 KiB 条件追加 | 16 | 9,677 |
| 256 B 五副本日志追加 | 8 | 4,104 |

## 运行

```sh
cmake --build build --target chunk_server fha_rpc_bench -j4
python3 benchmarks/fha_rpc_gate.py build --rounds 5 --output /tmp/fha-gate-run1
```

输出目录必须不存在。需要已配置的 Release 构建和可用的 bRPC 运行库。基准启动五个独立 FServer，通过本机真实 bRPC 测量；不与编译、CTest 或其他压测同时运行。

可额外指定 `--baseline-server /path/to/old/chunk_server --baseline-client /path/to/old/rpc_bench`，交替运行旧版本，记录同机对比。指定的旧客户端必须使用相同命令行和 JSON 输出格式。历史数值只在相同硬件、文件系统及负载条件下具备直接可比性；脚本始终保留上述固定绝对门槛。

每个并发调用者使用独立 OS 线程，32 次预热后统一开始计时。调用同步兼容方法，实际执行同一个异步核心；没有把原来的 16 个并发请求改成更多请求，也没有换成纯内存 Mock。五副本日志写只有达到原有 3/5 持久化 quorum 才确认。每轮随机调整负载顺序，避免固定顺序偏差。

`raw.json` 保存每次运行的吞吐、p50/p99/max、错误数、退出码和 cgroup CPU 使用/限速增量；`summary.json` 保存各项中位数及最小/最大值。至少三轮、默认五轮；**每项中位数达到门槛且全部运行零错误**时退出 0，否则退出 1。不要只挑最好一轮报告，也不要把吞吐通过解释为所有负载下的尾延迟保证。每轮的服务端和客户端日志一起保留；临时 Chunk 文件退出时删除。

## 优化边界

- MetaChunkService 从 handler 直接把有界借用描述符交给固定 I/O worker，worker 完成响应。去掉“结果通知、handler 消费、确认释放”的往返等待。
- 读写按完整 ID 的元数据桶固定到同一 OS owner，空闲后不迁移；PG 范围任务在独立协调线程执行，单 Chunk I/O 回到 owner。预分配槽位通过原子位图管理，MPSC 交接保留请求数/字节背压。参见 [固定 Chunk 线程](chunk-owner.md)。
- 同一 owner 连续完成短读后，MetaService 最多一个 owner 短时轮询；多个 owner 交替完成批次时跳过本次忙等。客户端只在进程中只有一个 owner Loop 时短时轮询，多 owner 走通知等待。空闲后会睡眠。
- 正常异步 RPC 完成去掉重复的 `brpc::Join()`，发布计数保护 owner 退出时的邮箱生命周期。具有不同借用关系的 PendingWrite 仍保留 Join。
- FHA 客户端按创建它的 OS owner 分到 16 个按需建立的命名长连接组，避免 endpoint 的单连接竞争和逐 RPC 借还连接池的互斥操作。多个 owner 可以共享一个组，组数不会随线程或 Chunk 数量无限增长。
- 小范围读取合并相邻帧的 pread，并调用平台优化 CRC32C。磁盘格式、完整相交帧校验、文件变更检测和恢复规则不变。
- RPC 和存储入口一次查表校验并解码 Chunk ID。每个线程只复用最近一个合法 ID 的 PG，按全部 32 字节匹配。每次访问仍检查 epoch、PG 围栏、回收状态和文件属性。
- Journal 在 owner 内移动已经编码的字符串，减少重复复制。

没有关闭 fsync，没有降低 quorum、跳过 CRC、提前返回写成功，也没有把 POSIX I/O 重新放回网络分发线程。参数范围及资源预算见 [FHA 存储接口](fha.md)，业务接口和线程退出契约见 [异步接口](async-data-path.md)。
