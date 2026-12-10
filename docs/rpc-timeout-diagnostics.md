# FHA RPC 超时定位

`benchmarks/fha_timeout_probe.py` 为偶发的 100 ms FHA RPC 超时生成独立诊断程序。
它复用 `named_space_onebox` 的实际创建、读写、重建、切主及故障断言，不放宽超时，
不注入 sleep，不修改正常构建的源码、库或可执行文件。诊断结果不能作为性能验收数据。

## 使用

需要已经完成编译的 Release / Unix Makefiles 构建目录。依赖库的环境变量与正常运行一致。
输出目录必须不存在，保留失败现场，不覆盖上一次结果。

```bash
python benchmarks/fha_timeout_probe.py build /path/to/build --output /tmp/fha-timeout-build
python benchmarks/fha_timeout_probe.py run /tmp/fha-timeout-build --output /tmp/fha-timeout-normal --rounds 10
python benchmarks/fha_timeout_probe.py run /tmp/fha-timeout-build --output /tmp/fha-timeout-load --writers 8 --operations 1024 --bytes 131072
python benchmarks/fha_timeout_probe.py analyze /tmp/fha-timeout-load/run-0
```

`--writers` 是每台 FServer 的普通 Chunk 写并发数，`--operations` 是每个写线程的请求数。
负载在原测试启动 SDK 时发起；测试结束时停止尚未完成的负载。故障步骤本身会关闭服务，
因此应结合 `load-*.log`、`load_exit_codes` 判断负载运行范围，不能把所有非零退出都当成产品缺陷。
上面的负载最多写入约 5 GiB。现有 onebox 的全部强读/持久化校验保留。

首次测试断言失败或捕获到 E1008 即停止循环。每轮保留节点日志、测试数据、CPU 计数器、
原始 trace 和 `analysis.json`。结束后可以删除整个输出目录回收空间。

## 如何读结果

客户端用 bRPC `log_id` 将请求关联到 FServer，采集路径包括直接 I/O 和按 offset 排序的 Journal 写。
两个客户端完成路径（`RpcAwaiter`、流水线 `PendingWrite`）均有记录。

| 字段 | 含义 |
| --- | --- |
| `rpc_ms` | 客户端发出至 bRPC 完成回调；错误码 1008 表示 RPC 超时 |
| `ingress_ms` | 发出至服务端处理函数入口，含发送、网络和 bRPC 调度 |
| `admission_ms` | 入口至选定 owner 并预留队列项 |
| `queue_ms` | 排队至固定 owner 开始处理 |
| `operation_ms` | owner 开始至业务结果构造完成；有序写包括等待缺失 offset |
| `reply_ms` | 业务完成至服务端 done closure 返回 |
| `egress_ms` | 业务完成至客户端回调，包含回复序列化/发送，与 `reply_ms` 有重叠 |
| `resume_ms` | 回调至 owner 消费结果；流水线写的少数派可能延后清理，不能据此判定 quorum ACK 延迟 |
| `join_ms` | owner 调用 `brpc::Join` 的耗时 |
| `clock_delta_ms` | 实时时钟耗时减单调时钟耗时；辅助排查使用实时时钟的 RPC 定时器 |
| `slow_syncs` | 单次 fsync/fdatasync 的墙钟、线程 CPU、运行队列等待、PID/TID、请求 ID |

业务错误码在事件 8 的 `a` 字段中；不能把 RPC 传输成功等同于业务成功。
若请求超时后服务端才完成，部分阶段会晚于客户端回调。网络阶段不能继续细分为网络传输或
线程调度，仍需在同一失败现场结合系统级跟踪。单机数据可关联，不支持直接比较多机时钟。

CPU 计数器在 `cpu.json` 中，每约 100 ms 采样一次。比较首尾 `nr_throttled` /
`throttled_usec`，并观察采样间隔和实时时钟变化。没有节流只排除该样本中的 cgroup 节流，
不能排除其他调度停顿，也不能替历史失败作证。

## 探针边界

- 默认在 `/dev/shm` 记录，可用 `--trace-root` 指定其他 **tmpfs** 目录。不要使用普通文件系统：
  首次写入 mmap 页可能触发文件系统 I/O，本次排查实测能给探针自身增加约 22 ms。
  所有服务退出后才把已使用的 ring 内容复制到输出目录。
- 每进程最多 64 个有记录的 OS 线程，每线程 16,384 条事件。满 ring 覆盖最老记录；
  `wrapped_rings` 会显式报告，缺少阶段不能解释为该阶段耗时为零。线程槽不足则分析失败。
- 逻辑文件大小约 64 MiB/进程，实际只分配写过的页；复制保留稀疏文件。
- 普通写的 sync 可能没有 FHA 请求 ID；聚合 append 的 sync 依 PID/TID 和时间区间关联，
  不能把一次 group commit 耗时分别累加为每条请求的独立落盘耗时。
- 原始记录为本机字节序的 64 字节事件，供同架构离线分析。分析必须等进程退出。
- 插桩仅覆盖隔离构建中的 FHA 存储 RPC；服务控制 RPC、普通 Chunk SDK 不包含完整阶段。
  因此 `completed_calls` 不是整套集群的请求总量。
- 同步调用用原始系统调用执行，保持返回值与 errno；增加的时钟、schedstat、内存记录仍有开销。
  要证明最终修复没有性能回退，应另行运行不带探针的性能门禁。
