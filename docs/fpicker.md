# FPicker：普通 Pool 的 PG 选择

普通 Pool 的 CreateBlob 和 AllocateChunks 使用 FPicker。每个 FMeta 的 Store 为每个 Space 保存一个轮转游标；同一 FMeta 上共享 Space 的 Pool、Shard 共用这个游标。不同 FMeta 使用独立启动种子选择初始位置。

固定配置且分配成功时，一次轮转遍历所有可写 PG，各 PG 获得相同数量的 Chunk。单个游标的未完成一轮使计数相差最多 1；多个独立 FMeta 的误差随游标数量累加，相对误差随分配量增长而缩小。轮转按 Chunk 数量均衡，实际写入长度和删除行为仍会影响占用字节数。

## 接口和开销

实现位于 `src/common/fpicker.hpp`，独立于 Protobuf、RPC 和 FHA，状态为 16 字节，无堆内存，也不持有配置引用。调用方提供排序且互不重叠的半开 PG 区间，元素提供 `begin()` / `end()`；可直接使用 Protobuf 的 PGRange 集合。

| 接口 | 含义 | 复杂度 |
|---|---|---|
| `Reset(ranges, seed)` | 校验区间，按 PG 序号选择初始位置 | O(区间数)，初始化时调用 |
| `Rebind(ranges)` | 配置变化时保留下一 PG；解绑时向前跨过空洞或回绕 | O(区间数) |
| `Pick(ranges)` | 返回一个 PG，并推进到下一 PG | O(1) |
| `size()` / `empty()` | 已绑定 PG 数量 / 是否为空 | O(1) |
| `CursorAtOrAfter(lower, pg)` | 在不小于 lower 的哈希游标空间中编码所选 PG，检测 uint64 溢出 | O(1) |

`Pick` 热路径没有哈希、除法、锁、原子变量或内存申请/释放。区间跨越只移动区间索引，不扫描 PG、不展开一千万项数组。`Reset` 按区间中 PG 的数量选择起点，长短不同的区间具有相同的单 PG 权重。

实例由一个调用者拥有，或由调用者串行访问；独立线程可各持有一个实例。Store 接入复用现有事务锁保护每 Space 游标，未新增锁，但不能把这一点解释为整个分配 RPC 已无锁。FPicker 自身没有跨线程分配/释放内存的问题。

## 分配与兼容性

`PGSelection::Balanced` 用于普通 Pool 的首次分配和续分配。原无 Pool 的接口使用 `PGSelection::Cursor`，保留历史游标重试规则。已有 Pool 的 Blob 续分配也可以使用新选择器，历史 Chunk ID 不变。

选出 PG 后，将它映射到不小于 Blob 已保存游标的下一个位置：

```text
hash_cursor >= persisted_next_cursor
hash_cursor % 10,000,000 == selected_pg
index = unhash_chunk_index(hash_cursor)
```

因此完整 Chunk ID 仍是 `48-bit seq_id + 8-bit space_id + 64-bit index`，FServer 的 `hash(index) % 10,000,000` 路由公式不变。每个 Blob 的哈希游标严格递增，支持原有排序分页；Pool 的 next_cursor 是下一批允许使用的下界，首个新 Chunk 可能跨过它。单个 Chunk 最多跨过一轮全局 PG 编号，没有扫描试算。

实际 Chunk ID、分配批次和下一游标仍通过 FHA 原子记录。已提交请求按 request_id 或历史批次游标重试时直接返回记录，不再调用 picker；切主、重启同样重放已提交结果。轮转游标只是临时调度状态，无需加入每次 FHA 日志，重启可从新位置继续。

路由规划先复制 16 字节 picker 状态，完成整个批次后才推进共享游标；中途失败保持原结果和轮转位置。规划成功但后续 FHA 提交失败可能消耗若干轮转位置，因此故障期间只承诺近似均衡，正确性由已提交 Blob/Chunk 记录保证。

配置版本变化时重新绑定区间，保留仍有效的下一 PG；无关配置更新不会重置轮转。修复中的 PG、含不可用副本的 PG 被跳过，恢复正常后自动参与后续轮转；找不到可写 PG 时整批失败。健康检查和副本路由计算属于外围规划开销，在大量 PG 不可写时，重选最多遍历一个绑定集合，不能将整个故障规划路径称为 O(1)。

## 验证与基准

```sh
cmake --build build --target fpicker_test fpicker_planner_test named_space_kv_test fpicker_bench -j
ctest --test-dir build -R '^(fpicker|fpicker_planner|named_space_kv)$' --output-on-failure
./build/fpicker_bench 20000000
python3 -B benchmarks/pool_onebox.py --build-dir build \
  --output /tmp/pool-picker-results --sync-modes always --rounds 3
```

UT 覆盖空/非法区间、单 PG、不等长非连续区间、百万次轮转、多线程独立游标、绑定变化、hash/index 一致性和 uint64 边界；Store 测试覆盖不同 Blob/批量大小、续分配、失效 PG、repair PG、失败原子性。FHA 测试覆盖同 Space 多 Pool/Shard 的分配均衡，以及重试和切主后的 ID 稳定性。

微基准分别测纯 Pick 和 Pick 加 Chunk index 编码，覆盖 37/200/1,000,000 个 PG，以及 200 个单 PG 碎片区间；每项 3 轮，报告中位数。所有选择结果均进入 checksum，配置与线程初始化在计时外。多线程的 `wall_ns_per_pick` 是吞吐倒数，不能理解为单请求延迟。微基准不包含 FMeta、FHA、RPC、磁盘写入。

onebox 保留每轮 `pg_distribution`，包括全部绑定 PG 数、实际命中数、空 PG 数和每个 PG 的 Chunk 数；测试仍完整读回三副本并检查 Space/PG 与文件位置。

## 2026-12-01 微基准

Release，AMD EPYC 9V74，容器 4 核配额；每项单线程执行 2,000 万次、重复三轮取中位数。这里的 ns/次是内联紧循环的平均开销，不是 RPC 延迟。

| PG 数量 | 区间数 | 纯 Pick 平均开销 | Pick + 游标映射 + index 编码 |
|---|---:|---:|---:|
| 37 | 1 | 0.40 ns | 4.35 ns |
| 200 | 1 | 0.41 ns | 4.37 ns |
| 200 | 200 | 0.89 ns | 4.16 ns |
| 1,000,000 | 1 | 0.40 ns | 4.22 ns |

200 PG 连续区间约 **24.2 亿次 Pick/s**；加上 Chunk index 编码约 **2.29 亿次/s**。完整分配仍包含健康检查、副本路由构造、FHA 提交等开销，应使用 onebox 数据判断端到端表现。

完整回归 **60/60** 通过；另外以新 Store 投影和全新 picker 状态接管的 FHA 重放/续分配测试通过。源码和测试命令见上文。

## 2026-12-01 onebox 结果

使用与 [前次测试](pool-performance.md) 相同的 5 FServer、2 FMeta、3 数据副本、37 PG、64 MiB Chunk、128 KiB 追加配置，默认同步写，并发 1/8 各三轮。每轮 16 Chunk/1 GiB 逻辑数据，完整读回全部三个副本。六轮均通过，没有修改 FHA 超时或 SDK 重试逻辑。

| 分布指标 | 前次分配器实测 | 本次 FPicker 实测 |
|---|---:|---:|
| 总 Chunk 数 | 96 | 96 |
| 命中 PG / 绑定 PG | 34 / 37 | 37 / 37 |
| 每 PG 累计 Chunk 数 | 0～5 | 2～3 |
| 单轮命中 PG 数 | 10～15 | 每轮 16 |
| 单轮一个 PG 最多 Chunk 数 | 4 | 1 |

本次累计 15 个 PG 各有 2 Chunk、22 个 PG 各有 3 Chunk。这是本轮两个 FMeta 独立轮转的实测结果；不同启动种子、分配量或节点切换下，不保证每个小批次都选中互不重复的 PG。

| 并发 | 追加吞吐中位数 | 追加吞吐范围 | 含分配、创建和最终同步的吞吐中位数 |
|---|---:|---:|---:|
| 1 | 80.32 MiB/s | 71.71～81.72 MiB/s | 79.29 MiB/s |
| 8 | 179.85 MiB/s | 135.88～197.01 MiB/s | 176.74 MiB/s |

均为逻辑字节吞吐，三副本全部 ACK。两个批次的共享主机/文件系统存在明显波动，没有同步对照实验，不能将与前次测试的吞吐差异全部归因于 picker。PG 到 FServer 的副本放置也会影响各节点实际流量，PG 数量均衡不代表节点字节流量完全一致。

原始微基准、onebox 每轮 JSON/日志、累计分布和回归日志保存在工作区 `/workspace/artifacts/fpicker-20261201/`。本次没有重测前次 `sync=none` 的选主稳定性问题。

后续完成了 [25,600 个 Chunk、200 个 PG 的大样本实际落盘验证](pg-distribution.md)：每 PG 为 127～129 个，平均 128 个，最大偏差 0.78%；76,800 个副本完整读回及独立文件清点通过。报告同时记录了五节点扩量时遇到的文件描述符上限相关创建失败。
