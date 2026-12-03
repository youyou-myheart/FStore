# FServer 普通 Chunk 元数据分桶

本页描述普通数据 Chunk 的 `ChunkStore`/`PGInventory`，FHA 的 FileReplica 和 KvFsm 分桶见 [FHA 性能说明](fha-performance.md)。文件布局、Chunk ID、PG 路由、RPC 和 PG fence 持久格式均保持不变。

## 锁的范围

| 数据/操作 | 锁范围 | 行为 |
| --- | --- | --- |
| ChunkStore 已加载 Chunk 索引 | 完整 Chunk ID 哈希的 64 个桶，每桶 shared_mutex | 原本已有；查找取共享锁，插入/删除取独占锁。桶按缓存行对齐。 |
| Chunk 冷加载 | 完整 Chunk ID 哈希的 256 把锁 | 从文件加载和发布同一 Chunk 只执行一次；不再按文件名前两位加锁。早期 ID 通常都在 `00` 目录，目录前缀不会再将其冷加载串行化。 |
| PG 目录 | PG ID 哈希的 64 个桶，每桶 shared_mutex | 替换原有全局目录锁。线程本地 PG 缓存命中时仍可跳过目录查找。 |
| PG 下的 Chunk 成员与 Open/Frozen/Sealed 状态 | 完整 Chunk ID 哈希的 64 个桶，每桶 shared_mutex | 每桶维护 `PG → 有序 Chunk map`，同一 PG 的不同 Chunk 也可分散到不同桶。仅创建实际占用的 PG/桶组合，不为每个 PG 预建 64 把锁。 |
| 单 Chunk 修改 | 每个 Chunk 自己的 writer mutex | 保留，用于追加、同步、freeze/seal、删除、恢复和修复替换之间的互斥。 |
| PG fence | 每个 PG 自己的 gate | 数据操作持共享锁；状态切换持独占锁，等待在途数据操作结束。 |

桶哈希只作用于内存，不参与持久化路由。普通数据索引与冷加载使用完整 ID，PG 放置仍只使用 index 的规定哈希；同一 Blob 或 PG 的 Chunk 不会因为文件名前缀相同而共用冷加载锁。

## PG 查询一致性

元数据变更持有 PG 的成员共享门闩，再持目标 Chunk 桶的独占锁。不同桶的变更可以并行；总数、未关闭数和 generation 使用原子更新，重复状态更新或删除不存在的 ID 不增加 generation。

`page()` 持 PG 的 fence 共享锁和成员独占门闩，冻结该 PG 的成员变更，逐桶合并最多 `limit + 1` 个结果。返回的 Chunk 列表、count、open_count、generation 和 PG 状态属于同一份查询视图，保持全局 ID 排序和排他分页游标。分页请求之间仍可能有变更，调用方仍须检查 generation，PG 修复仍使用 fence 稳定源数据。

成员独占门闩提前登记等待意图，避免持续更新使查询一直等待。`list()` 按 PG ID 合并各目录桶，跳过空 PG，每个 PG 的 count/open_count 在同一成员快照下读取；不承诺整个集群或所有 PG 同时刻的快照。目录桶、Chunk 桶锁中不执行数据文件 IO。普通追加/读取不改变成员清单，因此不获取成员变更门闩。

## 生命周期和边界

启动仍在网络服务开始前扫描 `.open`/`.frozen` 文件，重建分桶索引并拒绝重复活动文件；回收站、临时文件和 legacy ID 的处理保持原样。创建、关闭、删除、恢复、修复安装均更新同一套索引和计数。

分桶减少共享锁的竞争，不是无锁执行模型。桶碰撞仍会等待，PG 查询会短暂阻止该 PG 的元数据变更，单 Chunk 写锁和 PG fence 锁继续存在。容器节点和共享文件版本仍由调用线程增删，完整的同线程申请/释放改造尚未完成，见 [线程内存约束](thread-memory.md)。

## 验证

`fserver_metadata_buckets` 使用受控分配/实际 fsync 同步点验证不同桶能否推进，不将暂停时间当作磁盘性能。覆盖同 PG 跨桶并行、同桶互斥、PG 目录分桶、同目录前缀的冷加载、并发计数/generation 一致性、Chunk/PG 分页、并行创建/关闭/回收/恢复及重启 fence。既有 `pg_inventory`、`append_sync`、`chunk_closure`、`read_version` 和 onebox 回归继续保留。

## 元数据微基准（2026-12-03）

`pg_inventory_bench [threads]` 在同一 PG 中为每线程预建 256 个不同 Chunk，循环 100 次切换 Open/Frozen 状态。使用真实 PGInventory 和同步原语，计时范围内没有磁盘 IO、网络或模拟暂停；验证最终 count/open_count/generation 精确匹配。创建目录、初始化和结束扫描不计入更新吞吐。worker 在开始屏障前准备 ID 并预热 PG 缓存；计时包含屏障等待和线程收尾的少量开销。与修改前源码在同一环境交替运行三轮，以下为吞吐中位数。

| 线程数 | 原实现（次/秒） | 分桶后（次/秒） | 比值 |
| --- | ---: | ---: | ---: |
| 1 | 6,356,970 | 7,530,060 | 1.18× |
| 4 | 3,415,560 | 7,613,360 | 2.23× |
| 8 | 3,295,200 | 5,255,990 | 1.60× |
| 16 | 3,517,450 | 4,496,390 | 1.28× |

修改还避免为已有 Chunk 的状态更新重复分配 ID 字符串，单线程结果也包含这项收益。增加线程后吞吐不会线性增长：PG 成员共享门闩、原子计数和 shared_ptr 引用计数仍可能竞争。同桶操作依然互斥；本测试没有测量分页成本、普通追加或集群吞吐，也不代表线上负载分布。原始 24 组数据在本次工作区产物 `fserver-metadata-buckets-20261203/inventory-benchmark.json`。
