# Chunk → PG 大样本分布验证（2026-12-01）

最终完整样本为 **25,600 个 Chunk、200 个 PG、76,800 个物理副本**。所有副本完整读回正确，独立文件清点与分配路由完全一致。每 PG 为 **127～129 个 Chunk**，平均 128 个，最大偏离平均值 **0.78125%**，变异系数 **0.22097%**，没有空 PG。

| 每 PG 的 Chunk 数 | PG 数量 |
|---:|---:|
| 127 | 8 |
| 128 | 184 |
| 129 | 8 |

这是正常配置、固定绑定集合下的大样本结果，支持 FPicker 的长期均匀分配目标；本轮没有注入节点故障或改变 PG 绑定。

## 实际集群与步骤

最终 onebox 使用 6 个 FServer、2 个 FMeta、1 个 FMaster；两个 Pool 共用 `data` Space（ID 1），绑定全局 PG 37～236，共 200 个，用户数据三副本。FHA 仍使用固定五副本 metaspace。所有服务共用主机与文件系统，容器 CPU 配额为 4 核，内存上限 16 GiB。

`ordinary` Pool 有 4 个 Shard，`shared` Pool 有 2 个。开始时 meta2 承载 ordinary 的 4 个 leader，meta1 承载 shared 的 2 个 leader，两套 FMeta 的 Space picker 均参与测试。每个 Chunk 容量 64 KiB，全部写满，8 并发，默认同步写并在校验前调用 SyncChunk；总逻辑数据为 1,600 MiB，三副本数据为 4,800 MiB。

| 顺序 | 场景 | 新增 Chunk | 累计 Chunk | 累计每 PG 范围 | 累计最大相对偏差 |
|---|---|---:|---:|---:|---:|
| 1 | ordinary：1,024 个 Blob，每个先分配 1 个、再续分配 15 个 | 16,384 | 16,384 | 81～82 | 1.12305% |
| 2 | shared：512 个 Blob，每个先分配 1 个、再续分配 15 个 | 8,192 | 24,576 | 122～123 | 0.71615% |
| 3 | ordinary：1,024 个单 Chunk Blob | 1,024 | 25,600 | 127～129 | 0.78125% |

最大相对偏差为 `max(abs(count - mean)) / mean`；变异系数为所有 PG 计数的总体标准差除以均值。有限样本下，加入一批新数据时百分比可以小幅上升；长期均匀并不要求每一批都使偏差单调下降。

## 校验内容

- 使用生产 SDK 经过 FMeta/FHA 创建 Blob 和续分配 Chunk，没有手工挑选 Chunk ID 或改写分配结果。
- 验证 Chunk ID 中的 Space ID、index 哈希对应 PG、FMaster PG 归属及三副本路由。
- 每个 Blob 核对完整 Chunk 目录，每个 PG/副本核对 FServer 内存清单；所有写入完成后按 Blob/PG 缓存这些校验结果。
- 每个 Chunk 的三个副本均完整读回并逐字节比较；检查写满后拒绝越界追加。
- 检查实际文件位置、长度、容量 xattr，确认普通用户文件不在 metaspace；FHA 文件只在五个系统 voter 的保留 PG 下。
- 最后独立扫描六个数据目录，将逻辑 Chunk ID 去重后统计 PG，核对每个目标节点的文件集合和每 PG 的三倍物理副本数。

每个逻辑 Chunk 仅计数一次，不把它的三个副本算成三个独立 Chunk。上述分布描述 Chunk → PG；FServer 的负载还受 PG → FServer 副本放置影响。

## 中途发现的问题与结果范围

最初一轮因测试程序对同一 Blob 的目录重复强读而耗时较长，主动终止，没有计入最终完整样本。随后将目录、PG 拓扑和清单校验改为按 Blob/PG 复用，保留每个副本完整读回。分配算法和服务端二进制未改变。

五节点重跑已完整验证前 24,576 个 Chunk：每 PG 122～123 个，最大相对偏差 0.71615%。在最后 1,024 个单 Chunk Blob 的文件创建阶段，fs4 返回 `storage I/O failed`，整个多副本创建未成功；该批不计入已验证结果。

当时 fs4 心跳报告 16,342 个 Chunk，环境的文件描述符软、硬上限均为 16,384，磁盘可用空间仍约 25 GB。FServer 当前持有每个 Chunk 的打开文件句柄，这些证据与 FD 耗尽相符；RPC 只返回通用 I/O 错误，没有保留原始 errno，因此本轮没有直接取得 EMFILE 证据。该资源问题尚未修复。

最终改用六个 FServer，从空集群完整重跑全部三组，保持 PG 数、FMeta 数、数据副本数、分配代码及同步策略不变。结束时记录的最大打开文件数为 13,989，低于同样的 16,384 上限。最终表格和直方图只使用这一轮完整成功的数据，没有混合各次集群的计数。

## 复现与原始数据

```sh
cmake --build build --target pool_bench -j
python3 -B benchmarks/pg_distribution_onebox.py --build-dir build \
  --output /tmp/pg-distribution --servers=6
```

工具位于 [pg_distribution_onebox.py](../benchmarks/pg_distribution_onebox.py)。输出目录必须不存在，运行需数分钟；完成后停止自己启动的进程并删除临时数据文件，保留报告和日志。

工作区证据目录为 `/workspace/artifacts/pg-distribution-20261201/`：

- `six-server-complete/distribution-summary.json`：最终统计、各 Pool 分布及校验标志。
- `chunks-per-pg.csv`：200 个 PG 的逐项逻辑 Chunk、物理副本和字节数。
- `six-server-complete/`：每阶段路由、分布、配置、FD 计数、日志及环境信息。
- `five-server-limit/`：五节点两组成功结果及第三组失败快照、日志。
- `aborted-redundant-verification/`：主动终止的首轮原始记录，不作为完整通过结果。
- `source/`、`verification.json`：测试工具快照、二进制校验值及本轮验证范围。
