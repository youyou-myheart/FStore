# 测试与本地联调

在线缺副本巡检见 [Chunk scrub](chunk-scrub.md)。`chunk_scrub` 使用真实 bRPC 服务测试分页修复、内存登记重建、在线 Seal、quorum 保护及 FHA 元数据复制；`fha_rollover` 测试部分副本失败和丢回复后的固定 quorum 提交、当前 Chunk 排除失败位置、4 MiB 日志轮换、500 次离线心跳保持 Root 不变，以及封存修复和数据保留；`chunk_scrub` 验证活动 FHA 日志不被提前 Seal，`fha_control_rpc` 验证真实端点停机后心跳不重新选主。

在 Linux 环境中安装 C++20 编译器、CMake、Protobuf、Apache bRPC 和 Python 3。bRPC 使用自定义安装目录时，将 `brpc.pc` 加入 `PKG_CONFIG_PATH`，并配置动态库搜索路径。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build -j
ctest --test-dir build --output-on-failure
```

测试创建独立的临时数据目录，并为网络测试分配本机回环端口。网络测试需要允许创建 TCP socket。各脚本负责结束自己启动的服务进程。

## 分层执行

| 层级 | CTest 标签 | 测试内容 |
|---|---|---|
| 单元测试 | `unit` | ID 编码、PG 游标与批量分配、SDK 回复校验与客户端缓存、统一限流器、读取版本及 FMaster 状态持久化 |
| 集成测试 | `integration` | 多副本 SDK、polling、FMaster 管理命令与主动探测、修复、回收站和流量调度 |
| 端到端测试 | `e2e` | onebox 启动真实 FMaster/FServer 集群，进行配置、状态和 Chunk 读写验证 |
| 慢测试 | `slow` | 回收站后台回收、真实在线与后台流量竞争 |

```sh
ctest --test-dir build -L unit --output-on-failure
ctest --test-dir build -L integration -LE slow --output-on-failure
ctest --test-dir build -L slow --output-on-failure
ctest --test-dir build -L e2e --output-on-failure
```

回收站测试会等待后台清理周期。流量竞争测试单独执行，以便稳定验证配额分配。失败输出可通过 `ctest --test-dir build --rerun-failed --output-on-failure` 复查，上一轮详细结果保存在 `build/Testing/Temporary/LastTest.log`。

## FMaster 与 FServer

```sh
ctest --test-dir build -R '^fmaster' --output-on-failure
python3 -B tests/integration/fmaster.py build
```

`fmaster_store` 验证配置原子更新、版本冲突、持久化恢复和心跳报告校验。`fmaster` 集成测试启动真实进程，验证启动配置导入、命令修改、目录独占、SIGKILL 后重启、损坏快照拒绝加载和节点重新发现。

`fmaster_commands` 通过真实 bRPC 进程验证管理命令，包括节点与盘筛选、容量和异常输出、原子启停与并发版本冲突、配置导出再导入、只读校验、立即探测和有限次数的持续查看。立即探测测试使用 5 秒周期，要求手动请求在 2 秒内刷新观测。

FMaster 主动调用每台 FServer 的状态接口。集成测试同时运行两台 FServer，再暂停其中一台，验证健康节点仍能持续被探测。测试还覆盖节点身份和地址校验、动态盘配置、目录不存在与普通文件路径，以及 `DISK_UNKNOWN`、`DISK_HEALTHY`、`DISK_ERROR`、`DISK_STALE` 的转换。容量使用目录所在文件系统的 `statvfs` 结果。

`fmaster_probe_test` 由 Python 集成测试调用，直接检查真实 FServer 的 bRPC 状态接口，包括错误身份、重复盘 ID、重复路径、相对路径和空盘列表。

`chunk_id` 验证 128 位 ID（20 位 Shard、44 位序号、8 位 Space、56 位索引）、固定 index 哈希和逆函数。`fmaster_spaces` 验证全局 1,000 万 PG 的紧凑存储、默认绑定 200 PG、独占与非连续绑定、运维解绑、255 个用户 Space 上限、44 位本地序号与 56 位游标边界。`space_integration` 运行真实多节点集群，验证管理命令、SDK 路由读写、大小限制、修复/恢复及 SIGKILL 后重启。回收站测试覆盖 128 位 ID 的过期清理。

## 存储与多副本

`append_sync` UT 在真实文件操作周围记录同步调用，验证默认批量同步、`none` 追加不调用同步、立即可读、容量拒绝、写入/同步失败不确认，以及关闭、创建、修复安装和目录变更仍然同步。还覆盖显式 SyncChunk 必须调用 fdatasync、可继续追加、重复同步、精确长度检查、Frozen/Sealed 状态保留、epoch/PG fence、同步失败阻止后续修改，以及并发追加不能越过正在执行的同步。`append_sync_rpc` 验证默认和显式两种启动策略、非法/重复参数、乱序追加、容量检查、Freeze 和节点间修复，并覆盖单节点/多副本 sync 命令、返回长度不一致、部分副本缺失、补齐后重试和缺口未填时的同步范围。`chunk_closure_rpc` 检查 SyncChunk 的 SDK 请求字段及错误响应，`space_integration` 覆盖 SpaceChunk.sync。这些测试不模拟整机掉电，也不把进程重启当作页缓存数据的持久性证明。

`chunk_closure` UT 覆盖 USER_FREEZE / PG_REPAIR 区分、首次关闭原因不被交叉调用覆盖、并发 Freeze/Seal、缺失或错误 token、长度校验、重启扫描、删除恢复、修复原子替换原因、缺失关闭属性拒绝、rename 前残留属性和损坏原因拒绝。`chunk_closure_rpc` 通过受控 bRPC 回复验证单节点及逐副本 SDK 的细分状态、Sealed 的只读快速读取、拒绝缺少关闭状态或枚举值非法的响应。

`pg_recovery` 还检查 33 个真实 Chunk 的两种关闭原因，在存活源和新目标上的文件属性均一致；覆盖 SOURCE fence 下单 Chunk Seal RPC 的 token 校验、源和目标 SIGKILL 后重启、Sealed 的追加错误码、删除恢复和 SDK 细分状态。

```sh
ctest --test-dir build -R '^(chunk_closure|chunk_closure_rpc|pg_recovery)$' --output-on-failure
```

新增 `pg_inventory` UT 覆盖启动扫描、动态清单、分页、回收站排除、修复安装、持久化隔离、旧 epoch 拒绝、在途操作屏障与损坏文件拒绝。`fmaster_recovery` UT 覆盖默认 10 分钟边界、故障计时跨重启、必须重新探测、恢复进度持久化、完成前不发布路由、机房/能力/替代节点约束、多副本故障以及无数据源场景。时间边界直接传入调度时刻，不让 UT 实际等待 10 分钟。

`pg_recovery` 集成测试运行真实 FMaster 和四台 FServer，创建 33 个跨多个复制批次的 Chunk，其中一部分未封存。SIGKILL 一个副本后验证宽限期、PG 自动封存、源主动推送、COPYING 中 SIGKILL FMaster 和源节点后继续、最终每个目标文件的数据、SDK 新 epoch、旧路由拒绝及旧节点重新上线退役。同时通过真实单副本追加制造未完成的多副本写，确认另一个 PG 因内容分歧停留在 repair，且不会复制或提前发布正常路由。集成测试将宽限期配置为 1.5 秒；生产默认 10 分钟由 UT 验证。

```sh
ctest --test-dir build -R '^(pg_inventory|fmaster_recovery|pg_recovery)$' --output-on-failure
```

```sh
ctest --test-dir build -R 'replicated_client|read_version|worker_polling' --output-on-failure
ctest --test-dir build -R 'chunk_repair|chunk_trash|traffic_integration' --output-on-failure
```

多副本测试覆盖创建、追加、乱序等待、重复提交、条件冻结，以及两种读语义。整体读验证 frozen 优先、quorum 比较和慢副本取消，逐副本读验证数据分歧、部分失败、冻结状态、结果顺序和并发调用。修复与回收站测试使用实际 Chunk 文件和节点进程，流量测试通过 bRPC 产生在线、复制和回收流量。

## onebox 联调

onebox 工具在指定目录中管理本机 FMaster 和多台 FServer，并保存各进程的数据、日志及清单。启动后可以用同一目录执行检查、查看状态或停止服务。

```sh
python3 tools/onebox.py up --root /tmp/fstore-onebox-demo --build-dir build --servers 5 --disks-per-server 2
python3 tools/onebox.py status --root /tmp/fstore-onebox-demo
python3 tools/onebox.py check --root /tmp/fstore-onebox-demo
python3 tools/onebox.py down --root /tmp/fstore-onebox-demo
```

onebox 的服务使用独立回环端口。盘目录用于验证配置和文件系统状态，Chunk 数据目录由各 FServer 的启动参数指定。需要定位问题时，可在 `--root` 指定目录中检查服务日志和配置清单。

`fmaster_spaces` 还验证 20,000 个单 Chunk Blob 在 400 个非连续 PG 上的起点分布、显式零游标语义和绑定变化后保留起点。`space_integration` 验证 SDK 客户端复用、并发读取和句柄独立生命周期；`space_pool` 使用受控路由服务验证 256 项缓存上限、淘汰与并发未命中，不向端点样例发送数据 I/O。可选的 `space_bench` 用于测量真实 bRPC 分配链路，见 [Space 文档](spaces.md)。


## 新增分配与缓存 UT

以下四组测试直接调用生产逻辑，不启动 FMaster/FServer、不监听 TCP 端口；Store 测试只使用独立临时目录。

| CTest 名称 | 核心覆盖 |
|---|---|
| `fmaster_placement` | 空/单 PG、不同长度的非连续区间、固定起点样例、间隙与取余回绕、uint64 最后一个可达值、自动游标与显式零值的 Protobuf presence |
| `fmaster_batch` | 单 PG 连续分配 2,048 个不重复 ID、确定性重试、请求间重新检查健康状态、后部 PG 不可用时整批失败、游标耗尽和超量请求不暴露部分结果 |
| `replica_client_pool` | 端点顺序和键区分、256 项 FIFO 淘汰、构造失败/空结果重试、活跃引用生命周期、并发未命中只发布一份、慢构造不阻塞命中、并发淘汰及计数 |
| `space_client_validation` | ID/PG/Space 一致性、副本数量及重复地址、Blob/容量/游标边界、回复数量和序列顺序、重复 ID、错误续游标、同批 Space ID 与规格不一致、错误 Locate 回复 |

```sh
python3 tools/run_tests.py --build-dir build --suite unit
# 已构建时只运行本轮新增 UT：
ctest --test-dir build -R '^(fmaster_placement|fmaster_batch|replica_client_pool|space_client_validation)$' --output-on-failure
```

四组包含 24 个具名场景，失败时输出场景名与断言原因。缓存测试使用可控构造工厂和 barrier/promise 协调并发，不依靠 sleep 制造竞态；真实 bRPC、进程恢复与数据 I/O 仍由原集成测试覆盖。新 UT 发现并固定了 SDK 接受同批混合 Space ID/规格的缺口，SDK 在整批校验通过后才填充缓存和建立句柄。

`named_space_kv` 验证 Space 只绑定 PG、Pool 原子分配 Shard、多个 Pool 共用 Space 时的 Blob/KV/去重隔离、FHA 组和业务 Shard 编号唯一以及失败/丢回复重试。`named_space_onebox` 验证 Pool 自动启动、缓存 SDK、FMeta/FMaster 切主、系统 metaspace 自动建立和 FHA 按 PG 保存、FServer 重启恢复。

`fmaster_configuration` 还覆盖 metaspace 初始化幂等、用户接口隔离、错误投票配置/占用冲突拒绝、备节点恢复及普通修复不调度系统 PG；`fha_storage` 覆盖旧文件迁入 PG、混合布局重启、错误 PG/重复文件拒绝和不完整尾记录恢复；`fha_storage_rpc` 校验 metaspace PG 参数；`chunk_closure` 验证普通 Chunk 接口拒绝系统 Space ID。默认 onebox 部署测试使用 5 个 FServer、2 个 FMeta、1 个 FMaster，自动初始化系统空间。

## 普通 Pool 的实际数据写入

`pool_bench` 通过 `meta::DistributedClient` 创建 Blob、续分配 Chunk，再用返回的 PG 副本地址调用 `ReplicatedChunkClient` 创建文件和追加数据。写入要求全部三个副本确认，计时不包含逐副本读回校验。`space_bench` 只测分配路由，不能替代这项数据 I/O 测量。

```sh
cmake --build build --target pool_bench -j
python3 -B benchmarks/pool_onebox.py --build-dir build --output /tmp/pool-results
# 只验证 Space、Pool、PG、三副本内容和容量边界，不进行大数据量测速：
python3 -B benchmarks/pool_onebox.py --build-dir build --output /tmp/pool-check --verify-only
```

输出目录必须不存在。默认先检查 Space 0、非零 Space，以及两个 Pool 共用 Space；随后分别测 `append-sync=always/none`、并发 1/8，每种组合三轮。每轮 8 个 Blob、16 个 64 MiB Chunk、每次追加 128 KiB，共 1 GiB 逻辑数据和 3 GiB 副本数据。无后台复制或回收负载，FServer 保持默认每秒 256 MiB 限流与 sleep 工作模式。

每轮单独记录元数据分配、文件创建、追加、SyncChunk 四阶段，并在计时之外完整读回每个副本，检查 Chunk ID 的 Space/PG、FMaster 的全局 PG 所属、FServer 内存 PG 清单、实际文件位置和容量 xattr，以及写满后的 CHUNK_FULL 拒绝。`none` 的追加结果是页缓存确认；`end_to_end_durable_mib_per_second` 才包含最终显式 SyncChunk，同时包括分配和创建阶段。首次 SDK 路由发现、进程启动和校验不计入该速率。

脚本停止自己启动的集群并清理临时 Chunk 数据，保留各轮 JSON、实际路由、环境信息和服务日志。所有 FServer 在同一台机器和文件系统上运行，结果只表示该 onebox 配置的实测性能。`--capacity-mib` 可调整单 Chunk 大小，`--rounds` 调整重复次数，`--sync-modes always` 或 `--sync-modes none` 可单独测试一种同步策略；较大的参数需要足够的临时磁盘空间。失败时保留错误信息和集群状态快照，失败轮次不计入性能结果。

实测数据、Space 校验范围及发现的问题见 [普通 Pool 写入验证](pool-performance.md)。

`fpicker` 验证无分配的 PG 轮转模块，`fpicker_planner` 验证 Store 首次分配/续分配均衡、配置更新、健康/修复过滤和失败原子性；`named_space_kv` 增加多 Pool/Shard 共用 Space 的 96 Chunk 分布、重试不重新选 PG 和切主后的 ID 稳定性验证。纯选择器基准与设计边界见 [FPicker](fpicker.md)。

大样本实际落盘分布测试：

```sh
python3 -B benchmarks/pg_distribution_onebox.py --build-dir build \
  --output /tmp/pg-distribution
```

独立 onebox 默认使用 6 个 FServer、2 个 FMeta、200 个 PG、两个共享 Space 的 Pool、6 个 Shard，8 并发分配和写入 25,600 个 64 KiB Chunk（三副本）。覆盖 CreateBlob、续分配和单 Chunk Blob；按 Blob/PG 缓存目录、拓扑和内存清单校验，仍逐副本完整读回，然后独立扫描文件核对路由。每个逻辑 Chunk 只计数一次；输出每 PG 数量、最大偏离平均值百分比、变异系数和数量直方图。保存各 FServer 打开文件数和上限；`--servers=5` 在当前 16,384 文件描述符硬上限的环境中可能无法完成全部数据创建。各阶段最多允许 600 秒，运行需数分钟；测试结束清理自己的数据，保留结果和日志，不自动加入默认 CTest。

`blob_writer` 通过真实 FServer RPC 验证部分副本写失败后的切 Chunk、3/5 和 2/3 Freeze、元数据写入失败/丢回复时停止分配、分配丢回复幂等重试、容量切换以及逻辑长度读边界。`fmaster_blob_catalog` 验证长度标记的幂等性、不可变边界、Checkpoint 与主备切换保留；`named_space_onebox` 把 BlobWriter 接入真实 Pool/FMeta/FHA，跨 FMeta 和 FMaster 故障验证旧前缀与新 Chunk 内容。

`fha_membership` 覆盖 ChangeMember 的排除成员计票、旧日志意图后退出、旧 Root 终止后退出、新 Root Prepare 后退出、原请求重试、缺失根文件、重启发现和连续变更；`fha_paxos` 验证所有三成员确认集合及在途竞选，`fha_control_rpc` 验证真实 bRPC 变更与主备接管。协议和 CLI 见 [成员变更](fha-membership.md)。

`fha_pg_routing` 校验 metadata PG fence、路由 quorum、写入 epoch 和旧 Root 迁移后的重启发现；`metadata_pg_recovery` 运行 6 FServer + 2 FMaster + 2 FMeta，验证全部 200 个 metaspace PG、恢复中断续跑和过期启动备份的接管。详情见 [FHA PG 恢复](fha-pg-recovery.md)。

`fmeta_configuration` 同时运行四套 Runtime，反复分配、撤销 Shard，覆盖工作线程启动和路由状态的生命周期；工作线程必须在所有成员完成初始化后才启动。

FHA 的尾部缓存、并行 quorum、增量追尾、心跳合并与分段快照/回收测试见 [fha-performance.md](fha-performance.md)。新增 `fha_checkpoint_gc`，去重默认 24 小时；`metadata_pg_recovery` 同时验证回收标记不会在 PG 迁移后丢失。

## Volume 与在线容量回归

新增 `volume_placement` 与 `volume_recovery`，并扩展 capacity、traffic_limiter、pg_inventory、
fha_checkpoint_gc、fmeta_configuration、fmaster_probe 和 pg_recovery。故障注入通过真实 RPC、
容量 admission 与进程退出，覆盖目标不可写及连续两次恢复中崩溃。说明见 [Volume 运维](volume-operations.md)。

`kv_coordination`：Watch 历史、Lease、NotifyBarrier 的持久化、故障恢复、过期与幂等单测；`named_space_onebox` 增加真实 SDK 续读及通知跨 FMeta 故障校验。

## Lease/Watch/Notify 与 Blob 长度交接回归

```sh
ctest --test-dir build -V -R '^(coordination_session|kv_coordination|named_space_kv|blob_writer)$'
# 保留真实进程、磁盘数据和日志，目录须不存在：
FSTORE_NAMED_ARTIFACT_DIR=/tmp/fstore-coordination-onebox \
  ctest --test-dir build -V -R '^named_space_onebox$'
```

四个专项测试程序包含 70 个具名场景。下表列出与协调、恢复及交接相关的断言；
`named_space_kv` 和 `blob_writer` 同时保留原有路由、分配与写失败回归。

| 测试 | 校验内容 |
|---|---|
| `coordination_session`（21 场景） | 自动续租、超时后使用同一身份恢复、迟到回复不延长本地有效期、终止状态不复活；Close 等待在途 Renew，错误 Revoke 身份/TTL/状态不确认成功且允许重试；析构与访问的 OS 线程约束；Watch 压缩后重建、扫描游标前插入、Scan/Get 间删除、连续压缩有界退出；过期会话不交付通知；ACK 必须包含持久化执行结果，类型化交接回复必须保持原长度 |
| `kv_coordination`（18 场景） | 有序批次与 Watch 游标、历史容量和压缩边界、Checkpoint 与切主保留历史；Lease 幂等、过期、撤销；通知固定目标、部分 ACK、超时、会话伪造拒绝；quorum 失败不返回成功，丢回复恢复后数据与事件原子可见；ACK/Revoke 与 Grant/Notify 的异步锁顺序、保留期 GC |
| `named_space_kv`（23 场景） | Freeze quorum 与最长前缀持久化、空 Chunk、非法回复数量/超容量长度、已提交长度不可缩短或扩大、完成状态不倒退；同 Blob 的分配/Finalize/交接排队，不阻塞其他 KV 行；在途换主与 PG epoch 变化拒绝旧结果；Freeze 后元数据写失败可重试，Checkpoint/接管不改变边界或 revision；交接长度与 ACK 单批提交，非法请求及并发 Freeze 不产生半成功状态 |
| `blob_writer`（8 场景，真实 bRPC） | 部分副本写失败切 Chunk、Freeze quorum、元数据失败和丢回复、分配重试、容量边界；生产 BlobFreezer 逐副本收集长度，区分空文件、缺文件与断连，拒绝重复地址，携带并校验 PG epoch；真实 ChunkStore 重启保留 Frozen 状态与数据 |

`named_space_onebox` 启动 5 个 FServer、4 个 FMeta、2 个 FMaster。SDK 先执行
异常接管 Freeze 和存活 SDK 间的类型化交接，然后在交接所属 Shard 的 Leader FMeta
被 SIGKILL、空目录重建、FMaster 故障接管和 FServer 重启后，反复检查已提交长度、Blob revision、交接 ACK
中的 Chunk/长度/停止写标记及实际字节。还验证在途追加完成后才 ACK，旧 BlobWriter
交接后拒绝新追加，Freeze 后 FServer 拒绝旧 SDK 的写入。

UT 使用可控时钟和异步 Event 触发边界；网络测试通过真实服务退出、缺文件、PG fence
制造故障。进程重启测试不等同于整机断电测试。这些测试验证显式交接接口，尚不代表
自动 Blob 排他锁协商已经接入，vecdb C ABI、用户 CAS、route_key
和 DeleteBlob 由下面新增的专项测试覆盖。功能回归通过不能替代性能基准或证明偶发 RPC 超时的根因已消除。


## vecdb 接入能力回归

```sh
cmake -S . -B build -DFSTORE_GO_EXECUTABLE="$(command -v go)"
cmake --build build -j4
ctest --test-dir build --output-on-failure -R '^(vecdb_metadata|permanent_delete|fha_fsm|chunk_scrub|c_abi|c_header|go_sdk|vecdb_onebox)$'
FSTORE_VECDB_ARTIFACTS=/tmp/fstore-vecdb-test ctest --test-dir build -V -R '^vecdb_onebox$'
```

| 用例 | 断言 |
|---|---|
| vecdb_metadata（15 场景） | 二进制/空 route 与旧命名空间隔离；CAS 竞争、比较集行锁、普通写排队；空值与不存在；失败回执和重复 ID 参数冲突；Lease 撤销与持久回执；Checkpoint/切主及 quorum 失败恢复；范围、反向、多页和 phantom 校验；组 Watch；DeleteBlob 防复活；GC 离线重试与重启；FinalizeBlob 关闭/恢复与删除竞争 |
| fha_fsm | 64 桶范围/前缀/正反向/排他游标/字节预算与 std::map 参考模型逐项对比，包括空字节和 0xff 边界 |
| permanent_delete（3 场景） | 活跃文件进回收站、墓碑先落盘后崩溃、缺文件永久删除、metaspace 拒绝、24 小时回收后 Create/Restore/Repair 仍被拒绝 |
| chunk_scrub | 一个副本有墓碑、另两个仍持有旧数据时，RecoveryMonitor 传播删除而不补回数据 |
| c_abi / c_header | 纯 C 编译；ABI/空指针校验、异步结果一次交付、pending 限额、错误域、owner 线程限制、wake、关闭与重复 release |
| Go SDK | 参数校验、32 goroutine 并发、取消、重复 Close、输入所有权；独立 go test -race |
| vecdb_onebox | 五 FServer、三 FMeta、一 FMaster；真实 CGO/bRPC 的并发 CAS、批次原子性、Lease fencing、组扫描与 Watch、两个 40,000 字节 Chunk 的丢失写者恢复/新段写入；SIGKILL 后保持回执与长度；FServer 离线删除、GC owner 再次故障、重启完成并检查所有节点墓碑和拒绝复活 |

Go compiler 为可选构建依赖；缺失时不注册 Go/onebox 测试，不能把未注册的用例算作通过。
独立 go test 跳过依赖集群的 TestCluster，CTest vecdb_onebox 会显式执行它。
这套 onebox 验证的是 FStore 侧接入能力，并非运行 vecdb 向量查询或替换其 TiKV 事务层的验收。
