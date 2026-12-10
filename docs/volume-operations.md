# 在线容量运维与 Volume 级 PG 调度

FMaster 的拓扑配置现在同时控制容量水位、扫描预算、节点带宽和恢复调度。
PG 副本可指定 `server_id + volume_id + endpoint`，数据直接发送到该 Volume 的 bRPC 服务。
普通 Chunk 的磁盘格式、创建容量、offset 连续性、同步策略和固定 OS owner 不变。

## 启用 Volume

一个 FServer 进程的启动 DATA_DIR/主端口继续服务旧数据。没有 `data_endpoint` 的 Disk
仍是原来的容量监测路径，不会自动创建存储目录或改变已有 PG 的位置。
配置显式 `data_endpoint` 后，FServer 在心跳中启动/恢复该 Volume 的 ChunkStore 和 MetaService：

```sh
# 主 Volume 必须指向实际 DATA_DIR，并使用现有主端口。
fmaster_cli MASTER volume-set fs1 primary /mnt/disk0/fstore 10.0.0.1:8080
# 第二块盘使用同一 FServer 进程内的另一个数据端口；目录必须已经存在。
fmaster_cli MASTER volume-set fs1 disk1 /mnt/disk1/fstore 10.0.0.1:8081
fmaster_cli MASTER disk fs1 disk1 --json
```

也可通过启动拓扑中的 `servers.disks { id, path, data_endpoint }` 设置。注册命令成功表示
FMaster 已提交配置；等待对应 DiskReport 的 `volume_ready:true`、`healthy:true` 和新的
`applied_config_revision` 才表示 FServer 已应用。启动失败在该 DiskReport.error 中报告，
其他 Volume 继续提供服务。FServer 重启后由心跳配置重新启动附加 Volume，并扫描各自 Chunk。
当前每个附加 Volume 使用 8 个普通 Chunk owner、4 个 MetaChunk owner，不开启忙轮询。

同一进程不允许重复/嵌套数据目录或复用数据端口。Volume 的路径和端口一旦登记便不可原地
替换；换盘必须使用新的 Volume ID，再迁移旧 PG。目录不存在时不会创建同名空目录冒充旧盘。
运行期间发现目录所在文件系统设备变化时，按单 Volume 错误上报，不复用旧句柄接受新盘。
每个 Volume 的 ChunkStore 保留独立目录锁、PG inventory、持久化 fence、回收站和 IO owner。
Volume 管理对象在专用固定 OS 控制线程上创建和销毁，心跳只借用请求/响应；数据请求不经过该控制线程。
同一节点的所有 Volume 共用一个 TrafficLimiter，满载仍按在线/删除/复制 **8:1:1** 分配。
复制优先级子队列不变，磁盘数增加不会放大节点总带宽配额。

## 放置、故障和渐进迁移

新绑定 PG 采用版本 2 放置：先在每个 FServer 内按 PG 的稳定哈希选择一个可写 Volume，
再沿用原有节点/机房放置算法。每个 PG 的多个副本仍在不同 FServer，增加盘不增加投票权。
没有启用 Volume 的节点继续使用版本 1 放置；已有范围保持原始候选集合，不直接重算路由。
同一个节点配置了 managed Volume 后，新 PG 只使用已确认可用的 managed Volume。

RecoveryMonitor 分别维护 Server 和 Volume 故障时间。单盘异常而节点仍在线时，只调度
引用该盘的 PG；故障时间持久化，重启后必须有新的故障观测才能继续判定。默认仍等待
10 分钟（继承 FMaster 的 `--recovery-grace-ms`）。满盘只影响写入准入，不冒充介质失效。
替换位置可以是同一 FServer 的另一块可用盘；如果位置已经被本 PG 的另一个副本使用则拒绝。

```sh
# 计划排空普通数据 PG：盘继续提供已有数据，停止新的放置。
fmaster_cli MASTER disk-disable fs1 disk1
fmaster_cli MASTER recoveries SPACE
```

健康盘排空不等待故障宽限期。计划迁移把所有旧位置作为源，普通故障恢复仅使用保留的旧位置。
两者都先标记 PG repairing、禁止新建，再执行 PREPARING → SEALING → COPYING → VERIFYING
→ ACTIVATING → RECOVERED；只有确认目标完整并持久激活后才发布新路由。源副本内容不一致
仍停在恢复状态，不在本次改动中引入未经确认的截断裁决。

新盘自动承接存量 PG 需要开启 `balance_volumes:true`。调度按当前节点内可写盘重新计算
稳定哈希目标，每轮最多新增一个计划迁移，遵守总 active 上限；不会在热路径重写映射。
这是按 PG 数量近似均匀的节点内盘均衡，尚非按实际字节/慢盘延迟的全局调度。
metaspace 保持专用 ChangeMember 故障恢复；本版的主动盘排空/均衡只针对普通 Space。

旧位置通过带 `volume_id` 的 RETIRED 指令隔离；不会将同节点新 Volume 一起退役。
普通 Chunk 分批进入回收站，24 小时后通过 Trash 流量队列物理删除。旧 token 的退役/GC
不能删除随后复用该位置的新 epoch 数据。Paxos 历史不走这个普通 Chunk 清理路径。
历史 PGRange/恢复记录仍可能引用旧盘，排空不等于允许立即删除配置，保留 disabled 配置
让服务重启后仍能完成退役和回收。

## 在线策略与确认

`StoragePolicy` 示例 `storage.pbtxt`：

```protobuf
min_free_bytes: 1073741824
min_free_percent: 5
resume_bytes: 134217728
scan_entries_per_second: 2048
scan_budget_ms: 10
```

```sh
fmaster_cli MASTER storage-set fs1 storage.pbtxt
fmaster_cli MASTER volume-policy fs1 disk1 storage.pbtxt
fmaster_cli MASTER traffic-set fs1 268435456
fmaster_cli MASTER storage fs1
```

策略命令以配置 revision 做 CAS 提交，并通过心跳重试下发。过期版本不能覆盖较新的策略；
诊断工具使用 Heartbeat 的 `probe_only:true` 查询磁盘，不安装配置或退役指令。未设置策略时继承启动默认值；
Volume 可覆盖节点策略。取消 `traffic_bytes_per_second` 恢复启动带宽，水位变化不会返还
尚未完成的 IO 预留。调高水位只拒绝后续新增写入，读、封存和删除仍可执行。
目录在同一文件系统时共享容量预留和文件统计，使用最严格水位/扫描预算；不能将两份报告
相加当作独立物理容量。一个进程之外的写盘仍依赖 statvfs 采样，不提供跨进程配额承诺。

扫描每秒最多处理配置条数并检查时间预算；`scan_entries_per_second:0` 暂停目录统计，
不暂停容量采样。预算限制下一次工作提交，无法中断已经进入内核的慢 IO。
`storage` 展示有效水位、拒绝计数、扫描时间/错误、垃圾/修复/MetaSpace 文件字节以及各盘状态。

`RecoveryScheduling` 示例 `recovery.pbtxt`：

```protobuf
paused: false
max_active: 16
scan_pgs: 256
page_chunks: 16
round_budget_ms: 1000
retry_min_ms: 1000
retry_max_ms: 60000
scrub_pages: 8
balance_volumes: false
```

```sh
fmaster_cli MASTER recovery-set recovery.pbtxt
```

暂停后不再提交新的 PG 恢复/Chunk scrub 工作；当前 RPC 允许结束，不回滚已经持久化的 fence。
PG 恢复任务轮转执行，达到本轮时间预算后停止提交新步骤；复制字节仍走现有复制队列。
失败记录 `error`、`attempts`（累计失败次数）、`retry_after_unix_ms`，指数退避；阶段/页游标
持久化，不因重复的同一错误清掉进度。阶段推进后清除错误和等待时间，失败累计数保留。
源/目标再次故障时保留原计划并重试；本版没有中途替换同一任务目标的协议。

FMeta 的 `MetadataLayout` 也可在线调整 `fsm_byte_limit`、`proposal_byte_limit`、
`checkpoint_interval_ms`、`gc_chunks_per_round`（默认 1，0 暂停，最大 1024）。通过配置
FHA/FConfigSync 下发，在现有 Shard owner 上用控制屏障更新，不重建 FSM，不触发重选主。
已提交恢复不受新的用户准入预算阻挡。拓扑 FHA 自身的启动预算仍使用 `--fha-config`；
FConfigSync 调整的是 FMeta 数据 Shard，不能将二者混淆。ID/投票成员/分片布局仍不可用此方式修改。

`fha_cli ... recovery-status SHARD` 在 owner 忙于恢复时也可查询阶段、进度、停滞时间和
`last_error`；`status` 增加 `checkpoint_lag_entries`，结合原有 checkpoint/WAL/GC 计数判断积压。
它表示 LSN 差，不冒充快照的墙钟年龄。跨进程 RSS、任意无引用业务 Chunk 的自动删除、旧 Paxos
历史的 GC、逐字节负载调度仍不在本版自动化范围内。

## 验证

- `volume_placement`：1000 PG 六盘分布、不同 FServer 隔离、单盘故障/同机换盘、计划排空、
  新盘最多一个渐进迁移、重试持久化和非法配置拒绝。
- `capacity` / `traffic_limiter`：在线改水位不返还 pending 预留，动态改速率唤醒队列并保留原限流测试。
- `pg_inventory`：退役进入回收站、旧 token 不清理新状态、重启后字节保留。
- `fmeta_configuration`：既有 owner 接收在线预算，配置重复下发保持幂等。
- `volume_recovery`：三台 FServer、每台两个真实数据端口，写 19 个 Chunk，目标准入拒写，
  错误目录配置和运行期间目录消失均隔离到单 Volume，连续两次 FMaster/目标 FServer 崩溃重启后补齐，
  检查新位置全部字节、旧位置回收站和同机其他数据。
