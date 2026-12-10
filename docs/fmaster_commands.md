# FMaster 命令参考

使用 `fmaster_cli ENDPOINT COMMAND` 管理 FMaster。下例通过 `master` 指定控制服务地址。

```sh
master=127.0.0.1:8090
./build/fmaster_cli "$master" status
```

## FMeta 与 shard 资源

分离模式的 FMaster 仅管理资源；Blob/Chunk 目录命令使用 `fmeta_cli FMETA_ENDPOINT`。`metas` / `meta ID` 查看节点，`shards` / `shard ID` 查看布局；`meta-set ID ENDPOINT [enabled|disabled|draining]`、`meta-remove ID`、`shard-hosts SHARD_ID [FMETA_ID...]` 修改承载，`metadata-set FILE` 首次初始化 MetadataLayout。修改支持 `--expected-revision=N`，数据进入拓扑 FHA，由 FConfigSync 推送。`list`/`metas` 包含 FMeta ACK 版本、ready、local_shards 和同步错误。完整流程和限制见 [FMeta 说明](fmeta.md)。以下历史 Blob 命令仅在 `--role=legacy` 下由 FMaster 提供。

`schedulers` 查看 Shard 调度策略、当前/最近任务及完成计数；`scheduler-set FILE` 提交 `ShardScheduling` protobuf 文本，支持 `--expected-revision=N`。三个独立开关为 `check_replicas`、`balance_shards`、`balance_leaders`，默认开启各策略但总开关 `enabled` 默认关闭。`replicas` 指 FMeta 实例数，默认 2。完整参数、迁移确认流程和第一版限制见 [Shard 自动调度](fmeta.md#shard-自动调度)。

在线容量/带宽、Volume 注册/排空和恢复预算命令见 [Volume 与容量运维](volume-operations.md)。

## 状态与列表

| 命令 | 输出内容 |
|---|---|
| `status` | 配置版本、在线和离线服务数量、启用和禁用数量、各盘健康状态数量 |
| `list` | 完整配置和运行状态的 JSON 快照 |
| `servers` | 所有服务的地址、管理员状态与运行状态 |
| `server SERVER_ID` | 指定服务及其盘的详细配置和状态 |
| `disks [SERVER_ID]` | 全部盘或指定服务下的盘 |
| `disk SERVER_ID DISK_ID` | 指定盘的配置、容量、健康状态及观测时间 |
| `capacity [SERVER_ID]` | 各盘的总量、已用、空闲和可用空间 |
| `errors [SERVER_ID]` | 离线服务、最近探测失败的服务及处于 unknown、error、stale 状态的盘 |

视图命令可添加 `--json` 供脚本解析。`list` 固定输出 JSON。服务列表支持 `--online`、`--offline`、`--enabled` 和 `--disabled`，盘列表支持 `--health=unknown|healthy|error|stale`。同一类互斥筛选项重复或同时出现时会返回参数错误。

```sh
./build/fmaster_cli "$master" servers --online
./build/fmaster_cli "$master" servers --disabled --json
./build/fmaster_cli "$master" disks fs1 --health=error
./build/fmaster_cli "$master" disk fs1 disk1 --json
./build/fmaster_cli "$master" errors --json
./build/fmaster_cli "$master" capacity fs1 --json
```

`servers`、`server`、`disks`、`disk` 和 `errors` 的 JSON 使用 `ListResponse` 结构，保留 `topology.revision`，配置项和运行状态按相同筛选条件输出。`status --json` 包含 `servers` 与 `disks` 计数。64 位版本号和字节数使用 JSON 字符串表示。

容量按配置盘逐行展示。同一文件系统的多个目录可能报告相同容量，容量视图保留各目录的观测结果。`capacity --json` 的顶层包含 `revision` 和 `disks` 数组，每项包括服务 ID、盘 ID、路径、健康状态、容量字段和 `observed_unix_ms` 观测时间。当前样本没有有效容量观测时，容量字段显示空值。`stale` 保留之前的有效容量，可通过观测时间判断样本的新旧。

| 盘状态 | 含义 |
|---|---|
| `unknown` | 尚未取得该盘的有效探测结果 |
| `healthy` | 最近的探测成功访问目录并读取文件系统容量 |
| `error` | 最近的探测遇到路径或文件系统错误 |
| `stale` | 最近成功响应已超过状态有效期，保留历史观测时间和容量 |

服务在最近一次探测失败后，可能因先前成功响应仍在有效期内而保持在线。`errors` 会保留这类服务的探测错误，便于及时查看连接或调用失败。

## 修改服务和盘

```sh
./build/fmaster_cli "$master" server-set fs1 10.0.0.1:8080 enabled
./build/fmaster_cli "$master" disk-set fs1 disk1 /data/fstore enabled
./build/fmaster_cli "$master" server-disable fs1
./build/fmaster_cli "$master" server-enable fs1
./build/fmaster_cli "$master" disk-disable fs1 disk1
./build/fmaster_cli "$master" disk-enable fs1 disk1
./build/fmaster_cli "$master" disk-remove fs1 disk1
./build/fmaster_cli "$master" server-remove fs1
```

`server-set ID ENDPOINT [enabled|disabled]` 创建或修改服务的地址和管理员状态，并保留已有盘配置。`disk-set SERVER_ID DISK_ID PATH [enabled|disabled]` 创建或修改指定盘的路径和管理员状态。省略状态时使用 enabled。

`server-enable`、`server-disable`、`disk-enable` 和 `disk-disable` 原子修改对应的管理员状态，并保留地址、路径及其他盘配置。移除服务时一并移除它的盘登记。启用和禁用表示配置与状态管理中的管理员意图，Chunk 数据目录由 FServer 启动参数指定。

修改命令成功后输出当前配置版本号，重复应用相同配置可返回原版本。需要防止覆盖他人的修改时，在命令末尾添加 `--expected-revision=N`。

```sh
./build/fmaster_cli "$master" server-disable fs1 --expected-revision=12
./build/fmaster_cli "$master" disk-enable fs1 disk1 --expected-revision=13
```

版本不匹配时命令失败并返回 `CONFLICT`。服务和盘的启停命令要求目标已存在。

## 配置导出、校验与导入

```sh
./build/fmaster_cli "$master" config > cluster.pbtxt
./build/fmaster_cli "$master" validate cluster.pbtxt
./build/fmaster_cli "$master" apply cluster.pbtxt --expected-revision=14
```

`config` 导出 protobuf 文本格式的 `Topology`，可直接用于 FMaster 首次启动的 `--config` 或 `apply`。`validate FILE` 检查 ID、地址、盘路径及重复项，输出规范化配置的 JSON，版本字段为 0。校验仅处理待导入内容。

`apply FILE` 校验整份配置并原子替换当前配置。导入文件中的版本字段不决定新版本，FMaster 根据当前版本和实际变更生成版本号。导出后立即导入同一配置可保持原版本。

## 立即探测与持续观察

```sh
./build/fmaster_cli "$master" probe fs1
./build/fmaster_cli "$master" probe
./build/fmaster_cli "$master" watch --interval-ms=1000 --count=5
./build/fmaster_cli "$master" watch --json --interval-ms=1000 --count=5
```

`probe SERVER_ID` 请求立即探测指定服务，省略 ID 时请求探测全部已登记服务。JSON 返回 `scheduled_servers`，表示已接受的调度数量。探测异步执行，可继续通过详情命令检查新的观测时间、状态和错误。

`watch` 周期性输出状态汇总。`--interval-ms` 设置正数毫秒间隔，`--count` 设置正数采样次数，省略次数时持续执行，可用 Ctrl+C 结束。JSON 模式每行输出一个完整汇总对象，便于逐行处理。

## Space、PG 和 Chunk ID

Space 使用独立的目录版本号，与节点配置版本分开。下列命令输出 JSON。`space-create`、`pg-bind` 和 `pg-unbind` 支持末尾 `--expected-revision=N`，版本来自 `spaces/space`。

| 命令 | 用途 |
|---|---|
| `spaces` / `space NAME` | 列出 Space 或查询规格与绑定数量 |
| `space-create NAME REPLICAS CHUNK_BYTES` | 创建不可变规格；`--initial-pgs=N` 默认绑定 200 个空闲 PG；只绑定 PG，不接受 Shard 数。放置参数为 `--placement=single-dc\|balanced-dc\|distinct-dc`、`--min-datacenters=N`、`--datacenters=DC1,DC2` |
| `pool-create NAME SPACE --shards=N` | 创建绑定指定用户 Space 的独立 Pool，原子分配专属 Shard 并异步启动；可多个 Pool 引用同一 Space；支持 catalog `--expected-revision=N` |
| `pools [SPACE]` / `pool NAME` | 列出 Pool 或查看其 Space、Shard 清单 |
| `pg-bind NAME START COUNT` | 原子绑定指定全局 PG 区间，拒绝其他 Space 已占用的 PG |
| `pg-unbind NAME START COUNT` | 旧模式可释放尚未分配 Blob 的 Space 的绑定；FHA 模式暂时全部禁止 |
| `pg-pool [START=0 [LIMIT=100]]` | 查看全局 PG 所属 Space、空闲状态与总量 |
| `pgs NAME [START=0 [LIMIT=100]]` | 按全局编号分页查看该 Space 绑定的 PG，最多 1,000 条，可加 `--include-inactive` |
| `pg NAME PG_ID` | 查看一个 PG，未绑定时也可查询 |
| `blob-create SPACE [CHUNK_COUNT=1] [--shard=N] [--request-id=TOKEN]` | 一次申请 Blob 和首批 Chunk ID/路由，数量为 1..1024；FHA 中原子记录 Blob 与准确 ID，不创建 FServer 文件 |
| `blob-allocate NAME [COUNT=1] [--shard=N] [--request-id=TOKEN]` | 只申请 48 位 Blob 序号及起点，最多 1024 个；FHA 中保存 Chunk 数为 0 的 Blob |
| `blob-get SPACE SEQ_ID [--stale]` | FHA：查询 Blob 身份、Space 规格、分片、创建时间、Chunk 数、游标及 Blob revision |
| `blob-chunks SPACE SEQ_ID [--after=N] [--limit=N] [--stale]` | FHA：按 hash(index) 顺序列出准确 Chunk ID，默认 100 个、最多 1024 个 |
| `allocate NAME SEQ_ID [CURSOR=auto [COUNT=1]] [--request-id=TOKEN]` | 最多分配 1024 个 Chunk；FHA 的 `auto` 继续已保存的 next_cursor，旧模式 `auto` 选择首批起点 |
| `locate NAME CHUNK_ID` | 查询当前副本路由；FHA 中要求 ID 已登记在对应 Blob 清单 |

`--shard` 和 `--request-id` 的分配语义要求 FHA Blob 目录。显式 shard 将创建请求固定到该分片；未指定 shard 但有 request_id 时，由固定 hash 选择分片。两者均省略时选择本 FMaster 上的一个 leader。已有 seq_id 的请求直接按 Blob 分桶。CLI/SDK 不自动重定向或重试；应连接目标分片当前 leader 所在的 FMaster。

同一 shard 内，完全相同请求使用同一 request_id 重试返回原分配结果；不同操作或参数重用该 ID 会冲突。TOKEN 最长 128 字节，只允许字母、数字和 `_.:-`，重试应保留原字段设置。未指定 request_id 时，超时不表示没有分配，直接重试可能发放新 Blob 或新一批 Chunk。

FHA 的显式 CURSOR 必须是已保存的 next_cursor，或原分配批次的起点。重试原起点时 COUNT 必须相同，PG 扩展后仍返回原准确 ID；其他游标返回冲突。`blob-chunks --after` 是排他的 hash(index) 游标，与分配命令的包含式起点不同；下一页使用回复中的 `next_after_cursor`，没有该字段表示本次查询没有更多记录。

```sh
./build/fmaster_cli "$master" blob-create logs 10 --shard=1 --request-id=upload-001
./build/fmaster_cli "$master" blob-get logs SEQ_ID
./build/fmaster_cli "$master" blob-chunks logs SEQ_ID --limit=100
./build/fmaster_cli "$master" blob-chunks logs SEQ_ID --after=NEXT_AFTER_CURSOR --limit=100
./build/fmaster_cli "$master" allocate logs SEQ_ID auto 10 --request-id=upload-001-next
./build/fmaster_cli 127.0.0.1:8091 blob-get logs SEQ_ID --stale
```

`blob-get`、`blob-chunks` 默认要求 leader 先写入一次多数派日志心跳作为读取屏障；`locate` 在 FHA 中也执行屏障。`--stale` 只用于两个 Blob 查询，允许 follower 返回已应用的本地状态，回复包含 `applied_lsn` 和本地 `leader` 标记。分页各页独立读取，不保证跨页快照；刚启动尚未恢复的 FSM 不返回空目录冒充查询成功。未启用 FHA 时两个新查询返回错误，原分配行为保持不变。

Blob 的 `chunk_count` 和清单只表示已分配 ID，不能确认 FServer 文件存在。Blob revision 是该 Blob 的更新版本；Space/PG 和拓扑接口各自保留公开 revision，复制层另有覆盖全部持久变更的 configuration revision。默认 FHA 模式下，配置修改发往 `configuration_shard_id` 的主节点，Space 只需创建一次，备节点自动同步。`list` / `spaces` / `pgs` 等查询读取本地投影，可能落后；配置更新无自动重定向，FHA 不可用时禁止退回本地备份写入。

FServer 的机房通过 `server-set ID ENDPOINT [enabled|disabled] --datacenter=NAME` 登记。已有放置引用的节点不能直接删除或改写地址、机房，启用/禁用仍可操作。完整策略和持久化语义见 [Space 与 PG](spaces.md)。

## 返回值

命令成功时退出码为 0，参数错误、RPC 失败和 FMaster 业务错误时返回非零，错误说明写入标准错误。常见业务错误包括 `INVALID_ARGUMENT`、`NOT_FOUND`、`CONFLICT` 和 `STORAGE_ERROR`。

系统 `metaspace` 可通过上述查询命令查看，但不能创建同名 Space、绑定用户 Pool、修改其 PG 或分配用户 Blob。自动初始化和固定五副本限制见 [metaspace](metaspace.md)。
