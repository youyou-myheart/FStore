# FMaster / FMeta 分离

新建 Space 只绑定 PG；新建 Pool 必须指定 Space 和 Shard 数，自动分配、初始化和启动 Shard，Blob 按名称路由，Shard 同时提供分布式用户 KV。新集群使用 `routing_version: 2`，配置、SDK、CLI 与限制见 [Pool、Space 与分布式 KV](distributed_kv.md)。本文中的固定全局桶和手工 bootstrap 示例保留给旧布局。

| 模块 | 职责 | 持久化与高可用 |
|---|---|---|
| FMaster | FServer、盘、FMeta、shard 承载关系、Space、Pool、PG、修复调度 | 独立的一组 FHA，配置通过复制 KV 提交；本地文件仅作备份 |
| FConfigSync | 将已提交的资源配置和 FServer 健康观测推送到 FMeta | 按 ACK 基线增量传递，全量兜底、断线重试、ACK 状态 |
| FMeta | Blob 序号、Blob 元数据、准确 Chunk ID、续分配游标、重试记录 | 每个业务 Shard 下接独立 KV → FHA → LOG/FSM；同一进程可承载多组 shard |
| FServer | 用户 Chunk 数据、盘状态、PG 修复；系统 metaspace 保存 FHA 文件 | Chunk 文件、五副本元数据条件写 |

```mermaid
flowchart TD
  SDK -->|Blob / Chunk 目录请求| FM[FMeta]
  SDK -->|Chunk I/O| FS[FServer]
  Admin[运维 CLI] --> Master[FMaster]
  Master --> Sync[FConfigSync]
  Sync -->|拓扑配置与健康状态| FM
  FM --> S[业务 Shard：meta::Shard]
  S --> KV[kv::DB]
  KV --> FHA[fha::Instance]
  FHA --> LOG[LOG：日志与 checkpoint]
  FHA --> FSM[FSM：内存 KV 状态机]
  LOG --> MetaSpace[五副本 metaspace]
  Master --> TopoKV[拓扑 KV]
  TopoKV --> TopoFHA[独立拓扑 FHA]
```

FMeta 的主备进程与五个存储投票节点是两种角色。例如两个 FMeta 都承载 shard 1、2，每组各自选主，主节点可以不同。每组有独立的 Paxos root、Manifest、日志、checkpoint、KV 和固定 owner 工作线程。Blob 仍按 `hash(seq_id) % bucket_count` 归属 shard；Chunk 的 `hash(index) % 10,000,000` 路由独立归属 PG。

## Shard 分层与接口

这里的 **Shard 是业务分片**，调用方向固定为 `meta::Shard → kv::DB → fha::Instance`；FHA 下方分别是 LOG 和 FSM。一个业务 shard 对应一套 KV 和 FHA 实例。FMaster 的拓扑模块同样使用 `KV → FHA → LOG/FSM`，不经过 Blob 业务 Shard。

| 层 | 类型 / 文件 | 职责和接口 |
|---|---|---|
| Shard | `meta::Shard` / `src/fmeta/fmeta_shard.hpp` | `create_blob`、`allocate_blobs`（旧布局）、`allocate_chunks`、`get_blob`、`list_blob_chunks`、`locate_chunk`；以及用户 `put_kv/delete_kv/write_kv/get_kv/scan_kv`，全部通过 KV 层读写 |
| KV | `kv::DB` / `src/kv/replicated_kv.hpp` | `Put/Delete/Write/Get/Scan/CheckReadLease/ValidateReadLease/Checkpoint/GetState`；编码 KV 操作，封装强读/本地读 |
| FHA | `fha::Instance` / `src/fha/fha_instance.hpp` | 选主、续租、退主、propose、追日志、恢复；协调日志多数派持久化与 FSM apply |
| LOG | `ShardJournal` / `src/fha/fha_manifest.hpp` | 有边界的日志记录、Manifest、checkpoint 引用和持久化 |
| FSM | `Fsm/KvFsm` / `src/fha/fha_fsm.hpp` | apply、内存查询、snapshot、restore；不负责选主或网络复制 |

写路径是 `Shard → KV 编码 → FHA → LOG 多数派持久化 → FSM apply → 返回`。FHA 调度日志和 FSM，不把选主、propose 这些接口暴露为业务 Shard 接口。正常 Blob 元数据读先检查 leader 和有效读 Lease，再访问已应用 FSM；用户 KV Get/Scan 还在读后复查角色、Lease 和 term。显式 Local 才允许陈旧读，详见 [读 Lease](fha-read-lease.md)。Shard 额外读取只读的拓扑投影规划副本位置，不能修改集群配置。

`ShardService`（`src/shard/shard_service.hpp`）是位于这些层之上的 RPC/线程组装层，负责路由、生命周期和维护调度；每个固定 OS worker 依次创建 `FHA Instance → KV DB → 业务 Shard`，反序销毁。FHA 核心库不依赖 FMaster/FMeta 业务模块。旧 `fha::Shard`、`master::BlobCatalog`、`fha::ControlService` 仅作为源代码兼容别名保留，新实现使用上述名称。RPC 名称、shard_id、日志/备份格式和已有 KV key 不变；C++ 库需重新编译。

## 启动配置

先启动五个 FServer。以下示例使用 `127.0.0.1:8100..8104`，分别设置 `--server-id=s0..s4`。FMaster 的 `cluster.pbtxt` 必须登记五个元数据存储节点的 `servers { ... disks { ... } }` ，并可导入下列资源；数据分配需要完整的 FServer/盘配置和成功的心跳探测。

```protobuf
cluster_id: "cluster-a"
fmetas { id: "meta-a" endpoint: "127.0.0.1:8091" }
fmetas { id: "meta-b" endpoint: "127.0.0.1:8092" }
metadata {
  bucket_count: 16
  capacity: 8388608
  voter_endpoints: "127.0.0.1:8100"
  voter_endpoints: "127.0.0.1:8101"
  voter_endpoints: "127.0.0.1:8102"
  voter_endpoints: "127.0.0.1:8103"
  voter_endpoints: "127.0.0.1:8104"
  shards {
    id: 1 root_chunk_id: "metadata-root-1"
    buckets { begin: 0 end: 8 }
    fmeta_ids: "meta-a" fmeta_ids: "meta-b"
  }
  shards {
    id: 2 root_chunk_id: "metadata-root-2"
    buckets { begin: 8 end: 16 }
    fmeta_ids: "meta-a" fmeta_ids: "meta-b"
  }
}
```

FMaster 的 `master-fha.pbtxt` **只配置一组 FHA**。备用 FMaster 使用相同存储位置/root/bucket 配置和不同 `node_id`，本地目录必须独立。

```protobuf
node_id: "master-a"
bucket_count: 1
kv_fsm: true
replicate_configuration: true
configuration_shard_id: 0
meta_endpoints: "127.0.0.1:8100"
meta_endpoints: "127.0.0.1:8101"
meta_endpoints: "127.0.0.1:8102"
meta_endpoints: "127.0.0.1:8103"
meta_endpoints: "127.0.0.1:8104"
shards { id: 0 root_chunk_id: "topology-root" buckets { begin: 0 end: 1 } }
```

```sh
./build/fmaster --data-dir=master-a --listen=127.0.0.1:8090 \
  --config=cluster.pbtxt --fha-config=master-fha.pbtxt
./build/fmeta --data-dir=meta-a --node-id=meta-a --cluster-id=cluster-a --listen=127.0.0.1:8091
./build/fmeta --data-dir=meta-b --node-id=meta-b --cluster-id=cluster-a --listen=127.0.0.1:8092

# 仅首次初始化创建各自的 Paxos root；已有 root 不要重复 bootstrap。
./build/fha_cli 127.0.0.1:8090 bootstrap 0
# 自动选主默认在 1 秒无日志增长后开始；也可以手动 campaign。
./build/fha_cli 127.0.0.1:8090 campaign 0
./build/fmeta_cli 127.0.0.1:8091 status
# 等 status.ready=true、local_shards 包含 1/2，再初始化元数据 root。
./build/fha_cli 127.0.0.1:8091 bootstrap 1
./build/fha_cli 127.0.0.1:8091 bootstrap 2
./build/fha_cli 127.0.0.1:8091 campaign 1
./build/fha_cli 127.0.0.1:8092 campaign 2
```

FMeta 无需单独的 FHA 配置文件，启动参数只有本机身份、监听地址、目录和配置超时。`--advertise` 默认等于 `--listen`；监听 `0.0.0.0` 时须指定与 FMaster 登记**完全相同**的可达地址。FMaster 默认角色为 `topology`，必须配置 FHA；原合并模式保留为显式 `--role=legacy`。已有 `tools/onebox.py` 继续测试 legacy，分离集群由下述 `fmeta_onebox` 覆盖。

## 管理与客户端

```sh
./build/fmaster_cli 127.0.0.1:8090 metas
./build/fmaster_cli 127.0.0.1:8090 meta meta-a
./build/fmaster_cli 127.0.0.1:8090 shards
./build/fmaster_cli 127.0.0.1:8090 shard 1
./build/fmaster_cli 127.0.0.1:8090 meta-set meta-c 127.0.0.1:8093 enabled
./build/fmaster_cli 127.0.0.1:8090 shard-hosts 1 meta-a meta-c
./build/fmaster_cli 127.0.0.1:8090 meta-set meta-b 127.0.0.1:8092 disabled
# 被 shard 引用的节点不能删除，先更新所有相关 shard-hosts。
./build/fmaster_cli 127.0.0.1:8090 meta-remove meta-b
# 若首次启动未提供 metadata，可用只包含 MetadataLayout 的文本初始化。
./build/fmaster_cli 127.0.0.1:8090 metadata-set metadata-layout.pbtxt
```

所有配置修改支持 `--expected-revision=N`，这里使用 `topology.revision`。`shard-hosts ID` 不带主机则清空承载关系，保留存储 root 和数据；它不删除 Blob。`metas` / `list` 返回配置和每个 FMeta 的同步状态：online、ready、已安装的 `configuration_revision`、本地 shard 清单、观测时间和错误。ready 表示配置已安装且新鲜，**不代表每个 shard 已初始化或本机是 leader**；用 `fha_cli status SHARD` 查看对应 shard。

```sh
./build/fmaster_cli 127.0.0.1:8090 space-create logs 3 67108864 --placement=single-dc
# 等 Space 配置推送到 FMeta，再向 shard 1 的 leader 发请求。
./build/fmeta_cli 127.0.0.1:8091 blob-create logs 10 --shard=1 --request-id=upload-001
./build/fmeta_cli 127.0.0.1:8091 blob-get logs SEQ_ID
./build/fmeta_cli 127.0.0.1:8091 blob-chunks logs SEQ_ID --limit=100
./build/fmeta_cli 127.0.0.1:8091 allocate logs SEQ_ID auto 10 --request-id=upload-001-next
./build/fmeta_cli 127.0.0.1:8091 locate logs CHUNK_ID
./build/fmeta_cli 127.0.0.1:8092 blob-get logs SEQ_ID --stale
```

默认强读需相应 shard 的 leader，`--stale` 允许 follower 结果。分离模式的 FMaster 拒绝 Blob/Chunk 目录 RPC 和通用 KV Propose；FMeta 不注册集群资源修改 RPC。FMeta 的每组 KV 保存 Blob 目录，不写 `fmaster/configuration`。仅协议消息类型和部分内部实现为兼容旧模式复用 `fmaster` 命名。

```cpp
#include "sdk/space_client.hpp"
chunkstore::SpaceClient client("127.0.0.1:8090", "127.0.0.1:8091", "logs");
auto blob = client.create_blob(2, "upload-001", 1);
auto& chunk = blob.chunks.front();
chunk.create();
chunk.append(0, "hello", 1000);
chunk.sync(5);
auto data = chunk.read(0, 5);
```

新重载把所有目录请求发给指定 FMeta；文件创建、追加、同步、读取、freeze 直接访问 FServer。独立 `meta::Client` 也可使用。当前仍需调用方选择 shard leader，SDK 不自动发现/重定向主节点，不自动重试写入；结果不确定时保留原 request_id、shard 和参数重试。旧的两参数 `SpaceClient(master, space)` 仅用于 legacy 合并部署。

## 同步、故障和第一版边界

FMaster 的配置变更先在独立 FHA/KV 达到 3/5 持久化并 apply，然后更新内存投影和本地备份。FConfigSync 仅由配置 leader 发送，每轮先检查 FHA leader 读 Lease，默认每 500 ms 并行推送，单目标 RPC 超时 1 s。每个 FMeta 独立维护已 ACK 的配置基线：首次同步发送全量，后续按基线计算到当前版本的增量，可以跨越多个中间版本。无配置变化时只发送目标版本、CRC32C 和最新 FServer 健康观测；不复制/序列化完整 SpaceCatalog，也不在 FMeta 重装配置、重写备份或重建 workers。

增量按 protobuf 字段号递归编码：标量字段替换/清除，message 字段递归修改，repeated message 按位置修改并支持追加/缩短。因此新增一个 PG override 或修改其 epoch 不会重传整个 Space 的 PG 清单。位置只在指定基线上有意义；请求包含 `base_revision/base_checksum` 和目标 `revision/checksum`，FMeta 先在临时副本上合并、验证最终校验值及配置约束，再调用 Store 应用。CRC32C 用于发现数据/基线不一致，不是身份认证。

只有返回的节点身份、版本和校验值都匹配，发送端才推进 ACK。超时不代表失败或成功，不提前推进；已经应用的同一增量可重复 ACK，不再次应用。乱序或缺失基线返回 `need_snapshot`，不修改配置、不刷新配置有效期，下轮发送全量。接收进程重启后不从本地备份接受增量或轻量刷新，必须先全量确认；FMaster 重启/切主后也先建立全量基线。版本落后、同版本不同内容、集群 ID 不符的全量快照被拒绝。

发送端默认缓存最近 16 个配置镜像，额外以编码快照总大小 64 MiB 限制（至少保留最新一份；内存另有 protobuf 对象开销）。节点只持有弱引用，不会因失联长期占住旧镜像。基线淘汰、未知 schema 字段、增量大于或等于全量时均发送全量。相同基线的节点复用本轮请求和增量计算。旧 FMeta 不声明 `supports_delta` 时保留旧式全量格式，新 FMeta 同样兼容旧 FMaster 的全量推送。

健康观测仍按轮发送完整 FServer 状态列表，避免未变状态因本地 TTL 过期；增量/刷新消息不再夹带重复的拓扑和 FMeta 状态。配置变化走增量，但本地 `configuration.pb` 仍保存完整的已提交快照，FHA 配置 KV 的编码和持久化格式不变。成功的管理命令表示配置已提交，并不表示所有 FMeta 已 ACK。

`fmeta_cli ENDPOINT status` 可查看 `supports_delta`、`configuration_checksum`、`full_pushes`、`delta_pushes`、`refresh_pushes`、`sync_bytes`。计数从进程启动开始，统计已接受的请求（含幂等重试），字节数不含 bRPC 封装；失败或请求补全量的消息不计入。

FMeta 的 `configuration.pb` 只是接收投影的备份。重启、空目录重建都须收到有效推送后才开放目录服务；Blob/Chunk 状态从各自 shard 的 FHA checkpoint/日志恢复。FMeta 不主动探测 FServer，分配使用推送的健康视图。配置推送与 Blob 分配不构成跨 shard 原子事务，PG 变更最终由 FServer 的 epoch/修复状态隔离旧路由。

`--config-timeout-ms` 默认 5000。过期后拒绝新目录/FHA RPC，owner 在线程维护周期停止续租和自动选主，已有 leader 先本地退主再尽力写终止日志；已开始执行的操作可能完成或返回未知结果，不保证在超时瞬间取消。这意味着所有 FMaster 长时间不可用时，即使元数据五副本健康，FMeta 也会暂停服务。已缓存 Chunk 句柄的数据 I/O 不依赖该同步通道。恢复推送后，shard 重新选主/追尾，再由 leader 提供强读写。

改变承载关系会先阻止新调用、排空当前调用，再仅增删受影响的 shard workers；未变更 worker 保留 FHA/FSM 和 Leader 状态。排空期间仍可能短暂延迟该进程的新 RPC。相同配置或纯 Space/PG/健康变化不重建 workers。禁用/移除节点会撤销承载；旧地址短期内也会收到撤销快照，不可达时依靠超时停止服务。相同 root 的接管沿用 FHA 的多数派封存与代际隔离。

第一版限制：最多 256 个 FMeta、256 组元数据 shard；初始桶范围必须完整覆盖且不重叠。创建布局后禁止直接修改桶、root、容量和五个存储投票成员，只允许调整 shard 的 FMeta 承载节点。新增节点不等于新增桶；在线扩 shard/重分桶和存储成员迁移尚未实现。FMaster root 不能与元数据 shard root 重复。全量配置仍受 FHA 单 Chunk 最大 8 MiB 的限制。FConfigSync 不含认证机制，沿用当前可信集群网络假设。

已有合并模式目录不能仅通过替换进程名迁移。拓扑和 Blob 原来可能共用 root，布局身份也已持久化；这次未提供数据拆分迁移工具，旧集群应保持 `--role=legacy` 直至执行专门迁移。

## Shard 自动调度

FMaster 采用“观测 → 调度策略 → 持久化 Operator → 执行/确认”的结构。`src/fmaster/shard_scheduler_policy.cpp` 是不执行 IO 的确定性策略，按优先级注册三个可独立开关的调度器；`src/fmaster/fmaster_shard_scheduler.cpp` 在 FConfigSync owner 完成一轮观测后执行决策。

| 调度器 | 决策 |
|---|---|
| `replica-checker` | 补齐 FMeta 实例数；故障宽限期后替换失联节点；迁出 draining/disabled 节点；确认剩余实例追平后清理多余实例 |
| `balance-shard` | 从承载数高的节点迁移到承载数低的节点，数量差至少 2 才触发；同等收益优先迁 follower |
| `balance-leader` | 在现有健康实例中均衡 Leader 数；数量差至少 2 才触发，也支持迁出 draining 节点的 Leader |

这里的 `replicas` 是每组 Shard 在多少个 **FMeta** 上运行，默认 2；底层 meta space 的五个存储投票节点保持不变。新 FMeta 从共享 FHA 的 checkpoint/日志恢复 FSM，无需复制用户 Chunk 文件。接管使用已有 Paxos `campaign` 和旧代封存/恢复机制，不能把配置修改当成选主成功。

默认不启用自动调度，以保留已有手工承载配置。用启动拓扑里的 `scheduling { ... }`，或命令在线开启：

```protobuf
# scheduler.pbtxt：各项为默认值，enabled 显式开启。
enabled: true
replicas: 2
check_replicas: true
balance_shards: true
balance_leaders: true
failure_grace_ms: 60000
cooldown_ms: 5000
operator_timeout_ms: 120000
```

```sh
./build/fmaster_cli MASTER scheduler-set scheduler.pbtxt --expected-revision=N
./build/fmaster_cli MASTER schedulers
./build/fmaster_cli MASTER metas
./build/fmaster_cli MASTER shards
# draining 继续服务已有 Shard，但不接受新的放置；完成迁出后再停止进程。
./build/fmaster_cli MASTER meta-set meta-a HOST:PORT draining
# 节点可再次接收放置。
./build/fmaster_cli MASTER meta-set meta-a HOST:PORT enabled
```

`SetShardScheduling` 更新完整策略配置，支持 CAS；`enabled:false` 暂停新任务和已有任务的推进，保留已持久化的 Operator 和承载关系。再次开启后继续执行，超过总时限的任务结束为超时。禁用单个调度器只阻止它生成新任务，已有 Operator 仍由公共执行器处理。

每次迁移依次执行：

1. 将 Operator 和“旧 hosts + 新目标”一起提交到 FMaster 的 KV/FHA。
2. FConfigSync 下发承载配置，等待目标 ACK、worker 就绪；按同一 Paxos slot/Manifest 和 applied LSN 检查追平，忽略陈旧或失败观测。
3. 如果源是 Leader，先持久化切主尝试，再向当前 Leader 发 `TransferLeader`，由它写 Manifest 意图；目标 follower 追尾发现后执行 Campaign，下一轮确认目标成为新 Leader。丢失 RPC 回复时等待观测，最短 3 秒后重试。
4. 目标追平并且不再移除当前 Leader 时，提交移除源节点和完成状态。

FMaster 在修改前使用拓扑 revision CAS 和 FHA leader 读 Lease 检查，任务、重试意图和最近一次结果都随拓扑进入复制 KV。备用 FMaster 接管后，从持久化 Operator 和新收集的观测继续。失败或超时保留当前所有承载，不会因一次 RPC 失败移除旧副本；副本检查器随后可安全清理多余实例。人工修改同一 Shard 的 hosts 会使原任务取消，不会覆盖人工修改。无可用目标、未追平或缺少可靠 Leader 观测时等待。

`list` / `metas` 的 `fmetas` 观测包含确认的 `topology_revision`、每个 Shard 的 Leader/slot/Manifest/LSN 和查询错误。`schedulers` 返回策略、active、last、sequence、完成/失败计数；`last.result` 说明完成、超时或外部修改取消。FMeta 进程 ready 仅表示配置有效，调度推进还需要对应 Shard 的有效状态。

第一版全局最多一个 Operator，故障检查优先，任务间有 cooldown；数量均衡不等同于字节数、QPS、CPU 或内存均衡。尚未实现热点调度、权重/机房标签约束、抢占和并发 Operator。数量相差不超过 1 是健康且放置可行时的目标，主备组合限制可能使 Leader 均衡停在局部最优。故障开始时间是当前 FMaster 的观测状态，切主后重新累计宽限期；已创建的迁移任务不会丢失。持续高写入使 follower 无法追平时，迁移等待或超时，不降低检查条件。

旧布局的新 root 仍需显式 bootstrap；v2 Space 创建的 root 由 FMaster 自动初始化，承载迁移不重建丢失的投票历史。旧的固定端点 SDK 仍须访问当前 Shard Leader；v2 的 `DistributedClient` 提供缓存路由、Leader 探测及明确拒绝时的重试，详见分布式 KV 文档。

## 验证

```sh
ctest --test-dir build -R '^(fconfig_delta|fmeta_)' --output-on-failure
# 保留进程日志和数据目录以便检查（目录必须尚不存在）
FSTORE_SPLIT_ARTIFACT_DIR=/tmp/fstore-split-run \
  python3 -B tests/integration/fmeta_onebox.py build
```

`fmeta_configuration` 覆盖布局校验、CAS、承载增删、旧快照/冲突版本/错误集群、配置超时、地址撤销和备份重启。`fmeta_onebox` 启动 2 个 FMaster、2 个 FMeta、5 个 FServer、2 个元数据 shard，覆盖双 shard 主备一致、真实 SDK 三副本写/同步/读/freeze、配置推送、禁用与承载调整、两个角色分别自动故障切换、空目录恢复以及配置过期停止后台 FHA 写入。

`fconfig_delta` 覆盖嵌套字段修改、字段清空、PG 列表追加/删除、乱序/损坏 patch 拒绝、schema/大小回退、历史缓存淘汰和 ACK 匹配。FMeta UT 补充增量乱序、丢 ACK 重试、无效消息不续期、重启全量恢复；分离 onebox 验证实际使用 delta/refresh，FMeta 重启及 FMaster 接管后自动全量重建基线。测试中的 1,000 个 PG 覆盖记录样例为全量 75,720 字节、稀疏增量 179 字节、无健康观测的刷新 11 字节；这些是编码大小，不是吞吐或延迟基准。

`shard_scheduler` 覆盖策略优先级、均衡收敛、目标过滤、先加后删、日志落后/代际不符、故障宽限期、冷却、暂停、超时、人工修改、失效观测和切主重试。`shard_scheduler_onebox` 启动 2 个 FMaster、4 个 FMeta、5 个 FServer、4 个 Shard，验证迁移中 FMaster 故障接续、承载与 Leader 均衡、drain、FMeta 故障与恢复，以及所有目标 FSM 的准确 Blob/Chunk 映射。可通过 `FSTORE_SCHEDULER_ARTIFACT_DIR` 保留现场。

所有 FHA（包含拓扑 FHA）的存储节点必须与系统 metaspace PG 的五副本一致，初始化与升级约束见 [metaspace](metaspace.md)。

容量统计、提交前预算和 CLI 字段见 [容量观测与写入保护](capacity.md)。

通用 Watch、会话 Lease 和 NotifyBarrier 的接口、恢复语义及 SDK 示例见 [KV 协调模块](kv-coordination.md)。
