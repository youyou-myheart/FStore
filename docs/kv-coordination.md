# KV Watch、Lease 与 NotifyBarrier

FMeta 的 Pool Shard 现在提供通用协调接口。调用链为 `FMeta Shard → kv::Coordination / kv::DB → FHA → KvFsm`。协调记录和用户 KV 使用同一套 quorum 持久化、恢复和 Checkpoint；接收通知的连接、游标以及消费者执行进度不参与普通 KV 写入的提交条件。

这是 Blob 多客户端协作的基础模块。已提供 BlobWriter 显式停写交接、ACK 与长度原子提交，以及 FMeta 冻结取长度的故障恢复接口（见 [Blob 写者交接](blob-writer.md)）。统一的 Blob 所有权锁和分配权限校验尚未接入，不能据此直接让多个 BlobWriter 自动竞争并发写入同一个 Blob。

## 接口

`meta::Client` 提供对应的小写 `_async` bRPC 接口；`meta::DistributedClient` 自动发现 Pool 的 Shard 节点，提供下表中的异步主接口和去掉 `Async` 的同步封装。请求必须指定 `shard_id`；DistributedClient 填入自己的 Pool，拒绝另一个 Pool 的请求。Lease、通知及其所有目标必须属于同一 Pool、同一 Shard。

| SDK 接口 | 用途 |
|---|---|
| `WatchAsync(WatchRequest)` | 按前缀读取已提交事件，支持续读和有界等待 |
| `ScanCoordinationAsync(KVScanRequest)` | 分页读取当前 Lease/Notification，用于历史压缩后的重建 |
| `GrantLeaseAsync(GrantLeaseRequest)` | 持久化会话 ID、租约 ID、generation、TTL；request_id 幂等 |
| `KeepAliveAsync(LeaseRequest)` | 校验会话与 generation，续租当前 Leader 上的存活期限 |
| `RevokeLeaseAsync(LeaseRequest)` | 持久化撤销租约 |
| `BeginNotifyAsync(BeginNotifyRequest)` | 持久化通知内容、固定目标集合和超时参数；返回通知 ID |
| `AckNotifyAsync(AckNotifyRequest)` | 参与者执行完成后持久化 ACK；相同 ACK 可重试 |
| `GetNotifyAsync(GetNotifyRequest)` | 查询状态，并推进已到期的通知到终态 |

接口不会自动执行用户的释放锁、flush、fencing 等动作，也不会自动替用户发送执行 ACK。SDK 提供显式 KeepAlive，也提供下文的 LeaseSession 在现有 owner 循环中自动续租；不创建隐藏心跳线程。

## 普通 Watch

- `revision` 使用 Shard 的 **FSM apply LSN**，与 KV 写返回的 `lsn` 一致。FHA 另有包含心跳的 transport LSN；二者不可混用。过滤掉的 key、内部元数据变更会使 Watch revision 出现间隔。
- `from_revision` 是包含端点的起点；0 表示从本次观测之后开始。`next_revision` 是下一次请求的起点。只有消费完返回页，才保存新游标。
- `domain=KV` 的前缀/返回 key 都是用户 key。`NOTIFICATIONS` 返回以通知 ID 为 key 的 `Notification` protobuf；`LEASES` 返回以 16 位十六进制 lease ID 为 key 的 `Lease` protobuf。控制域的 prefix 也是 key 前缀，订阅者按通知内的 topic 和 targets 筛选自己需要执行的动作。
- 同一次 KV WriteBatch 的事件共享 revision，整批返回；同 key 只包含最终操作，顺序按 key 排列。`(shard_id, revision, index)` 是事件身份；过滤不改变 index。Delete 的 value 为空。
- 默认每页最多扫描 64 个历史批次，最多设置为 1024；字节预算约 4 MiB。单批超出页预算时完整返回，避免拆开事务。只包含不匹配记录的页也可能 `more=true`，必须继续使用 `next_revision`。
- 服务端每次挂起最多 50 ms，定时器只将完成节点投递回 owner，不在外部线程释放对象。SDK 将这些短响应续接到请求的 `wait_ms`（最大 30 秒），避免占住 Shard 的后台维护屏障。没有新事件也可以返回空页，不等消费者 ACK。
- 当前只由持有 FHA 读 Lease 的 Leader 提供 Watch。异步投递意味着消费者可以落后，并不意味着可以投递未提交数据。

启用 Watch 的写命令使用校验过的 `FKW1` 外层，携带捕获前缀和保留策略，里面仍是原来的 `FKS1` KV 命令。KvFsm 在同一次原子 apply 中写入业务 key、历史批次、压缩边界并删除旧历史。事件无需额外一次 propose；也没有跨所有用户 key 的历史行锁。未启用 Watch 的 DB 保留原编码，不为每条普通 apply 分配历史暂存容器。

历史默认最多 4096 批、64 MiB（由 `fha::WatchPolicy` / `CoordinationOptions` 配置），计入 FSM 容量配额，并包含在流式 Checkpoint 中。部署时需给业务状态和历史同时预留 FSM 容量；历史上限不是额外独立的内存额度。落后到压缩边界或更早时返回 `COMPACTED`，同时带 `compacted_revision`。单批本身超过历史字节上限时，业务写仍正常提交，但压缩边界推进到该 revision，明确要求订阅者重建，不能悄悄跳过事件。

`COMPACTED` 时 SDK 保留整个响应，不吞掉边界信息。调用者需要重新同步初始状态并重建游标；用户 KV 使用 Scan，Lease/Notification 使用指定 domain 的 ScanCoordinationAsync。后者只允许 Leader 强读，且普通 KV Scan 不会泄露控制记录。当前 Scan 仍然是分页实时读，并非 MVCC 快照。需要构建完整缓存时，先取得起始 Watch 游标，分页扫描，同时保留起点以后的事件，再重放事件并追到扫描结束后的进度；期间若又被压缩则重新开始。没有跨 Shard 的总序或全 Pool 的原子快照。

旧数据升级后，首次捕获会建立持久化的历史起点；这个起点以前没有事件，不能假定可回放。产生 `FKW1` 后，恢复这些 Shard 的所有 FMeta 都必须支持新编码；本次未提供混合新旧二进制的滚动兼容协议。

## Lease

租约 ID 从持久化序号分配，generation 不复用。默认 TTL 为 3 秒，可配置为 500 ms–60 秒。Grant、Revoke、Expire 通过 KV/FHA 提交；正常 KeepAlive 只在验证 Leader 读 Lease 和会话身份后更新 owner 内存的 CLOCK_BOOTTIME 截止时间，不为每次心跳写一条日志。

切主或进程恢复时，新的 Leader 从自己首次检查该任期的时间开始，为持久化仍为 LIVE 的租约保留一个完整 TTL；旧的本地截止时间不跨机器复制。这个保守窗口允许 SDK 重连，避免将失去心跳内存误当作目标已经死亡。SDK 续租后重新计算截止时间。已持久化 EXPIRED/REVOKED 的 generation 不允许被续活。

租约超时是故障检测结果，不是存储写权限。网络分区中的旧 SDK 仍可能访问 FServer。故障接管必须先处理旧写者的在途写入。本轮通过 FreezeBlobChunk 冻结多数副本、持久化逻辑长度，并要求后续使用新 Chunk ID；通知超时本身不授予权限。完整所有权协议还须阻止旧 SDK 继续分配新的 Chunk。

## NotifyBarrier

BeginNotify 必须显式指定 1–128 个 lease ID/generation。通知创建后，目标集合不因订阅者上线或断线而变化。topic 最多 1 KiB，payload 最多 64 KiB，每个 ACK result 最多 4 KiB；通知默认超时 10 秒，范围 100 ms–60 秒。切主时同样保守重新等待一个通知超时窗口。

状态只有：

- `PENDING`：仍有目标尚未确认执行。
- `COMPLETE`：所有指定目标的执行 ACK 均已提交且 apply。
- `TARGET_EXPIRED`：尚未 ACK 的目标失活或被撤销；不会伪造 ACK。
- `TIMED_OUT`：通知等待超时；不会当作完成。

已 ACK 的目标随后失活，不会撤销其已经完成的动作。终态不可再次转回 PENDING。ACK 校验通知目标、session_id、lease ID、generation；重复相同结果不追加日志，改变结果返回 CONFLICT。ACK/续租/撤销按相关行异步排队，不阻塞 OS owner。多个目标的锁按统一 key 顺序获取。

后台维护每轮最多扫描 32 个租约和 32 个通知，推进过期状态，并回收终态记录与回执；默认终态保留 24 小时。默认 TTL 到期后的清理有后台轮次延迟，查询/ACK/续租也会检查到期。超过幂等保留期后重复使用 request_id 可以创建新的操作，但租约/通知 ID 不复用，旧 ACK 不能确认新的通知。历史批次独立按数量/字节压缩，慢消费者必须处理 COMPACTED。记录均受现有 Shard FSM 容量准入约束。

只有收到显式 NOT_LEADER/WRONG_SHARD 时，SDK 才自动重定向修改操作。写 RPC 超时仍然可能已提交；调用者必须使用原 request_id、原参数重试 Grant/Begin，或使用原通知 ID、原执行结果重试 ACK。Watch 和 GetNotify 可以在旧节点不可达时查询其他节点。不能因为传输异常而将通知当作成功。

## SDK 示例

```cpp
namespace w = fstore::meta::v1;
chunkstore::meta::DistributedClient db(master_endpoint, "logs");
const auto shard = co_await db.ShardForAsync("blob/a");
w::GrantLeaseRequest grant;
grant.set_shard_id(shard);
grant.set_session_id("sdk-a");
grant.set_request_id("grant-sdk-a-1");
grant.set_ttl_ms(3000);
auto session = co_await db.GrantLeaseAsync(grant);

w::WatchRequest watch;
watch.set_shard_id(shard);
watch.set_domain(w::WatchRequest::NOTIFICATIONS);
auto page = co_await db.WatchAsync(watch);
// 同一 owner 上并发驱动 KeepAliveAsync 与 WatchAsync。
// 执行完通知要求的 drain/flush 后才 AckNotifyAsync；收消息本身不算 ACK。
watch.set_from_revision(page.next_revision());
watch.set_wait_ms(1000);
page = co_await db.WatchAsync(watch);
```

## 验证

`kv_coordination_test` 覆盖有序批次、二进制 value、删除、分页/过滤、压缩、损坏编码、幂等 apply、Checkpoint 恢复、丢回复、quorum 失败、租约过期/撤销、固定目标、ACK 去重、目标失活、超时、切主保守等待、异步行锁以及后台 GC。`named_space_onebox` 通过真实 bRPC SDK 验证 Watch 与用户写并行、通知 ACK，并在杀掉 FMeta Leader、空目录重启和 FMaster 故障后校验历史与通知状态。

## SDK 会话与通知消费者

`#include "sdk/coordination_session.hpp"`，链接 `fmeta_client`：

```cpp
chunkstore::meta::SessionOptions options;
options.shard_id = shard_id;
options.ttl_ms = 3000;
auto session = chunkstore::meta::LeaseSession::OpenAsync(client, options).get();
{
    chunkstore::meta::NotificationReader notifications(*session, "blob/");
    if (auto event = notifications.NextAsync(1000).get()) {
        // 按 event->id() 幂等执行释放/刷新等动作，完成后再 ACK。
        execute(*event);
        session->AckAsync(event->id(), "executed").get();
    }
}
session->CloseAsync().get();
```

Session、Reader、异步 Task 由创建它们的 OS 线程驱动和释放。已有 `async::Loop` 驱动自动 KeepAlive，不创建隐藏心跳线程；业务暂停事件循环时，续租也会暂停。`state()`/`CheckLive()` 根据 CLOCK_BOOTTIME 判断本地窗口，发送时刻起计算有效期，迟到回复不会从接收时刻重新计时。网络错误立即进入 `Uncertain`，暂停依赖会话的新操作；相同 ID/generation 续租确认后恢复 `Active`。明确过期或身份不符进入 `Lost`，不会悄悄 Grant 一个新会话。`WaitLiveAsync()` 用于等待重新确认。KeepAlive 是幂等操作，SDK 可在传输失败后寻找当前 Leader 重试。

显式 Close 停止并等待在途续租，然后 Revoke；失败可重试 Close。析构只停止、排空已经发起的操作，不发送新的 Revoke。Client 必须活得比 Session 长，Reader 必须先于 Session 销毁，所有在途 Task 必须先完成。

Reader 先取得 Watch cursor，再分页 Scan 当前通知，然后从 cursor 重放变化。COMPACTED 后重新建立 cursor 和 Scan，不把历史回收误当作通知已执行。它过滤精确 lease ID/generation、topic 和已有 ACK，并在交付前再次强读当前通知，排除历史中已经终止的记录。只在应用执行成功后显式 ACK；接收通知本身不构成 ACK。应用需保留已交付的 ID，执行失败自行重试；重建可能重复交付，因此按 ID 幂等处理。单次 Next 有工作量上限，返回空也可能表示仍在重建，调用方应继续轮询。

这些是会话与通知机制，不会单独授予 Blob 写权限；不能绕过 FMeta 的写者交接与数据面冻结流程。
