# FHA 本地读 Lease

默认每 100 ms 检查日志续约；近期成功的业务写已经续约时跳过冗余心跳，否则写多数派并持久化。业务强读复用该日志建立的读 Lease，不再每次调用 `ReadBarrier()` 写日志。

## 两类读路径

| 路径 | FSM 之前 | FSM 之后 |
|---|---|---|
| Blob 元数据 Get / ListChunks / Locate | leader、Lease 有效、FSM 已追平 | 不再检查 |
| KV Get / Scan | 同上，并保存 term | 再检查 leader、Lease、FSM 已追平，以及 term 没有变化 |

term 是 `(config_epoch, slot)`。成员变更后新 PaxosRoot 的 slot 可以从零开始，因此不能只比较 slot。KV 的 value、entries 和分页游标只在后检查通过后发布，失败不输出本次结果。

这些操作在同一个固定 OS owner 线程同步执行，FSM 不会被另一线程并发修改。Blob 读前检查可以作为其线性化点；如果以后改成异步读取或允许跨线程修改 FSM，需要重新审视这一前提。KV 按接口约定增加读后检查，即使读取或结果复制耗尽 Lease，也拒绝返回。

`kv::DB::CheckReadLease()` 返回 term；`ValidateReadLease(term)` 实现读后检查。`ReadBarrier()` 仅保留兼容名称，行为改为本地 Lease 检查，不再发 RPC 或追加日志。`Local` / `allow_stale` 和 FHA 控制接口 `LocalGet` 继续允许陈旧读取。

## 续约和失效

`LeaderLease` 与 follower 的 `ProgressLease` 分开：前者授权读，后者根据追尾进度决定何时竞选。

1. 心跳或业务日志开始写入时记录 `sent_at`。
2. 固定 3/5 quorum 确认持久化；业务命令还要完成本机 FSM apply。
3. 读 Lease 截止时间为 `sent_at + 500 ms`。回复晚于此期限，写入仍可能成功，但不能建立新读 Lease。
4. 日志写失败、退主、开始竞选、成员切换或 apply 失败撤销 Lease。进程重启没有继承的 Lease。
5. Lease 内读只访问内存和本机时钟。Lease 过期后返回错误，等待后续成功日志续约，不自动把强读变成 Local 读。

`status.leader` 是角色判断，不能独自授权读；已有 `status.lease_remaining_ms` 是 follower 进度检测剩余时间，也不能代替 `LeaderLease`。当前固定读窗口属于协议参数，不支持单节点擅自调整。若配置心跳间隔超过 500 ms，或写日志的实际耗时超过窗口，期间强读会不可用；生产默认 100 ms 心跳留出余量。

## 接管为什么需要等待

封存旧日志阻止旧主继续写，但不能立即清除旧进程内存中的读 Lease。若新主立即开始接受修改，旧主可能在仍有效的 Lease 内返回旧数据。

因此所有接管入口（自动竞选、手工 campaign、Manifest 轮换和 ChangeMember 后的竞选）执行同一流程：

1. Paxos 选定新 Manifest，封存前驱 Manifest 及它引用的所有日志，恢复已提交状态。
2. 封存完成后等待 1 s，期间继续向候选日志写心跳供 follower 观察进度，但不发布本机 leader、不对外接受业务。
3. 复核 Paxos 结果、恢复 FSM，再写一次 quorum 心跳；随后才发布本机 leader。

首次空 Root 没有前驱，无需等待。一般故障接管耗时包含无进度检测（默认 1 s）、恢复、上述额外 1 s 和 RPC 延迟，不承诺 1 s 内接管。

时钟使用 Linux `CLOCK_BOOTTIME`，计入进程暂停和宿主休眠，不使用墙上时间。协议要求各节点时钟速率误差在 ±10% 以内：新主等待的最短真实时间 `1000 / 1.1 ms` 大于旧主 Lease 的最长真实时间 `500 / 0.9 ms`。不要求节点间时间戳对齐。新主封存以后旧日志无法再取得新的写多数派；此前在途确认的 Lease 也从更早的发送时刻计算，所以等待可以覆盖它。无法满足时钟速率和休眠计时条件的运行环境不能使用本协议保证线性一致读。

## 格式兼容

当前新 Manifest 使用 `HeaderV5`（外层 operation = 22），同时承载 Manifest 控制协议和已有 V3 读 Lease 规则；保留前驱 ID payload 和 FJM1 帧结构。新版本兼容旧 Header / HeaderV2 / HeaderV3 / HeaderV4，接管时生成 V5；日志提交水位见 [流水写协议](fha-pipeline.md)。

版本头是安全边界：旧 FHA 不认识新版本头，会拒绝恢复，不能绕过接管等待继续成为可服务的新主。启用前应升级所有承载同一 shard 的 FHA 进程；生成 V5 后不支持直接降级旧二进制。FServer 仍存储 opaque 帧；V5 流水写需要先升级支持 wait_timeout_ms 的 FServer，读 Lease 检查本身不发存储 RPC。

## 验证

`fha_lease` 覆盖截止边界、迟到确认、时钟回退和 config epoch。`replicated_kv` 覆盖读中 Lease 过期、退主、切换 term、延迟/丢失确认、少数派隔离下有效 Lease 读取，以及手工接管必须排空旧 Lease。`named_space_kv` 验证 Blob 一次检查、KV 两次检查、无存储调用以及失败响应不发布。确定性故障测试共享可注入时钟，生产使用系统时钟；真实 onebox 继续验证日志续约、进程暂停、主备接管和数据一致性。
