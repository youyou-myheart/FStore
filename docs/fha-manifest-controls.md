# Manifest 控制命令

运行期控制命令统一写入 Manifest：Checkpoint、StepDown、TransferLeader、ChangeMember。业务命令和续约 Heartbeat 留在 Log。Paxos Prepare/Accept/转移证明仍在 PaxosRoot；Manifest 的 Header、LogRef、CheckpointSet 等仍负责描述持久化布局。

## 编码和执行边界

外层沿用有长度和 CRC 的 FJM1 帧；`Control=18` 的 payload 为：

```text
FCC1 | type:u8 | has_lsn:u8 | [at_lsn:u64]
     | id_length:u32 | command_id
     | target_length:u32 | target_node_id
     | payload_length:u32 | payload
```

整数为大端序。`has_lsn=0` 表示立即处理，`has_lsn=1, at_lsn=0` 表示在初始空状态执行，两者不同。命令 ID 在 Manifest 代次内唯一；未知类型、重复 ID、非法参数和冲突摘要均拒绝。当前 Checkpoint 必须带 LSN，另外三种为立即命令；没有开放任意用户回调或任意未来 LSN 的管控 RPC。

控制记录取得固定 3/5 持久化确认后，writer 追加 `ControlCommitted=19`，payload 是命令 ID。读到完整 marker 可以证明其前面的命令已经提交，即使读取集合变化后只剩一个交集副本持有新尾部；裸少数派 Control 不能直接执行。接管封存后的恢复仍可能采用未获回复的控制意图，因此超时不是“肯定未执行”。

follower 将已确认控制记录加入 owner 线程内的待执行集合：有 LSN 的动作在 `apply(N)` 后、`apply(N+1)` 前执行；对 KvFsm Checkpoint，此处执行的是代际切换，后台序列化只读旧代，随后允许继续 apply N+1；立即动作不等待业务 apply。重复轮询不会重做动作。内存集合可以从 Manifest 和已发布 checkpoint 重建，不另外维护一份持久任务表。接管时，未被已发布快照覆盖的 Checkpoint 命令会先复制到新 Manifest，再发布基线 LogRef 和 Ready，保证冷启动 follower 不漏执行；立即切主意图不会复制到新代次。被较新 checkpoint 覆盖的旧请求视为已覆盖，不拿新状态冒充旧 LSN 快照。

## 主备同 LSN Checkpoint

leader 的顺序如下：

1. 暂停接收本 owner 的后续修改，记录 `N = FSM.last_applied()`，封存旧 Log 的 quorum。
2. 向 Manifest 追加 `Checkpoint(command_id, at_lsn=N)` 和提交 marker。
3. 发布起始 LSN 为 `N+1` 的新 LogRef。
4. 在 N 生成本地快照；流式输出同时写本地临时文件和分段 CheckpointChunk。必要时向新 Log 写续约 Heartbeat。
5. 分段写入、封存后，追加 `CheckpointDigest=20`（命令 ID、字节数、CRC32C），再发布 CheckpointSet。
6. CheckpointSet 取得 quorum 确认后，旧日志和旧快照进入原有延迟回收流程。

先封存旧 Log、再发布命令和新 LogRef，使 follower 不会先发现 N+1 数据、后发现要求停在 N 的命令。follower 在 N 调用自己的 `snapshot_to` 生成本地快照；只有 leader 发布公共 Manifest 和 CheckpointChunk。follower 对照 leader 的长度和 CRC32C：摘要稍晚到达时也会回查已生成结果；不一致时停止本机 FSM 服务，保留错误，不静默覆盖证据。

落后或重启的 follower 可以先恢复已发布快照，再重建该 LSN 的本地快照并继续 apply 后续日志。尚未发布完整 CheckpointSet 的请求不算完成：原 WAL 仍保留，后继从 WAL 恢复。已确认的 CheckpointSet 可以覆盖先前未完成的请求。

本地文件是 `checkpoint.tmp → fsync → rename(checkpoint.current) → fsync(directory)`，始终保留最新一份。格式为 `FLC1 | Manifest 长度和 ID | 控制命令长度和编码 | 快照正文 | 正文长度:u64 | CRC32C:u64`；长度均为大端 u64。它是校验和诊断副本；当前启动仍以共享 FHA 的 checkpoint/log 为权威，不直接加载本地文件。

FMaster 默认目录为 `<fha-config路径>.checkpoints/shard-<id>/`，可设置 `Config.local_checkpoint_directory`；FMeta 默认 `<data-dir>/fha-checkpoints/shard-<id>/`。不同进程不能共享同一本地目录。直接构造 C++ Instance 或内存测试可不配置路径，此时生成并比较摘要，但不写本地文件。

`Status` 新增 `local_checkpoint_id/lsn/bytes/crc` 和 `control_commands_executed`。这些字段用于诊断，不证明共享 checkpoint 已发布。

## 指定目标切主

```bash
fha_cli CURRENT_LEADER:PORT transfer-leader SHARD TARGET_NODE EXPECTED_MANIFEST COMMAND_ID
```

对应 RPC 为 `TransferLeader(shard_id, command_id, target_node_id, expected_manifest_id)`，要求启用 FSM；legacy 任意字节模式没有自动执行目标意图的状态机。leader 校验代次，撤销本机写权限和读 Lease，再提交终止型 Manifest 意图。写入失败或回复不确定也不恢复旧 writer。成功表示意图已持久化，不表示目标已完成接管。

目标 follower 在追尾时发现意图，复核其仍属于 Root 当前选择的 Manifest，然后执行正常 Campaign：新 Manifest、Paxos、前驱封存/恢复、排空旧读 Lease、FSM 恢复和新 quorum 心跳。其他 follower 不因这条定向意图主动竞选；目标失联时仍可通过正常故障检测选主。新代次不会重放祖先中的旧切主动作。

原请求可以重试；重复 ID 携带不同目标会拒绝。终止 Manifest 保留，旧 WAL 被回收后仍能判断原意图已提交。FMaster 的 Shard 调度器持久化 Operator 后向当前 leader 发 TransferLeader，随后根据观测确认目标接管，再完成旧 host 的移除，不再直接向目标发送 Campaign。

StepDown 和 ChangeMember 同样以终止型 Manifest 意图开始。ChangeMember 后续的旧 Root quorum 终止证明、新 Root 初始化和排除下线节点的 quorum 规则保持不变。

## 心跳与兼容性

默认最近 100 ms 内有成功的用户日志写，跳过额外 Heartbeat；空闲时才追加。抑制重复心跳使用 quorum 确认时间，授权强读的 Lease 仍从发送时间计算，不能通过迟到回复延长旧主权限。

现有业务 apply LSN 只随用户命令递增，Heartbeat 携带最近业务 LSN。follower 的续约进度是 `(config_epoch, slot, Log序号, quorum确认长度)`，每条心跳推进物理日志位置；不要求看到特定 Heartbeat 才能续约。它不会把少数派长度增长当成进度，也不会因重复、倒退的观察续期。心跳不会制造业务 FSM LSN 空洞。

Manifest 控制协议最初使用 `HeaderV4=21`；当前新世代使用带显式提交水位和失败切块边界的 [HeaderV6](fha-pipeline.md)，新程序兼容读取旧代次以及旧 Log 中的控制记录。旧程序不能解析不认识的版本头；所有承载同一 FHA shard 的进程必须先升级，不支持将 V6 数据直接降级给旧二进制。V6 继续使用原有 FJM1 分帧和 Paxos 协议；业务日志 envelope 与日志 RPC 的乱序等待字段见上述说明。

验证覆盖控制编码、LSN 0、主备本地快照、一次追尾跨越边界、摘要不一致、生产中断、少数派和读取 quorum 变化、指定目标接管、重试/重启/旧代次，以及本地文件原子替换。真实 onebox 验证本地快照和 TransferLeader RPC，并继续覆盖故障接管。
