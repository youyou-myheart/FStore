# FHA 成员变更

`FhaService.ChangeMember` 和 `fha_cli HOST:PORT change-member SHARD REQUEST.json`
提供显式的 PaxosRoot 迁移。新 Root ID 由调用方分配，必须全局唯一；FHA 不自动分配这个 ID。
请求应发给 shard leader，并保存完整请求用于结果不确定时重试。

例如旧成员 `[A,B,C,D,E]`，新成员 `[A,B,C,D,F]`：旧 Root 的
Prepare、Chosen 仍面向所有旧成员；Accept 发送给本轮 Prepare 已确认的成员，
也包括 E。E 可保存完整变更和迁移指向，
但 E 的 ACK 不计入转移完成条件。只有 A/B/C/D 中至少三个确认才能完成。
Prepare 和 Accept 都检查这个条件。旧日志的意图使用普通日志 quorum；
仅写成意图不代表切换完成。

FHA 按稳定成员身份计票。各进程的本地成员数组可以采用不同顺序；Prepare、
Accept 的本地确认先映射到变更记录的 `old_members` 位置，再判断 quorum 和
生成 Chosen 位图。读取已接受的变更时，也先校验 Root ID 与成员集合，
再允许恢复写入。没有配置成员身份或成员集合不匹配时拒绝恢复该变更。

## 请求与状态

先用 `fha_cli HOST:PORT status SHARD` 取得当前 `root_chunk_id`、
`config_epoch`、`manifest_id` 和有序 `members`。构造请求：

```json
{
  "change_id": "replace-e-20261201",
  "epoch": "1",
  "old_root": "root-1",
  "new_root": "root-1-config-1",
  "manifest_id": "manifest-CURRENT",
  "old_members": ["10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000", "10.0.0.4:9000", "10.0.0.5:9000"],
  "new_members": ["10.0.0.1:9000", "10.0.0.2:9000", "10.0.0.3:9000", "10.0.0.4:9000", "10.0.0.6:9000"],
  "excluded": 16
}
```

`epoch` 必须等于当前配置版本 + 1。`excluded` 是按 **old_members 的顺序**
编号的五位位图，16 表示排除第五个成员。新集合中已删除的成员自动不计票；
该字段还支持地址不变、旧 Paxos 文件丢失的情况：保持 new_members 不变，
排除丢文件的位置，分配新 Root。不能重新创建那个位置的旧 Root。
有效确认成员必须至少有三个。RPC 会规范化网络地址并拒绝重复成员。

同一个 change_id 不允许换参数。超时或 UNAVAILABLE 不表示没有写入，
不得据此另发一项不同变更。应重试原请求或让后续接管恢复该变更。
重启后的 follower 会沿持久化转移链识别完成状态；同一请求不会触发选举、
封存健康 leader 的日志或新建 Manifest。帮助完成尚未完成的转移也不会自动
成为 leader。只有发起变更的当前 leader 会在切换后主动竞选；其余节点的
竞选由正常故障检测超时或显式 `campaign` 触发。
Status 新增当前根、配置版本、投票成员，进度比较将配置版本排在 slot 前，
因此换 Root 后 slot 从零开始不会阻止故障检测窗口更新。

## 持久化步骤与接续

1. leader 先准备新 Root，在至少三个新成员上确认有持久化创建保护的文件。
   这一步只准备文件，不写新 Root 的选举记录。新 Root ID 必须全局唯一。
   准备失败时尚未写变更意图，旧 leader 仍可继续服务。
2. leader 在当前 Manifest 追加 `ChangeMember` 控制命令及提交 marker。它携带完整请求，
   不消耗用户 LSN，不进入用户 FSM。无论该写是否返回成功，本地旧世代不再接受新写。
3. 封存并恢复已选定世代，保留已提交数据。在旧 Root 的下一 slot 用 Paxos
   选定同一项终止转移记录。记录编码包含变更 ID、版本、根 ID、Manifest ID、
   新旧五成员和排除位图，恢复时不会丢失计票规则。
4. 只有保留成员的三个 Accept 确认才签发 Chosen 标记。其位图在读取时再次
   按记录内的规则验证，不能用包含 E 的普通三票伪装成完成。
5. 终止转移记录选定后，才能在新 Root 选定当前 Manifest 为 slot 0 的初始值。
   只有本进程已确认创建保护的副本参与新 Root 的读取、Prepare、Accept 与 Chosen。
   随后原 leader 竞选创建新 Manifest，
   恢复原日志并应用 FSM 后提供服务。
6. follower 读到旧 Root 的终止记录会接续新 Root 初始化和跟随。若只留下
   旧 Manifest 意图，接管者在激活前驱时发现它，完成转移后再继续选主，不能把意图
   当普通控制记录丢掉。帮助初始化不直接赋予 follower 领导权。

若 A/B/E 已 Accept，但 C/D 没有成功，旧 Paxos 的已接受值仍须保留，
但不能启用新 Root；已经准备的文件保持为空。恢复继续采用同一变更，待 C
或 D 确认后才完成转移。
旧 Root 上已经接受转移的副本禁止后续 slot 的 Prepare/Accept，旧请求所持
有的过期 offset 由 CAS 拒绝；最终选定转移后，普通提案也会被终止检查拒绝。

Paxos 文件旁的 `.paxos` 创建保护文件随文件及目录一起持久化。即使根文件
丢失，迟到的创建请求、重试、普通 journal repair 都不能将它重新补成空根。
不要删除保护文件，也不能把丢失全部持久历史的空盘直接复用为原成员身份；
整盘替换应使用新的成员地址。本版尚未提供存储 incarnation 的网络绑定。

与初始集群的严格五节点 `bootstrap` 不同，转移目标允许只准备三个位置。
例如 C、E 停机时，旧 A/B/D 可确认终止，新 A/B/D/F 可完成启用，无须等待 C。
从未创建过新 Root 的节点恢复后，可由转移帮助流程创建并确认保护；丢过
该 Root 文件的节点则由已有保护文件拒绝重建，不计入可用副本。
创建响应丢失的节点也不在本进程中计票，直到后续帮助流程确认其创建保护。
后续竞选也会重新确认这些位置，已经运行的 follower 无须重启即可使用后来
恢复的副本；普通 `observe` 保持只读，不在心跳观察中创建 Root 文件。
准备检查无法保证节点之后不会故障；若终止旧 Root 后新 quorum 又失效，仍
会停止服务，等待同一变更恢复，不能退回旧配置继续写。

## 与普通数据修复的边界

成员变更只改变 **Paxos 投票成员**。Manifest、Log、Checkpoint 的存储位置
分别使用各自 PG 的当前路由，其缺失副本按普通 PG/Chunk 修复流程处理；ChangeMember
不会暗中把所有日志迁到新投票集合，也不把 Paxos 历史当普通文件拷贝。
新配置仍需要普通日志的多数派可用才能恢复并服务。

显式 RPC/CLI 可发起成员变更。整 metaspace PG 故障迁移时，RecoveryMonitor 通过 DrainPG 驱动活动 Root 的 ChangeMember；已经终止的旧 Root 归档后随 PG 复制，重启按 PG 的当前位置读取转移链。PG 动态路由和过期备份恢复见 [FHA PG 恢复](fha-pg-recovery.md)。在线单个 Paxos 文件丢失的自动巡检触发仍未覆盖，可通过显式 ChangeMember 处理。旧 Root 的逻辑转移链不自动 GC，普通 Journal 的最长前缀修复不能用于活动 Paxos 状态。

首次部署的 bootstrap 要求五个位置可用；ChangeMember 的目标准备和新 Root
运行需要三个确认，同时仍必须满足旧配置的三个有效保留成员确认。变更期间
会短暂停写；根空间耗尽、有效保留成员少于三个或日志 quorum 不可用时失败关闭。
新 Prepare 摘要和 ChangeMember 记录需所有 FHA 进程升级；新 Root 的远端创建
还要求 FServer 返回 `paxos_guarded=true`，旧版服务器不能被当作安全创建成功。
