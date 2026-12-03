# FHA Chunk 的 PG 路由与迁移

PaxosRoot、Manifest、Log 和 Checkpoint 都通过 `chunk_id → metaspace PG → epoch + 五个位置` 访问。原始 Root ID 是长期启动入口；它所属 PG 的位置可以变化。原始五个 `meta_endpoints` 是启动种子，不再把所有后续文件固定在那五台机器上。

## 位置与投票资格

普通日志的位置取所属 PG 的路由。每个正在写的 Chunk 固定创建时的 epoch 和副本位置，失败位置继续按当前 Chunk 排除；位置变化后原写入无法沿旧 offset 自动接到新集合。新 Chunk 从正常 PG 分配，恢复中的 PG 不接受新建。

Paxos 的逻辑成员仍由 ChangeMember 决定。活动 Root 所在 PG 要迁移时，FHA 先在其他正常 metaspace PG 分配新 Root，成员取目标 PG 的五个位置，在旧日志和旧 Root 上完成既有转移协议。被故障检测排除的位置不能贡献旧转移 quorum。目标优先选择已经完成迁移的正常 PG；若目标还包含暂时离线的成员，仍须有固定三份确认，后续该 PG 的迁移继续替换其 Root。

旧 Root 的已确认转移记录归档成完整的、连续的 Chosen 记录序列。归档保留每条记录的 ballot、值和确认位图，最后一条必须是指向新 Root 的 ChangeMember。Accepted-only 尾部、缺失的 Chosen 前缀或冲突的已接受值都不能归档。归档后 Root 为只读，同时保留 `.paxos` 历史保护标记。它可以迁移到新机器，不能变成可重新投票的空白副本。

读旧 Root 时，配置中的保留成员映射到同名位置，缺失成员与 PG 剩余位置按确定顺序一一对应；只允许从替代位置读取只读 Root。每轮读取的物理节点互异，机器地址被重新使用也不会产生重复计票。写入不能通过这种映射取得新的投票资格。

## 恢复流程

`RecoveryMonitor` 扫描 metaspace 的 200 个 PG，沿用服务故障宽限期和持久化 PGRecovery。只有至少三个旧位置健康且有替换位置时才创建任务。

1. **PREPARING**：FMaster 发布 PG repair 路由。FServer 持久化 DRAINING 状态，禁止新建文件，已有文件可完成转移。FMaster 先让本地配置 FHA 切走，再通过 `FhaService.DrainPG` 通知 FMeta。检查 PG 中每个 Root 都有可归档的终止证据，随后把源位置改为 SOURCE、目标改为 TARGET。
2. **SEALING**：源 quorum 已隔离追加。普通 Journal 封存后验证前缀兼容，从最长完整内容补齐源位置；Root 按已确认记录归档，禁止按原始文件长度选择 Paxos 状态。分页采用所有来源共同覆盖的区间，包含缺失副本的文件。
3. **COPYING**：源 FServer 向替换 FServer 大块推送封存内容，复用 `RepairChunk/ReceiveRepairBlock`、后台 LOW 子队列和 8:1:1 限流。接收端以恢复 token 校验 SOURCE/TARGET 状态，原子发布文件；终止 Root 另行校验证据。
4. **VERIFYING**：比较所有新位置的类型、容量、封存状态及完整逻辑内容。
5. **ACTIVATING**：新位置持久化 ACTIVE 与新 epoch，FMaster 再发布 NORMAL 路由。FConfigSync 的既有增量推送传播变化。旧位置返回后，心跳下发 RETIRED 隔离；本次不物理删除旧文件。

PG fence、目标路由、恢复 token 和转发信息都先 fsync 再确认。SOURCE 不允许退回 DRAINING；同一 token 不能换目标。重复执行当前阶段是幂等的，FMaster/FServer 重启后继续已有任务。FMaster 配置 FHA 每 64 次配置提交生成一次 Checkpoint，限制大量阶段更新后接管时需要重新物化的日志量；Checkpoint 仍保留原有单块容量限制。

## 重启发现

FMaster 先从本地配置备份加载 PG 路由，再恢复 FHA 并验证权威配置。FMeta 从 FConfigSync 获取当前配置。备份落后时，访问旧 epoch 会被拒绝；客户端查询种子位置的元数据 PG 状态，并向返回的新位置确认至少三个完全一致的 ACTIVE 路由，才能更新物理地址。

发现路由后立即中止本次 FHA 操作，下一次从头执行，避免在一次 quorum 中混用新旧 epoch。通过存储节点发现的路由仅用于恢复访问；创建新 Chunk 仍须等待复制配置确认该 PG 为 NORMAL。此机制用于 PG 定位，不增加独立的“最新 PaxosRoot”服务。

读取旧 Root 的新位置后，沿其转移记录找到新 Root，再按新 Root 自己的 PG 查询位置。Manifest、Log、Checkpoint 各自独立路由，Paxos 成员变更不隐含这些文件跟随相同机器。

启动仍需要能联系到已知 PG 路由中的节点，从其取得可确认的新路由；若所有已知入口都不可达，需提供更新的集群路由备份/种子。旧 Root 逻辑对象和已确认转移链暂不回收。

## 验证

`fha_pg_routing` 覆盖持久化 fence、禁止重新打开 SOURCE、固定写入 epoch、路由发现的三份确认、完整操作重试，以及 A/B/E 离线后仅 C/D/F 存活时从旧 Root 找到新 Root 并恢复 FSM。

`metadata_pg_recovery` 启动 6 个 FServer、2 个 FMaster、2 个 FMeta。写入 Blob 目录及 KV、Checkpoint 后杀掉一个 FServer，迁移中重启 FMaster 与一个源 FServer，验证 200 个 metaspace PG 全部补齐。随后再停止两个旧位置，从迁移前的 FMaster 配置备份冷启动，重启 FMeta，核对 KV、已分配 Chunk ID，并继续分配 Chunk。用户数据 PG 固定在存活的 C/D/F 上，使最后的分配检查只依赖元数据恢复，不混入另一项用户数据 PG 故障恢复。
