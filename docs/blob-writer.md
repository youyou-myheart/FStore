# Blob SDK 写失败切 Chunk

Pool 的顺序写入使用 `sdk/blob_writer.hpp` 的 `BlobWriter`，链接 `space_client`：

```cpp
chunkstore::BlobWriter writer(master_endpoint, "logs", "blob-name", "stable-create-id");
writer.append("first");
writer.append("second");
writer.close();
```

一个 Writer 对应一个新 Blob，由一个调用线程顺序使用。单次追加不跨 Chunk，大小不超过 Chunk 容量和 8 MiB RPC 上限。成功追加复用现有 bRPC 客户端，不访问 FMaster/FMeta；容量不足时切换 Chunk。析构不做网络请求，调用方应显式 `close()` 并处理错误。

## 失败处理

1. 任一副本追加失败（包括超时、Seal/Freeze 拒绝）即停止向该 Chunk 写入。普通 Blob 追加仍要求所有副本成功；FHA 日志继续使用自己的 quorum 追加协议。
2. 以该 Chunk **最后一次成功追加后的长度**调用 `FreezeChunkAtLength`。复制客户端现按 quorum 确认：3 副本要求 2 个 ACK，5 副本要求 3 个 ACK。
3. 将 Chunk 的逻辑有效长度提交到 FMeta `FinalizeChunk`。Freeze 未达 quorum 时设置 `freeze_pending=true`，表示本次 Freeze 未获多数派确认。FHA/KV 持久化这条 Blob 元数据。
4. 长度记录成功后才通过 FMeta 申请新 Chunk。分配使用稳定的 `writer-roll:<old_chunk_id>` 请求 ID，丢回复后重试不会另分配一个 ID。
5. 把失败请求的数据在新 Chunk 的 offset=0 重试一次。第二次失败也会封存、登记旧边界，然后返回错误；下一次调用继续申请新 Chunk，不复用已放弃的 ID。

FMeta 长度写入失败或结果未知时，Writer 保留待完成状态并返回错误，不分配新 Chunk。下次 `append()` 先重试同一个长度记录；`close()` 失败则重复 `close()`。成功返回的数据长度不会因为这些重试重复增加。

## 物理长度与逻辑长度

例如上次成功写入为 3 字节 `abc`，随后追加 `def` 在一个副本失败，其余副本可能已经保存 `abcdef`。旧 Chunk 的 Blob 有效长度仍是 3，新 Chunk 保存 `def`。后台 Seal/修复可以保留最长的 6 字节，但读取 Blob 时不能把旧 Chunk 的尾部 `def` 再读一次。

因此切换时即使 Freeze 达到 quorum，也记录逻辑长度：未参与 Freeze 的少数副本可能更长。这里记录的是 Blob 的数据边界；RecoveryMonitor 的修复任务本身仍然只在内存登记，不持久化。

`FinalizeChunk(space/pool, chunk_id, length, freeze_pending)` 按 Chunk ID 和不可变长度幂等；不同长度重试会被拒绝。长度可以是 0。`freeze_pending` 可从 true 更新为 false，重试不会反向改回 true。该字段记录 Freeze 确认情况，后台物理 Seal 不会自动把它改成用户 Freeze 成功。

`ListBlobChunks.closed_chunks` 返回当前页已记录的边界；`LocateChunk.chunk.closed` 返回单个 Chunk 的边界。它们进入 FHA 的 Checkpoint/日志，主备切换后保留。`read_blob_chunk()` 每次向 FMeta 查询边界，再读取副本；重新取得的 `SpaceChunk` 句柄也检查边界并禁止追加。裸 `ChunkClient` / `ReplicatedChunkClient` 是物理 Chunk 接口，不查询 Blob 元数据，也不会替调用方分配 ID。持有旧路由的句柄应重新打开后再按 Blob 边界读取。

第一版 Writer 不支持多个写入者并发修改同一 Blob，也不支持进程崩溃后自动恢复一个尚未关闭的 Writer。它保证运行中切换的顺序和重试，不以析构或未获确认的请求代替持久化提交。

## FMeta 冻结并恢复旧 Chunk 的长度

新增 `FMetaService.FreezeBlobChunk(pool, chunk_id)`，对应 SDK：

```cpp
auto recovered = co_await metadata.freeze_blob_chunk_async(old_chunk_id);
// recovered.closed().length() 已由 FMeta 写入 Blob 元数据的 ChunkExtent。
// 后续申请新 Chunk；旧 Chunk 不再复用。
```

这是接管流程使用的恢复操作：新 SDK 不猜测长度，也不分两次自行提交 Freeze 与长度。FMeta 在 Blob 异步行锁内验证 Chunk 归属、取得当前 PG 路由，向所有位置并发发送 FreezeChunk；必须取得严格多数的持久化冻结回复。没有已提交的边界时取这些回复中的最大长度；已有边界始终保留，不把未知物理尾部追加到 Blob 的逻辑内容。只有冻结到该长度的副本达到 quorum 才清除 `freeze_pending`，否则保留待拉齐标志，副本数据修复仍由 RecoveryMonitor 处理。

随后 FMeta 在一个 KV/FHA batch 中持久化 ChunkExtent 和 Blob revision，成功后才返回。这个已恢复长度可能包含旧 SDK 未收到成功回复的尾部；它表示冻结后的恢复边界，不是逐请求提交凭证。接口不负责比较内容校验和，沿用既有最长副本恢复规则。

- Freeze 未达 quorum：返回错误，不提交长度，调用方不得据此开始接管。
- Freeze 后提交失败/回复丢失：用同一 Chunk ID 重试。Freeze 幂等；已提交的逻辑长度不可变。
- 等待期间失去 FHA 读租约或 PG 路由变化：返回错误，不使用旧路由结果提交。
- 缺失文件不计为长度 0，也不计为冻结确认；多数副本实际存在且冻结为 0 才能提交空 Chunk。
- 数据 RPC 使用 100 ms 单次超时，失败由上层重试；不在 Shard owner 上长时间等待慢盘，使其可以继续租约维护。

此接口关闭一个已分配的 Chunk，不等于取得 Blob 的独占所有权。当前 `BlobWriter` 仍是单写者接口；自动的多 SDK 锁协商和旧 SDK 分配新 Chunk 的权限拦截尚未接入，不能仅调用此接口就宣称支持完整多写。当前 append ACK 仍是数据副本 ACK；接管方通过上述 Freeze 持久化缺失的长度，不新增每次 append 的元数据 RPC。

### 两个 SDK 都存活时的快速交接

新 SDK 向旧 SDK 的明确 lease ID/generation 发起通知，`topic="blob.handoff"`，`payload=old_chunk_id`，仅一个目标。旧 SDK 从 `NotificationReader` 收到后调用：

```cpp
auto completed = co_await old_writer.handoff_async(*old_session, notification_id);
```

Writer 立即关闭新写入入口，等待已有 append 完成，取得最后成功的长度，通过 `AckNotifyRequest.blob_handoff` 发送 `chunk_id`、`length`、`writer_stopped=true`。FMeta 验证 Pool/Shard、通知目标、会话、通知携带的 Chunk ID、Chunk 归属及容量；在同一 KV/FHA batch 中更新 Blob revision/ChunkExtent 和 Notify ACK。任一项失败都不会产生成功交接的 ACK，重试必须使用相同的 Chunk 和长度。

新 SDK 用 GetNotify 或 Watch 得到 COMPLETE 后，检查目标会话和 `ack.blob_handoff`，可以直接使用该长度，再刷新 Blob 元数据并分配新的 Chunk。普通“收到消息”ACK 被此 topic 拒绝。正常路径不向 FServer 查询长度，也不要求先物理 Freeze，故新产生的边界标记 `freeze_pending=true`；旧 Writer 永久停止向该 Chunk 追加。失联接管仍须调用 FreezeBlobChunk，不能把 Lease 过期或 Notify 超时当成执行 ACK。

如果在途 append 因故障切换了 Chunk，原通知的 Chunk ID 与实际停写位置不符，交接会被拒绝；刷新 Blob 后以新的 Chunk ID 发起通知，不能把新位置的长度套用到旧 ID。此版本提供明确的交接原语，尚未把所有 SDK AllocateChunks 调用纳入统一的 Blob 所有权授权检查。


## 整段 WAL 恢复与删除

新增 FMeta/DistributedClient `FinalizeBlob(seq_id)`：先持久化 closing 状态并拒绝新分配，
逐 Chunk Freeze 达到 quorum 后保存边界，最后记录 finalized、logical_length 和 freeze_pending。
失败时保存已完成进度，重启/切主可继续；缺文件不能算作空文件 ACK。
Go `NextSegment` 在完成旧段定长后创建新段。旧段没有业务确认的尾部不能自动计入已发布 WAL head，
需要依据 KV 中的提交水位回放。

`DeleteBlob(seq_id)` 持久化逻辑墓碑与 GC 清单，立即拒绝目录操作；`GetBlobDeletion` 查看后台进度。
FMeta 在历史和当前 FServer/Volume 传播永久墓碑后，把数据移入已有 24 小时回收站。
断连目标保留重试，墓碑不随回收站过期；后台修复/旧 Create/Restore 都不能复活 Chunk。
新删除协议需要所有 FServer 支持，旧服务端未确认永久墓碑不会被计为成功。
详细语义与首次接入限制见 [vecdb 接入](vecdb-integration.md)。
