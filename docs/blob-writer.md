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
