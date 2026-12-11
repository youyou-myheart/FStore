# vecdb 接入 FStore

FStore 端已经实现薄 C ABI、Go/CGO SDK、同 Shard 条件批写与路由组、范围/反向扫描、Blob 定长恢复与持久删除。协议仍为 bRPC `baidu_std`，没有增加 HTTP/gRPC 网关。使用 Linux C++20、bRPC 动态库与 CGO；构建方法见 [Go SDK](../bindings/go/README.md)。

本仓库提供存储接入能力；[vecdb 的适配提交 500ed9c](https://github.com/youyou-myheart/vecdb/commit/500ed9c1f2d5d6f6f5de180bbab41ead6362ada4) 已合入其 main。实现采用同一 namespace/Collection 的 route group 条件事务，KV/WAL 走 FStore KV，Checkpoint/`.vseg` 走不可变 Blob，Catalog 与对象清理使用可恢复流程。运行方式、真实 vecdb 集群验证和当前限制见 [vecdb 后端说明](https://github.com/youyou-myheart/vecdb/blob/main/docs/fstore.md) 与本仓库的 [联调 Skill](../.agents/skills/fstore-vecdb/SKILL.md)。

这不是 TiKV TxnKV 的完整兼容层：没有跨 Shard 事务、PD TSO 或历史 MVCC；不能直接替换构造函数而保留所有旧语义。下面描述 FStore 侧接口及可选的上层协议；其中 Blob 分段 WAL 是一种接入方案，不代表当前 vecdb 已采用它。

## 1. 同分片条件批写

接口：`ConditionalWriteKV(pool, optional route_key, request_id, compares[], mutations[], optional lease_guard)`。

- `KVCompare.expected_exists` 检查存在性；`expected_value` 检查完整二进制 value。缺失和空 value 不相等。比较至少指定一个条件，`expected_exists=false` 不能同时指定 value。
- 原子地检查全部条件，全部满足才应用整个 Put/Delete 批次。返回 `matched`、首个 `failed_compare`、`lsn`；条件不满足是正常结果，不是网络失败。
- 比较 key、修改 key、回执以及组 revision 在 propose 前获取现有异步行锁，一直持有到 apply。普通 Write 与条件写共用这些行锁。比较集中的只读 key 也会加锁。
- 条件写必须提供 request_id，成功和失败比较都持久化回执。24 小时有效期内，相同参数重试返回原结果/LSN；换参数返回 CONFLICT。有效期后重新当作新操作，所以业务 fencing epoch/revision 仍须单调、不复用，不能只靠 request_id 防止 ABA。
- `lease_guard` 校验同 Pool/Shard 的 Lease ID、generation、session；其锁覆盖检查直到业务批次 apply，过期/撤销不能越过已准入的写。已提交回执优先返回，Lease 后来撤销不会把已提交成功变成失败。
- Lease 是准入与撤销顺序保证，不等同于 TiKV 的“必须在某个全局时间戳前提交”。新主应通过带 lease_guard 的 CAS 更新 owner/fencing epoch；所有业务写都比较此 epoch，再原子修改 WAL head、receipt、metadata。无条件 Write 不自动遵守业务 fencing。

一次条件写只发一个业务 RPC、提交一个业务批次，不为每个 compare 单独提交日志。最多 4090 个 compare+mutation；请求有编码容量限制，包含回执后的实际 FHA 单条日志容量也会在提交前校验。

## 2. 路由组与扫描

键地址为 `(pool, route_key, user_key)`。`route_key` 是持久命名空间的一部分，不能仅在写时传、读时省略。存在但为空的 route 与未传 route 不同；无 route 的旧请求保持原来的按 key hash 路由与命名空间。

路由仍使用版本化 `hash_name(route_key)`，不是 std::hash。服务端校验所属 Shard；不同 key 放进同一个 route group 后可以原子批写。建议一个 Collection 的事务元数据同组，Catalog 使用单独的组。Catalog 与 Collection 之间的更新需要可恢复状态机，不具备跨组原子提交。

`ScanKV` 支持 prefix、包含起点的 start_key、不包含终点的 end_key、reverse、排他游标。单页最多 1024 条，沿用约 4 MiB 字节预算与超大单行前进规则。底层仍是 64 桶的有序合并，不复制整个 FSM。

每个组持久化 revision，成功修改在同一批次增加它。分页 cursor 绑定组、边界和方向，并携带 revision；后续页发现组发生修改返回 CONFLICT，调用方丢弃整次扫描结果后重来。任何组内 key 的插入、删除、更新都会使游标失效，另一个组的写不会。上述校验用于强读；显式 allow_stale 的原始 C++/RPC 请求沿用非一致分页，不能同时要求 expected_group_revision。Go Group 默认强读。

这是乐观一致扫描，**不是保留旧版本的 MVCC 快照**，持续写入可能使扫描多次重试。

`Group.ScanAll` 已按这个协议返回完整结果或错误。多个范围要统一视图时，可传相同的 `expected_group_revision`，或在最后用同组 revision 再验证；不允许把独立两次扫描直接当成同一事务。跨 Shard 归并只提供排序，没有全局一致快照。Watch 同样支持 route_key，只返回该组用户 key，过滤内部 revision/回执。

代价：组内写需串行更新组 revision，限制单个超热 Collection 的元数据吞吐；没有增加跨组全局锁。

## 3. WAL 分段与接管

`BlobWriter` 创建新 Blob 顺序追加。一个记录必须小于等于 backing Space 的 Chunk 大小和 8 MiB RPC 上限；上层可以分段编码大记录。当前 Append 成功确认数据副本，**不等于 WAL head 已发布**。vecdb 应在数据追加成功后，以同组带 lease_guard 的 CAS 原子提交新 head/长度、receipt、metadata，然后向业务返回成功。

接管顺序：

1. 新主取得 Lease，通过 CAS 更新 owner/fencing epoch，使旧主后续 head 发布失败。
2. 调用 `FinalizeBlob(pool, seq_id)`。FMeta 先持久化 `closing=true`，拒绝继续 AllocateChunks；随后逐 Chunk 发 Freeze，真实响应达到 quorum 后记录不可变边界。已有逻辑边界不被更长的未确认物理尾部扩大。
3. 全部边界确定后，持久化 `finalized=true`、总 `logical_length`、`freeze_pending`。任何中途失败保留 closing 和已完成边界，重启/切主可重复执行。只有一条或没有真实 Freeze 响应时不能把缺文件创建为空文件凑 quorum。
4. 创建新名字的新 Blob 段；通过带 fencing 比较的 CAS 发布有序 LogSegment 清单与新 head。Go `NextSegment` 提供第 2、3 步与新段创建，取得所有权和发布清单由业务显式完成。

旧 SDK 即使仍在运行，Freeze 的 quorum 会挡住旧 Chunk 的成功追加；closing 阻止继续分配。这里是单主分段 WAL 协议，不是任意多个 SDK 自动协商写同一 Blob 的完整排他锁。

底层 `CreateBlob` 可只分配目录、不物化 Chunk。若业务预分配了尚不存在的 Chunk，Finalize 不能凭空确定其长度；先正常物化空 Chunk，或保留关闭中等待处理。Go BlobWriter 正常创建会物化它的当前 Chunk。

恢复可以看到崩溃前未确认的尾部：只回放 KV 中已发布 head/水位所涵盖的记录，不把“Freeze 得到的物理长度”当作所有记录都已提交。

## 4. Blob 删除与修复防复活

`DeleteBlob(pool, seq_id)` 在 FHA 中原子标记目录删除、持久化 GC 清单。返回表示逻辑删除已经提交；`GetBlobDeletion` 查看逐节点进度、最后错误与 cleanup_complete。旧 Create 幂等回放、分配、定位、定长与 SDK 读取均不能复活该 Blob，名称/seq_id 不复用。

FMeta leader 后台每秒推进有界批次，向历史分配位置及当前所有 FServer/Volume 传播永久删除，每次最多 8 个 Chunk 请求；每个目的地保存连续完成游标。离线位置不计成功，切主从 FHA 恢复继续；新加入的地址在后续轮次补发。原始 Chunk 清单保留，FMeta 不在发现缺失文件后擅自认为 GC 完成。

FServer 先 fsync `.chunk_deletions/<bucket>/<id>` 墓碑，再把数据移进原有回收站，24 小时后物理清理。墓碑不随回收站清理，Create、Restore、Repair 都拒绝。RPC 必须显式确认支持永久删除，旧版服务的空响应不能被计成功。PG inventory 排除墓碑数据；RecoveryMonitor 遇到墓碑传播删除，PG 复制遇到目标 DELETED 不再恢复旧副本。所有 FHA 的 metaspace Chunk 禁止走这个接口。

这是安全优先的首版：目录、端点游标和 FServer 墓碑暂不回收，删除数量长期增长会占用元数据/文件系统空间。清除这些记录需要集群级“所有旧位置不可能再返回”的回收水位，不能简单沿用 24 小时 TTL。物理 Chunk 损坏导致无法移入回收站时保留 GC 失败，不伪造清理成功。升级时应先升级全部 FServer，再启用删除。

## 5. 客户端与验证

`libfstore_c.so` 使用带版本/size 的纯 C POD，`submit/poll/release_result` 驱动异步 C++ SDK；没有 protobuf/C++ 类型暴露给 Go。输入在 submit 时复制，结果由 owner 管理。Go Client 固定一个 OS 线程，可同时推进多个请求；C++ 对象在同一线程销毁，Go 对象仍由 Go runtime 管理。唯一允许外部线程调用的 ABI 是 wake，关闭时同步其生命周期。

强读成功绕过旧主后更新首选节点；模糊写错误不自动重发，同时失效旧路由，便于显式重试时重新发现。提供 Refresh；FMaster endpoint 仍由调用方指定。取消未发出的操作可以终止；取消在途操作只停止等待，不能回滚远端写入。必须区分 CAS request_id 重试和不能盲目重试的 Blob Append。

验证包括 CAS 竞争/行锁/空值/失败回执、Checkpoint 与切主、范围/反向扫描参考模型、跨页 phantom、Lease 撤销排序、分段恢复、删除断点、墓碑经过 24 小时回收后仍生效、纯 C 编译与线程限制、Go 并发/race。真实 `vecdb_onebox` 使用 5 FServer + 3 FMeta + 1 FMaster，杀掉两个先后承载主节点的 FMeta，让一个 FServer 离线再上线，检查数据、回执、定长、GC 与防复活。详见 [测试体系](testing.md)。这些是 FStore 接入能力测试，不是 vecdb 向量检索、Compaction 或完整业务性能验收。
