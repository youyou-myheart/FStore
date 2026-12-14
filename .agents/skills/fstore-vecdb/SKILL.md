---
name: fstore-vecdb
description: 对接或验证 vecdb 的 FStore 后端、Go/CGO/C ABI、单组条件事务和 Blob 存储；用于两仓库兼容性、真实集群联调、重启恢复和不依赖跨 Shard 事务的检查。
---

# vecdb 与 FStore 联调

区分两个仓库：FStore 提供存储协议和 SDK；[vecdb](https://github.com/youyou-myheart/vecdb) 提供业务适配器。先确认两边的 commit、工作树与 `go.mod` 依赖版本。vecdb 后端适配已随 `500ed9c` 合入 main；继续工作时读取实际 checkout 的 `docs/fstore.md`，不要停留在旧的接入提案。

## 依赖与集群

1. 按 [Go/C SDK](../../../bindings/go/README.md) 构建安装 `libfstore_c` 与头文件。跨 Go module 引用必须使用安装的头文件，不能依赖上游压缩包外的源码目录。
2. 验证真正的 Go compiler：`go version`；使用 Linux CGO，设置 `CGO_CFLAGS`、`CGO_LDFLAGS` 和动态库路径。
3. 按 [onebox Skill](../fstore-onebox/SKILL.md) 准备普通 Space/Pool 和 ready Shard。用户 Pool 不能绑定 metaspace。
4. `FSTORE_WRITE_BLOCK_BYTES` 不超过 backing Space 的 Chunk 容量；从 manifest 取得真实 FMaster 地址。

vecdb 的示例构建/启动（在 vecdb 根目录）：

```sh
go build -tags=fstore -o vector-server ./cmd/vector-server
export STORAGE_BACKEND=fstore
export FSTORE_MASTER='<实际 FMaster 地址>'
export FSTORE_POOL=vecdb
export FSTORE_BUCKET=vecdb-objects
export FSTORE_WRITE_BLOCK_BYTES=65536
export DATA_BACKEND=txn
# NAMESPACE、DIMENSION、API_TOKEN 按本次独立业务实例配置。
./vector-server
```

原生 SDK 安装路径使用现场值。数据面仍为 bRPC，不因 Go 接入引入 FStore HTTP/gRPC 网关；vecdb 自身已有的对外 API 属于另一层。

## 一致性检查

- 先核对 vecdb `docs/fstore.md` 与 `docs/blob-state.md`。数据、Collection 和 Graph 日志及状态批次走 Blob，内存 FSM 提供读视图。FMeta KV 保存日志域根及写入者索引，新版还在独立域登记临时分配名称。接管要封住旧链并验证引用后才能清理未发布候选。
- 同一 namespace/Collection 的 head、receipt、数据与 fencing key 使用同一个 route group；不同 Collection 可分布到不同 Shard。跨组访问报错，不能拆批伪装原子事务。
- 内存版本保护读改写、范围幻读与分页一致性；业务条件写在日志 owner 内完成，不调用 FMeta 条件写。只有安装日志 writer epoch/root（含 Checkpoint 换代）使用 KV CAS，没有历史 MVCC/PD TSO。
- 原本依赖 TiKV 时间戳的缓存租约、RawKV 等捷径必须按后端能力关闭或重新证明；epoch/fencing 在实际写入时验证。
- 不可变 Blob 完成 Finalize 后发布引用；活跃日志段必须先持久化可发现链接，才能确认其业务写。接管关闭完整旧链、恢复 CRC 正确帧，再开放新主。Catalog 删除、对象前缀 fencing、GC intent、Checkpoint 后 GC 重试须跨重启有效。
- 超时结果未知时按协议使用相同 request_id 和参数恢复。旧 KV namespace/Bucket 必须离线迁移，使用新建隔离集群验证 `cmd/fstore-migrate` 的只读预检、重复执行、对象和 WAL 读回。保留历史数据，禁止对正在运行的库执行迁移。

## 验证

FStore 侧先核对 CTest 注册，再跑 C ABI/Go/vecdb primitives；这些测试不等于运行了 vecdb：

```sh
ctest --test-dir build -R '^(vecdb_metadata|permanent_delete|c_abi|c_header|go_sdk|vecdb_onebox)$' --no-tests=error --output-on-failure
```

vecdb 侧在其仓库使用已安装 SDK 和一个新的 artifact 目录：

```sh
go test ./...
go test -race -tags=fstore -c -o /tmp/vecdb-fstore.test ./internal/vector
go build -tags=fstore -o /tmp/vector-server-fstore ./cmd/vector-server
# FSTORE_SOURCE/FSTORE_BUILD_DIR 是 FStore checkout 和构建目录的绝对路径。
VECDB_FSTORE_SERVER_BINARY=/tmp/vector-server-fstore \
  python3 scripts/fstore-onebox.py "$FSTORE_SOURCE" "$FSTORE_BUILD_DIR" \
  /tmp/vecdb-fstore.test /tmp/vecdb-fstore-new-results
```

该脚本启动自己的故障测试集群并清理进程。验证 CAS、两个底层 Shard、扫描冲突、真实 Blob、多租户 Checkpoint/WAL、FMeta 故障、FServer 离线、vecdb 进程重启及 API 查询。报告未配置而 skip 的测试、单 Collection 的 Shard 容量限制、独立 Manager 缓存同步边界和是否完成持续负载验收。两个仓库各自提交，明确消费者依赖的已发布 SDK commit。
