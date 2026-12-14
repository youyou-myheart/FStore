# FStore Go / C SDK

Linux、C++20、Apache bRPC、protobuf、Go 1.20+ 与 `CGO_ENABLED=1`。没有网关；线上使用 bRPC `baidu_std`。Go module：`github.com/youyou-myheart/FStore/bindings/go`。

应用还可以单独引入 `github.com/youyou-myheart/FStore/bindings/go/fha`，为自定义 FSM 使用五副本 FHA。见 [FHA 接入说明](../../docs/fha-sdk.md)和 [Go 示例](fha/example_test.go)。

## 构建与使用

先按仓库根目录说明安装 bRPC/protobuf，并配置 PKG_CONFIG_PATH：

```sh
cmake -S . -B build -DFSTORE_GO_EXECUTABLE="$(command -v go)"
cmake --build build -j4
# libfstore_c.so 位于 build，依赖的 bRPC/protobuf 也必须能被动态加载。
cd bindings/go
export CGO_LDFLAGS="-L$(pwd)/../../build -Wl,-rpath,$(pwd)/../../build"
go test -race ./...
```

C ABI 位于 `src/sdk/c/fstore.h`，可单独 `cmake --build build --target fstore_c`。
`cmake --install build --prefix /your/prefix` 安装库与 `include/fstore/` 下的 `fstore.h`、`fstore_fha.h`。
部署保留 `.so` 的 SONAME 链接及依赖库；不要求 vecdb 编译 C++ 源文件或生成 protobuf 绑定。

在独立 vecdb 工程中通过 Go module 引用时，父目录的 C++ 头文件不在 Go module 压缩包内，
应使用已安装的原生 SDK（自定义路径示例）：

```sh
export CGO_CFLAGS="-I/opt/fstore/include/fstore"
export CGO_LDFLAGS="-L/opt/fstore/lib -Wl,-rpath,/opt/fstore/lib"
# 另按环境设置 LD_LIBRARY_PATH，使 bRPC/protobuf 依赖可加载。
go test ./...
```


```go
ctx := context.Background()
client, err := fstore.Open(fstore.Options{Master: "127.0.0.1:8090", Pool: "vecdb"})
if err != nil { return err }
defer client.Close()
collection := client.Group([]byte("collection/42"))
absent := false
result, err := collection.ConditionalWrite(ctx, "operation-42",
    []fstore.Compare{{Key: []byte("revision"), Exists: &absent}},
    []fstore.Mutation{
        {Key: []byte("revision"), Value: []byte("1")},
        {Key: []byte("receipt/42"), Value: []byte("committed")},
    }, nil)
if err != nil { return err }
if !result.Matched { /* 乐观锁冲突，不能视为写成功 */ }
rows, err := collection.ScanAll(ctx, fstore.ScanOptions{Prefix: []byte("receipt/"), Limit: 128})
```

KV 身份包含 route group，读写必须使用同一个 Group。空 Group 与旧的无 Group 命名空间不同。
`Request`/`Client.Do` 暴露完整 ABI，常用操作有 Group Get/Write/ConditionalWrite/Scan/Watch、Lease、BlobWriter 和 FinalizeBlob/DeleteBlob。
`Request.ExpectedRevision` 可用于校验多范围 Scan 的统一组 revision；`ScanAll` 自动携带分页游标，冲突时返回错误并丢弃部分结果。

## WAL 接管示例

1. `group.GrantLease`，再带 Lease 用 ConditionalWrite 比较旧 epoch，发布新的单调 fencing epoch。
2. `client.NextSegment(ctx, oldSeq, newName, stableCreateID)`：旧段 Freeze/定长持久化后创建新段。
3. `writer.Append` 写记录，随后 ConditionalWrite 同时比较 epoch/head，修改新 head、receipt、metadata；只有后者成功才给业务 ACK。
4. 定期 KeepAlive；只有数据已从业务引用集合移除，才 DeleteBlob。轮询 BlobDeletion 获得物理传播进度。

完整协议和兼容边界见 [vecdb 接入说明](../../docs/vecdb-integration.md)。这不是 TiKV TxnKV 的 drop-in 替代；不支持跨 Shard 事务、全局时间戳或 MVCC 历史快照。

## 并发、取消、错误

- Client 可从多个 goroutine 调用，内部一个 `runtime.LockOSThread` owner 运行异步任务。`MaxPending` 默认 256，原生结果按此数量限额；队列满时等待 context 或队列空位。
- 一个 BlobWriter 顺序追加，多个 Writer 可以并行。单次 Append 不超过 Chunk 容量或 8 MiB。大记录需业务拆分/封装。
- 输入切片提交时复制，调用返回后可以重用。Go 不能在方法尚未复制完成时并发修改输入。
- 已发出的写取消/超时可能已经提交。ConditionalWrite 用相同 request_id、相同参数重试；**不要盲目重试 Append**。请求 ID 幂等期为 24 小时。
- 取消的 Blob 创建如果远端成功，SDK 回收本地 writer handle，但远端目录保留，可按名字查询后定长/删除。Close 等待已发操作完成，释放 C++ 对象；不替用户 finalize Blob。
- `*fstore.Error` 保留错误域和原始 code；比较失败是 `Matched=false`。强读恢复到新主后缓存其位置；写网络错误返回后可 Refresh 并由业务决定重试。
- 裸 C 调用方必须自己保证 open/submit/poll/release/close 在同一 OS 线程。wake 只负责唤醒，必须与 close 同步。

## 测试

构建时找到真正的 Go compiler 后，会生成 `fstore_go_test` 并注册以下 CTest：

```sh
ctest --test-dir build --output-on-failure -R '^(vecdb_metadata|permanent_delete|c_abi|c_header|go_sdk|vecdb_onebox)$'
FSTORE_VECDB_ARTIFACTS=/tmp/vecdb-onebox ctest --test-dir build -V -R '^vecdb_onebox$'
```

Go 独立测试不启动集群；`TestCluster` 由 Python onebox 编排，通过真实 C ABI/bRPC 验证并发 CAS、扫描、fencing、Blob 换段、FMeta 故障和离线副本 GC。独立 `go test` 中会明确 skip 此用例。
