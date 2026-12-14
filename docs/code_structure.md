# 代码结构与依赖

代码按进程职责和共享模块组织。进程入口、后台任务与本机存储实现放在对应进程目录；公共类型、路由和配置表示只保留一份。

| 目录 | 内容 | 主要构建目标 |
|---|---|---|
| `src/fmaster` | FMaster 服务、FServer 探测、PG 修复调度、FMeta Shard 调度、FConfigSync 发送端 | `fmaster`、`fconfig_sync`、`shard_scheduler_policy` |
| `src/fmeta` | Blob/KV 业务 Shard、FConfigSync 接收端、FMeta 服务 | `fmeta`、`fmeta_runtime`、`fmeta_shard` |
| `src/fserver` | Chunk 文件、文件关闭属性、内存 PG 清单、复制、回收、限流及心跳 | `chunk_server`、`chunk_store`、`chunk_repair` |
| `src/common` | 不依赖进程实现的公共类型与组件 | `fstore_common`、`topology_configuration`、`fmaster_store`、`fconfig_delta` |
| `src/fha` | Paxos、Manifest、日志、FSM、租约、条件写存储和 RPC 适配 | `fha`、`fha_storage`、`fha_storage_rpc` |
| `src/kv` | RocksDB 风格复制 KV 与 WriteBatch | `replicated_kv` |
| `src/shard` | 共享的 Shard RPC、owner 工作线程及 FHA/KV/业务实例生命周期 | `shard_service` |
| `src/sdk` | Chunk、FMaster、FMeta、Space、分布式 KV 客户端和 [FHA 应用接口](fha-sdk.md) | `chunk_client`、`fmaster_client`、`fmeta_client`、`space_client`、`fstore_c` |
| `src/cli` | 各服务及 KV 的命令行程序 | `chunk_cli`、`fmaster_cli`、`fmeta_cli`、`fkv_cli`、`fha_cli` |
| `proto` | 共享 RPC 协议与生成规则 | `chunk_rpc`、`fmaster_rpc`、`fmeta_rpc`、`fha_storage_proto`、`fha_control_proto` |

FServer 的可执行文件沿用 `chunk_server` 名称。源文件保留原有前缀，便于搜索、追踪 Git 历史；C++ namespace 和协议 package 不变。

## Common 的边界

- `common/chunk_types.hpp`：`State`、状态判断、`AppendResult`。SDK 和服务端共用，不引入文件系统或存储引擎。
- `common/chunk_id.hpp`、`common/routing/space_shard.hpp`：Chunk ID 编解码、PG 和 Pool Shard 路由；`common/metaspace.hpp` 定义系统 Space/PG 的固定存储布局。
- `common/fpicker.hpp`：无堆内存的 PG 轮转选择器；普通 Pool 的首次分配和续分配由共享 Store 接入，见 [FPicker](fpicker.md)。
- `common/mpsc_inbox.hpp`：通用线程间队列。
- `common/rpc`：RPC 大小限制、Chunk 状态到协议字段的转换。
- `common/topology`：共享拓扑 Store/投影、Space/PG 放置规则、调度配置默认值及校验。保留 `fmaster_store` 构建目标与 `master::Store` 名称以兼容现有调用。
- `common/config`：配置快照、增量编码/合并和 ACK 校验；网络推送仍由 FMaster 实现，接收和配置有效期仍由 FMeta 管理。

文件 xattr 读写和 Chunk 本地修改留在 `fserver`。SDK 不包含 `fserver/chunk_store.hpp`，只依赖公共类型、协议和其他 SDK。Common 不包含任何进程实现头文件；Shard 调度决策和执行留在 FMaster，Common 只校验可被两个进程读取的调度配置。

`fha`、`kv` 是有明确职责的共享模块，不并入通用工具目录；FHA 核心不依赖 Blob 业务。`shard` 是更高层的应用组装，会调用 `fmeta_shard`，同时服务于 FMaster 的拓扑 FHA、FMeta 和 legacy 合并模式，所以不属于底层 Common。

```mermaid
flowchart TD
  Master[FMaster] --> Runtime[共享 Shard 运行时]
  Meta[FMeta] --> Runtime
  Runtime --> Business[FMeta 业务 Shard]
  Runtime --> KV[复制 KV]
  Business --> KV
  KV --> FHA[FHA / LOG / FSM]
  Master --> Common[Common 拓扑与配置]
  Business --> Common
  Meta --> Common
  Server[FServer] --> Storage[Chunk 本地存储]
  SDK[SDK / CLI] --> Types[Common 类型与路由 / Proto]
  GoFHA[Go FHA SDK] --> ABI[libfstore_c]
  ABI --> FHA
  Storage --> Types
  Common --> Types
```

## 构建与引用

顶层 CMake 只处理依赖发现、语言版本、输出位置及 `add_subdirectory`；每个模块维护自己的 sources 和链接依赖。生成的 protobuf 文件位于构建目录的 `proto/`，不写入源码目录。所有可执行文件仍位于构建根目录，CTest 名称、标签、超时和 CLI 参数保持不变。

项目头文件统一使用相对 `src/` 的模块路径，测试夹具相对 `tests/`：

```cpp
#include "sdk/chunk_client.hpp"
#include "sdk/fmeta_distributed_client.hpp"
#include "common/chunk_id.hpp"
#include "kv/replicated_kv.hpp"
```

链接对应 CMake target 会传递源码与生成头文件的 include 路径。不再使用根目录的 `#include "chunk_client.hpp"`，源码使用方需要更新 include 并重新编译。已有 `fha::Shard`、`master::BlobCatalog`、`fha::ControlService` 的兼容别名分别位于 `fha/fha_shard.hpp`、`fmeta/fmaster_blob.hpp`、`shard/fha_control.hpp`；历史 target 别名继续保留。

测试源文件按模块放在 `tests/common`、`fha`、`kv`、`shard`、`fmaster`、`fmeta`、`fserver`、`sdk`。共享夹具在 `tests/support`；Python 集成和 onebox 场景集中在 `tests/integration`，其相互导入仍在同一目录。`tools/run_tests.py` 和 `tools/onebox.py` 的入口不变。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build build -j
python3 tools/run_tests.py --build-dir build --skip-build
cmake --build build --target chunk_bench space_bench -j
python3 -B tests/integration/named_space_onebox.py build
```

这次整理不修改 RPC 定义、数据文件格式、持久化 key、线程调度和一致性语义。
