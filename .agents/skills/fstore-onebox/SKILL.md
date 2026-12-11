---
name: fstore-onebox
description: 在本地 Linux 拉起并保留运行 FStore onebox，执行状态检查、多副本读写修复、创建 Space/Pool，以及保留数据的停止和重启；用于本地集群、开发联调或 vecdb 接入准备。
---

# 本地持久 onebox

从 FStore 仓库根目录运行。复用 [tools/onebox.py](../../../tools/onebox.py)，默认是 **1 FMaster + 2 FMeta + 5 FServer**，每台 FServer 登记 2 个盘目录。系统 metaspace 自动建立，固定五副本；正常部署不能为了省进程改成少于五个 FServer。`--legacy` 只用于明确要求的历史存储测试。

## 1. 确认环境和目录

- Linux、Python 3、C++20、CMake、Protobuf/protoc、bRPC 共享库；需要允许本机 TCP socket。
- 优先复用匹配当前源码的 Release 构建。检查 `fmaster`、`fmeta`、`chunk_server`、`fmaster_cli`、`fha_cli`、`chunk_cli`；Pool 联调还需 `fkv_cli`。
- 检查动态库；自定义安装时设置 `PKG_CONFIG_PATH` 和 `LD_LIBRARY_PATH`，缺依赖时按 [编译说明](../../../README.md) 处理。
- 选择独立运行目录；已有 `manifest.json` 表示现有集群，先查看后复用。保留配置、日志和数据，不清空旧目录。目录已有其他文件时换一个新目录。

```sh
# 以下变量由现场选择；支持仓库外的绝对路径。
FSTORE_BUILD_DIR=build
FSTORE_ONEBOX_ROOT=/tmp/fstore-onebox
cmake -S . -B "$FSTORE_BUILD_DIR" -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=ON
cmake --build "$FSTORE_BUILD_DIR" --parallel 4
```

已有合适构建时跳过构建。长期保留的数据应选择持久目录，而非依赖 `/tmp`。

## 2. 启动并验证

```sh
python3 tools/onebox.py up --build-dir "$FSTORE_BUILD_DIR" --root "$FSTORE_ONEBOX_ROOT"
python3 tools/onebox.py status --root "$FSTORE_ONEBOX_ROOT"
python3 tools/onebox.py check --root "$FSTORE_ONEBOX_ROOT"
```

`up` 在后台保留进程，输出实际地址；端口自动分配。`status` 必须检查进程身份、FMaster 探测、FMeta 配置 ACK 和盘健康，不能只看端口可连接。`check` 会创建测试数据，执行 128 KiB 五副本追加、读取、Freeze、删除一个普通副本并修复后读回。

从 `status.master_endpoint` 或 manifest 的 `master` 记录读取入口，不假设固定的 8090 端口。manifest 保存启动命令、数据/日志路径及启动时的动态库搜索路径。

## 3. 按联调需要创建普通 Pool

用户需要业务访问、或正在做 vecdb 联调时执行；先查询已有 Space/Pool，匹配则复用，规格不匹配时报告，不重建旧资源。

```sh
FSTORE_MASTER='<上一步实际返回的 master_endpoint>'
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" spaces
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" pools
# 下两条仅在对应资源不存在时执行。
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" space-create data 3 67108864 --placement=single-dc --initial-pgs=200
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" pool-create vecdb data --shards=2
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" shards
"$FSTORE_BUILD_DIR/fmaster_cli" "$FSTORE_MASTER" metas
```

资源创建 ACK 不等于 Shard 就绪。等待 provisioning 结束、配置同步、对应 Shard 有可服务 Leader，再使用 `fkv_cli MASTER POOL put/get` 做同值读回。给测试写分配独立 key/request_id，避免覆盖现有业务数据。64 MiB 是示例用户 Chunk 容量，FHA 仍使用 metaspace；多个本地盘目录不代表独立物理盘或故障域。

## 4. 生命周期与排障

```sh
python3 tools/onebox.py down --root "$FSTORE_ONEBOX_ROOT"
python3 tools/onebox.py up --root "$FSTORE_ONEBOX_ROOT"
```

`down` 只停止清单所拥有的进程并保留数据；`up` 用同一清单恢复。使用工具内的 PID 身份校验，不用全局 `pkill`。初始化失败先读工具错误、manifest 和各进程日志；不要对已有 Paxos 历史重新 bootstrap，不用删目录掩盖恢复失败。修复环境后复用 root，或在需要隔离实验时选择新 root。

## 交付

报告实际运行环境、节点数量、FMaster 地址、Pool/Space、检查结果、数据/日志目录，以及同一个 root 的 up/status/check/down 命令。说明本机 onebox 的故障域边界。请求是保留运行的联调集群时，交付时保持运行；临时验证集群按约定清理。云工作区的 `127.0.0.1` 属于该工作区，不是用户电脑的回环地址。
