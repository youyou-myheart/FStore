---
name: fstore-testing
description: 为 FStore 新逻辑补 UT、执行回归、定位偶发失败并验证崩溃恢复；用于测试体系、onebox 故障演练、quorum/lease/GC/乱序和超时问题的真实证据收集。
---

# 测试与故障验证

入口是 [测试文档](../../../docs/testing.md)、[FHA 测试](../../../docs/fha_tests.md) 和 [tools/run_tests.py](../../../tools/run_tests.py)。先查看源码中的 CTest 注册；测试名称、数量和可选依赖会随版本变化。

## 分层选择

1. UT 验证新增判断、边界、状态转换及不变量；依赖注入用于稳定重现具体条件。
2. 真实 bRPC/文件系统集成验证接口、调度和落盘行为。
3. 独立 onebox 验证配置、选主、SDK、数据恢复和重新服务；不要在用户正在使用的保留集群上执行破坏性故障实验。
4. 检查性能相关路径时另行使用 [性能 Skill](../fstore-performance/SKILL.md)，不与构建或其他测试同时压测。

```sh
FSTORE_BUILD_DIR=build
python3 tools/run_tests.py --build-dir "$FSTORE_BUILD_DIR" --suite unit
ctest --test-dir "$FSTORE_BUILD_DIR" -N
# 选择与改动对应的真实测试名；--no-tests=error 防止空匹配误报通过。
ctest --test-dir "$FSTORE_BUILD_DIR" -R '<已核对的测试正则>' --no-tests=error --output-on-failure
python3 tools/run_tests.py --build-dir "$FSTORE_BUILD_DIR" --skip-build --suite all
```

新增或改变业务逻辑应补测试，尽量断言行为与不变量，而不是复制实现。纯文档修改验证链接、命令和格式即可。先跑相关测试，再按影响扩大；没有新的失败、修改或疑点时不重复同一套已通过的验证。

## 场景检查

- 正常创建/追加/读/定长/删除；空值、容量上限、重复请求、相反顺序多行锁。
- 请求乱序、缺口超时、重复/迟到回调、取消之后仍可能持久化；只有返回值校验不够。
- quorum 足够/不足、单副本缺失、长度/内容分歧；错误 ACK、旧 epoch、失效 lease 应拒绝。
- Prepare/Accept/manifest/log/commit_lsn 边界；切 LogChunk 重放、不重复 apply、Checkpoint 和日志 GC。
- 前台写、修复安装、回收站/永久删除、配置变更期间的进程终止；重启后验证准确数据、元数据、路由、墓碑和可继续服务。
- 同一 Chunk 的 OS owner、内存回收归属、关闭排空；必要时检查 outstanding、迟到回调及资源泄漏。

按本次变更选择相关项，不要求每次改动重跑所有故障组合。缩短测试宽限期时，默认的生产时间边界由 UT 覆盖并在结果中注明。

## 真实场景与证据边界

- SIGKILL 是进程故障，不能证明断电持久性；`append-sync=none` 的页缓存确认不能当成 fsync。
- 模拟短写、硬造部分文件、Mock 返回、暂停某条 syscall 都标明为受控注入；用它们证明恢复分支，不能称为现实故障频率或操作系统必然行为。
- 例如“128 KiB 请求剩下 4 KiB”必须说明来自真实 syscall 证据还是注入；不能从构造文件反推真实请求一定拆成 4 KiB。
- 用完整读回、长度/校验和、逐副本清单、FSM/目录恢复和后续操作验证结果，而不是只看进程重新在线。

## 偶发失败

保存首次失败的命令、版本、返回码、请求/节点日志和时序；独立复跑用于缩小范围，不抹去原失败。未找到原因时明确“原失败尚未解释”。RPC 超时使用 [诊断流程](../../../docs/rpc-timeout-diagnostics.md)；提高超时或增加重试不能单独作为修复证据。

产出报告至少包含运行/跳过的测试、真实集群配置、注入点、预期与实际结果、失败复现方法、剩余限制及原始日志位置。缺 Go 编译器而未注册的测试、环境变量未配置而 skip 的测试不能算集群验收通过。
