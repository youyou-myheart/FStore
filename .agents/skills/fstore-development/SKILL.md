---
name: fstore-development
description: FStore 功能开发、设计讨论和缺陷定位流程；用于梳理协议、分层、变更范围、实现和验收，尤其适用于 FHA/FMaster/FMeta/FServer/SDK 的跨层修改。
---

# 开发与设计流程

## 开始前

1. 查看 `git status --short`、当前分支和 remote，保留已有改动；明确本次是 FStore 还是 vecdb 仓库。
2. 阅读 [代码结构](../../../docs/code_structure.md)，用 `rg` 找到实际调用链、对应协议和测试。
3. 用具体场景描述问题：谁发请求、何时确认、何时持久化、谁更新状态、失败后谁重试。
4. 区分已复现的事实、待验证假设和历史设计。用户对正在进行的任务补充要求时，把它合入当前目标。

## 先讲清楚，再改变语义

对于新的协议/恢复/兼容性选择，先给出以下内容；已有明确决定的部分直接执行：

- 具体问题和修改后的用户可见行为。
- 请求、元数据、磁盘格式与状态机的变化，以及成功确认点。
- 并发、重试、超时、进程崩溃、节点永久丢失时的行为。
- 第一版的取舍、兼容/迁移方式、性能成本与不覆盖的范围。
- 可以证明方案的 UT、真实 RPC/onebox 场景与验收口径。

必要的产品/协议决定才向用户提问；常规实现选择不需要增加审批步骤。变更计划可以写在任务说明中，复杂修改保存到相关 `docs/`。

## 实现时的检查点

- FMaster 管理 topo/资源，FMeta 管理 Blob/Chunk 目录及业务 Shard，Shard 下层为 KV → FHA → Log/FSM。职责边界以实际接口为准。
- Space 绑定 PG，Pool 绑定指定 Space 和 Shard；用户 Chunk 与 FHA 的 metaspace 分开。按 [Space](../../../docs/spaces.md)、[Pool/KV](../../../docs/distributed_kv.md)、[metaspace](../../../docs/metaspace.md) 核对 ID 和路由。
- 创建时的 Chunk 容量、无洞追加、用户 Freeze/后台 Seal、Sync、回收站与永久删除各有独立语义；不能互相代替。
- FHA 变更逐项核对 Prepare/Accept、成员集合、manifest 控制顺序、LSN/commit_lsn、lease、日志切换和 Checkpoint。参见 [FHA](../../../docs/fha.md)、[成员变更](../../../docs/fha-membership.md)、[Manifest 控制](../../../docs/fha-manifest-controls.md)、[流水线](../../../docs/fha-pipeline.md)。
- 超时可能是未知结果；幂等回执、epoch/fencing、迟到回调、关闭排空必须一起考虑。默认 24 小时的 request_id 保留期不是永久幂等保证。
- 全局 map/锁、跨线程交接、全量扫描和后台维护进入热路径时，说明影响，按相关 Skill 验证。

## 完成标准

功能与文档一致；新增逻辑有相应的有效测试；保留需要的故障证据；对未解决的问题明确说明。按 [测试](../fstore-testing/SKILL.md) 与适用的 [性能](../fstore-performance/SKILL.md) 流程验收。用户要求交付 Git 变更时再使用 [提交合并](../fstore-delivery/SKILL.md)。
