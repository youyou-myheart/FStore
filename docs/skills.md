# 仓库内 Skills

可复用的开发和本地运维流程位于 `.agents/skills/`，根目录 [AGENTS.md](../AGENTS.md) 提供任务入口。每份 `SKILL.md` 都有 `name` 和 `description` frontmatter；支持仓库 Skills 的工具可按名称/描述发现，其他助手或开发者可从 AGENTS 直接打开。

| Skill | 使用场景 |
|---|---|
| [fstore-development](../.agents/skills/fstore-development/SKILL.md) | 先明确设计与故障边界，再实现功能或修复 |
| [fstore-onebox](../.agents/skills/fstore-onebox/SKILL.md) | 本地集群启动、保留运行、健康检查、Pool、停止及恢复 |
| [fstore-testing](../.agents/skills/fstore-testing/SKILL.md) | 新逻辑 UT、真实 RPC/onebox、故障证据和偶发失败 |
| [fstore-async-memory](../.agents/skills/fstore-async-memory/SKILL.md) | 异步主链路、固定 OS owner、同线程回收、行锁和背压 |
| [fstore-performance](../.agents/skills/fstore-performance/SKILL.md) | 同机基线、固定性能门槛、RPC 超时与全链路成本定位 |
| [fstore-vecdb](../.agents/skills/fstore-vecdb/SKILL.md) | Go/C ABI、单组事务、Blob、两仓库联调和故障恢复 |
| [fstore-delivery](../.agents/skills/fstore-delivery/SKILL.md) | 用户授权后的提交、推送和 main 合并 |

例如：“按 fstore-onebox 拉起一个可保留运行的集群”“按 fstore-performance 定位这次 Stat 回退”“按 fstore-delivery 合入 main”。同一次任务可以组合相关 Skills。

## 如何维护

- Skill 写适用场景、输入、步骤、失败处理与验收标准；协议细节引用源码和 `docs/`，避免维护多份互相漂移的设计说明。
- 将已经反复使用且有证据支持的方法沉淀为流程。一次现场地址、随机端口、机器路径、某轮测试通过数不属于长期默认值。
- 用户已有的选择与授权优先；不通过 Skill 增加重复确认或无关审批。新产品/一致性语义需要讨论，已讨论清楚的实现继续完成。
- 环境路径参数化；真实命令使用当前脚本支持的选项。工具命令或模块职责变更时，同时更新相关 Skill。
- 验证 frontmatter、名称、相对链接、命令入口和适用边界。文档调整不需要新增镜像实现的 UT；涉及脚本或行为修改时补对应测试。
- 测试报告、日志与 benchmark 数据另存；不能把历史结果作为所有机器、所有版本的保证。

Skills 的目录内容可随仓库 clone 使用，不依赖某台工作区的全局配置。本机 onebox 仍是同机测试部署，数据目录中的多个“盘”不能代表多台机器或独立物理盘。
