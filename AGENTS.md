# FStore 协作入口

本仓库的可复用开发与运维流程放在 `.agents/skills/<name>/SKILL.md`。开始任务时，按下面的触发条件读取相关 Skill；已有的用户决定、任务授权和更高优先级指令优先。

| 当前任务 | 读取的 Skill |
|---|---|
| 修改功能、讨论设计、定位缺陷 | [fstore-development](.agents/skills/fstore-development/SKILL.md) |
| 本地拉起、查看、验证、重启或停止集群 | [fstore-onebox](.agents/skills/fstore-onebox/SKILL.md) |
| 增加 UT、回归、故障复现、恢复验证 | [fstore-testing](.agents/skills/fstore-testing/SKILL.md) |
| 异步接口、固定线程、内存归属、锁或队列改造 | [fstore-async-memory](.agents/skills/fstore-async-memory/SKILL.md) |
| 性能回退、RPC 超时、polling、批量与流水线优化 | [fstore-performance](.agents/skills/fstore-performance/SKILL.md) |
| vecdb、Go/CGO SDK、KV/Blob 存储适配和联调 | [fstore-vecdb](.agents/skills/fstore-vecdb/SKILL.md) |
| 提交、推送、合入 main | [fstore-delivery](.agents/skills/fstore-delivery/SKILL.md) |

只加载当前任务需要的 Skill 及其引用。首次使用时用一句话告知用户。实现与协议的详细说明仍以 `docs/`、源码和测试为依据；遇到相互矛盾时核对实际路径，记录差异，不把历史设想直接当成当前行为。

## 一贯约定

- 用中文沟通，先给结果或发现，再给依据；长任务持续给出简短进展。
- 改变 API、落盘格式、成功确认点、quorum、lease、恢复边界或路由语义前，先讲清方案。用户已经认可方案时直接推进，不重复索要确认。
- 保持 Linux C++20 + bRPC `baidu_std` 数据协议；业务主链路异步，同步接口为显式兼容封装。
- 明确同一 Chunk 的固定 OS owner，以及业务对象申请、析构、回收的线程。目标是降低争用，不能把局部无锁宣传为全链路无锁。
- 功能改动覆盖正常、边界和故障场景。真实集群结果、受控故障注入、Mock 的证据范围分别说明。
- 性能优化以测量为依据；不能通过降低持久化或一致性要求、修改验收门槛、隐藏失败轮次来宣布优化成功。
- 使用 `rg` 搜索；独立只读检查可批量执行。修改、构建、依赖步骤和推送按顺序完成；性能测试单独运行。
- 提交前确认仓库、分支、变更范围和验证结果。提交/推送/合并按用户授权执行，结果给出真实 commit 和目标分支。
- 环境相关的地址、构建目录、动态库路径、运行数据和测试日志属于现场信息；不要把个人环境路径当作所有人都可用的默认配置。

Skill 使用方式与维护原则见 [Skills 说明](docs/skills.md)。
