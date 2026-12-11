---
name: fstore-delivery
description: 用户要求提交、推送、创建交付或合并到 main 时使用；核对 FStore/vecdb 仓库与变更范围、验证记录、远端状态，并安全完成 commit/push/merge。
---

# 提交、推送与合并

## 范围与准备

用户已明确要求的 Git 动作直接完成，不重复询问。开发任务本身不等于要求推送或合入主分支；按当前授权范围交付。先确认实际 remote，避免把 vecdb 的适配提交到 FStore 或反过来。

```sh
git status --short
git branch -vv
git remote -v
git diff --stat
git diff --check
```

检查 untracked 文件；保留不属于本次任务的改动。日志、运行目录、私有环境配置、下载依赖和构建产物不进入代码提交。需要随代码保存的测试结论写成可复现文档，不依赖临时工作区链接。

确认已验证版本与待提交代码相符。正常测试、故障测试、性能验收分别记录；有未解释的失败就说明，不能拿独立复跑通过覆盖首次失败。没有代码变化时无需为了切分支重复耗时测试；出现新的代码、冲突解决或依赖变化时按影响重测。

## 提交与推送

1. 按文件或明确目录 stage 本次修改，检查 `git diff --cached --stat` 和 `git diff --cached --check`。
2. commit 标题概括具体问题与最终行为；复杂修改的说明包含必要的验证和限制，不堆积对话历史。
3. 将当前分支推到用户指定的 remote/分支；首次推送用 `git push --set-upstream origin BRANCH`。
4. 等待命令成功，再核对 HEAD、tracking 分支和工作树。命令已发起或本地已提交不等于远端成功。

## 合入 main

```sh
git fetch origin
git rev-list --left-right --count origin/main...BRANCH
git log --oneline origin/main..BRANCH
```

先检查 main 本地改动与远端变化。在工作树干净且 main 没有未处理的本地分歧时：

```sh
git switch main
git merge --ff-only origin/main
git merge --ff-only BRANCH
git push origin main
```

上述是可快进时的路径，不是无条件脚本。若发生分歧，先理解双方修改，做普通 merge 并解决冲突、验证后推送；不要 reset、丢弃别人提交或 force-push。受分支保护限制时保留已准备好的提交，按仓库要求走 PR；说明具体阻碍，而不是泛泛再要一次授权。

推送被并发更新拒绝时重新 fetch、合入新增改动并重新验证。成功后用 `git rev-list --left-right --count HEAD...origin/main` 确认同步；已有成功测试且 tree 完全一致的快进合并可以复用之前的验证证据。

## 最终回复

给出仓库、目标分支、真实提交链接、本地与远端是否一致、验证结果或尚未解决的限制。不要把“推了 feature branch”写成“已合入 main”，也不要自动删除 feature branch。
