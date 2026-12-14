# Merge Policy（代理合并授权）

本文件是 OutpostNet 仓库（及 OUT-* 系列）的**代理合并授权政策**的唯一权威依据，取代并扩展了此前散落在 issue 评论中的决策。ON-Dev / ON-Review / CEO 在「是否可自行合入 `main`」问题上以本文件为准。

## 常设授权：可直接合入的 PR

dev（ON-Dev）在**同时满足以下全部条件**时，可直接 squash-merge 一个 PR 到 `main`，无需逐单挂 board `request_confirmation` 卡、无需升级 CEO 决策门：

1. **独立评审 PASS** — PASS 来自与合并者分离的独立 reviewer（ON-Review / OT-Review，非 PR 作者）；
2. **必需 CI 全绿** — `Build & Test` agent + 其它 required checks 全部通过；
3. **`MERGEABLE` / `CLEAN`** — 无冲突，合并前复核 head 未移动。

**范围**：单仓库内的常规 bug fix / 测试 / 文档 PR。

## 仍走现有审批路径的 PR（不可自行合并）

以下情形仍走 board 审批 / CEO 决策门：

- 跨仓库改动；
- API 破坏性变更；
- 架构级变更；
- reviewer 明确标记「需人工定夺」的 PR。

## 评审 / 批准分离（不可动摇）

PASS 必须来自独立 reviewer，合并者本人不得既是 PR 作者又是唯一 reviewer。这一分离在扩展政策中完整保留。

## 决策沿革

| 决策 | 内容 | 依据 |
|---|---|---|
| OUT-117 | docs-only、CI-green、已评审 PASS 的 PR 可直接合入 `main` | 首立 docs-only 直合先例（PR #21/#22） |
| OUT-186 | 扩展至代码 fix PR（独立评审 + CI 全绿 + clean-merge） | 第 4 次复发（OUT-140 / OUT-159 / OUT-184） |

## 复发记录（为何需要本文件）

同门曾在 OUT-140（六 PR）、OUT-159（PR #120）、OUT-184（#138/#139/#140）四次复发：dev 的「独立评审 PASS + CI 全绿 + clean-merge」代码 fix PR 反复卡在 board 合并卡，每次升级 CEO 决策门占用一个完整 CEO 心跳。根因是政策只散落在单条 issue 评论里，未落成本仓库权威文档。本文件即治本。
