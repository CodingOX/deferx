# Issue tracker: GitHub

本仓库的规格（Spec）与工单（Ticket）统一发布到 GitHub Issues：[`CodingOX/deferx`](https://github.com/CodingOX/deferx/issues)。使用 `gh` CLI 执行所有工单操作；仓库内的规格文档仍是实现与验收契约。

## 操作约定

- **创建工单**：`gh issue create --title "..." --body "..."`。多行正文优先使用 `--body-file <file>` 或通过标准输入传给 `--body-file -`（POSIX shell 可用 heredoc；PowerShell 可用 here-string）。
- **读取工单**：`gh issue view <number> --json number,title,body,labels,comments`。
- **列出工单**：`gh issue list --state open --json number,title,body,labels,comments --jq '[.[] | {number, title, body, labels: [.labels[].name], comments: [.comments[].body]}]'`，按需使用 `--label`、`--state` 筛选及 `--limit` 扩大查询范围。Windows CMD / PowerShell 5.1 如遇引号转义问题，直接输出 JSON 后用 `ConvertFrom-Json` 或 Python 解析。
- **添加评论**：`gh issue comment <number> --body-file - <<'EOF'`。正文含反引号、代码块或多行内容时**一律**使用单引号 heredoc（`<<'EOF'`），禁止在双引号 `--body "..."` 内直接嵌入反引号，避免 zsh 命令替换导致评论为空或报错。
- **添加/移除标签**：`gh issue edit <number> --add-label "..."` / `--remove-label "..."`。
- **关闭工单**：先通过 `gh issue comment <number> --body-file - <<'EOF'` 说明原因，再执行 `gh issue close <number>`。已关闭的工单使用 `gh issue close --comment` 可能返回成功但不添加评论。
- **关票收尾核验**：关闭工单时同步 `--remove-label` 清理 `ready-for-agent` 及进行中过程标签，并回读确认所属父 Issue 的进度/勾选状态已同步；最终汇报固定附一行实时状态（当前分支 / `HEAD` / push 状态 / Issue 状态与标签 / 临时 worktree 清理结果）。

## 仓库与权限

- 从 `git remote -v` 识别仓库；本仓库的唯一工单目标为 `CodingOX/deferx`。
- 每次会话首次创建 GitHub Issue 前，使用 `gh repo view --json nameWithOwner` 核验目标；如不匹配，停止并确认，不向上游、Fork 的父仓库或 Skill 来源仓库发布工单。
- 必要时用 `--repo CodingOX/deferx`（或 `-R CodingOX/deferx`）显式指定目标。
- 只有获得对应写入授权后，才能创建工单、修改标签、关闭工单或调整依赖关系。公开 Issue 不得包含凭据、敏感数据或内网资产。

## 父子关系与阻塞关系

父子关系（Sub-issue）表达**归属**，不是开工门禁；阻塞关系（Blocked-by）是独立的原生依赖边。

### 写入（须具备工单写入授权）

通过 `gh issue create --help` / `gh issue edit --help` 确认命令支持的参数：

- 创建子工单：`gh issue create --parent <parent-number> --title "..." --body "..."`。
- 追加子工单：`gh issue edit <parent-number> --add-sub-issue <child-number>`。
- 设置原生阻塞：`gh issue create --blocked-by <n>`（同时提供标题、正文）或 `gh issue edit <child> --add-blocked-by <blocker-number>`。

`--parent` / `--add-sub-issue` 接收 Issue 编号或 URL，不是 GraphQL node ID。

如果旧版 `gh` 缺少这些参数，可使用 REST API：

- 获取 REST 数字 ID：`gh api repos/CodingOX/deferx/issues/<n> --jq .id`。
- 关联子工单：`gh api --method POST repos/CodingOX/deferx/issues/<parent>/sub_issues -F sub_issue_id=<child-db-id>`。
- 关联阻塞工单：`gh api --method POST repos/CodingOX/deferx/issues/<child>/dependencies/blocked_by -F issue_id=<blocker-db-id>`。

REST 的 `sub_issue_id` / `issue_id` 必须为数字数据库 ID，不能使用工单编号或 GraphQL node ID。禁止臆造其他 `gh issue` 子命令。

### 写入后回读（必须）

```bash
gh issue view <n> --json number,id,parent,subIssues,blockedBy
```

核验 `parent`、`subIssues` 与 `blockedBy` 是否符合预期。`gh issue view --json id` 返回 GraphQL node ID，不是 REST 数字数据库 ID。

当原生关系不可用（404 / 403 / 不支持）或当前 CLI 无法查询关系时，保留正文中的对应关系声明作为唯一真相源，不得声称原生依赖边已验证：

- 父子关系：正文顶部写 `Part of #<parent>`。
- 阻塞关系：正文顶部写 `Blocked by: #<n>`。

正文与原生关系冲突时，停止并向用户核实，不擅自根据正文覆盖原生关系。权限错误不得通过降级规避写入授权。

## Skill 消费约定

- 当 Skill 要求「publish to the issue tracker」时，在上述 GitHub 仓库创建 Issue。
- 当 Skill 要求「fetch the relevant ticket」时，按「读取工单」约定获取工单及其评论与标签。
- 实施规格与验收依据仍以仓库内已确认的 Spec 和 ADR 为准；Issue 与权威文档冲突时，先报告冲突。
