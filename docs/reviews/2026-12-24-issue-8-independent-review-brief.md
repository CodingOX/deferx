> **目标仓库**：deferx 隔离 worktree（预期路径：`/Users/alistar/code-all/java/worktree/deferx-issue-8`）。接收方首步必须执行 `git rev-parse --show-toplevel` 与 `git branch --show-current`；路径不是上述目录、或分支不是 `feat/issue-8-snapshot-reschedule-cancel` 时立即停止，不要改去主仓。

# Issue #8 独立评审委托（只读 · WIP）

日期：2026-12-24  
工单：[CodingOX/deferx#8](https://github.com/CodingOX/deferx/issues/8) — `[V1 07] 活跃快照、改期与支付后取消`  
本文件是给**另一名独立评审**的委托书，不是实现说明，也不是合入授权。

## 1. 目的

判定隔离树里的 #8 实现是否满足已批准公开契约，以及是否存在 **P0/P1 正确性缺陷**（裁决结果、事务边界、活跃快照语义、改期/取消后 Redis 正常路径索引）。

交付的是**裁决**，不是修复。本轮**不授权**改代码、跑测试、commit、push、合分支、关工单。

## 2. 钉死的评审对象（不可变钉）

实现**尚未提交**。`HEAD` 与 `main` / `origin/main` 同为：

`b1335d626127856a4a7fdcbafa3982babd6927af`

审查对象 = 该 SHA 工作区相对 `HEAD` 的未提交净变更（已跟踪 diff + 未跟踪新文件）。

开工前必须原样记录：

```bash
cd /Users/alistar/code-all/java/worktree/deferx-issue-8
git rev-parse --show-toplevel
git branch --show-current
git rev-parse HEAD
git status --short
git diff --stat HEAD
git ls-files --others --exclude-standard
```

若 `HEAD` 不是上述 SHA，或 `git status --short` 与下文白名单不一致，**停止**并只报告钉失效，不要自行补范围。

> 禁止审主仓 `/Users/alistar/code-all/java/deferx`。主仓正在做 #6，工作区不干净，与本委托无关。

## 3. 唯一审查维度

**Spec 契合 + 行为正确性**（公开 API 裁决、事务、快照语义、成功路径 Redis 索引）。

不要扩成全仓质量审计。下列类别**即使看到也不作为本轮发现**（最多文末一行备注）：

- 风格、命名抛光、注释文案、Fowler 坏味道
- 性能、容量、连接池
- W-02 / W-03 / 领取 / 续租 / 执行
- R-01～R-04 清理
- Redis 断连 / `SUBSCRIBE` / 自动前缀 / 故障矩阵（工单 #10，未实现）
- 主仓 #6 改动
- Java 21 / 虚拟线程 / Spring Boot 4

## 4. 文件白名单（只读这些）

生产代码：

- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/scheduler/JdbcDeferXScheduler.java`
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/jdbc/DeferXTaskRepository.java`
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/DeferXRedisIndex.java`
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/redis/LuaDeferXRedisIndex.java`
- `deferx-spring-boot-autoconfigure/src/main/java/io/github/codingox/deferx/internal/event/DeferXKeyType.java`

测试（用于对照断言是否覆盖契约，不是让你跑）：

- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/AbstractIssue8SnapshotRescheduleCancelContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/MySqlIssue8SnapshotRescheduleCancelContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/PostgresIssue8SnapshotRescheduleCancelContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/AbstractIssue8RedisIndexContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/MySqlIssue8RedisIndexContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/PostgresIssue8RedisIndexContainerTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/scheduler/support/Issue8ContainerHarness.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/internal/scheduler/DeferXScheduleValidationTest.java`
- `deferx-spring-boot-autoconfigure/src/test/java/io/github/codingox/deferx/internal/worker/DeferXWorkerUnitTest.java`（仅 4 行；判定是否 #8 必要改动，无关则备注，不升 P0）

文档状态（只核对有没有把未验证矩阵写成已验证）：

- `AGENTS.md`
- `README.md`

TDD 证据（只读 XML/TXT，禁止重跑）：

- `docs/reviews/evidence/issue-8/slice-*-{red,green}/`

白名单以外的文件：不读、不报、不顺手下探。需要调用链时，只沿白名单生产代码追一层直接被调方法；追出白名单后停，标 `未验证`。

公开接口 `DeferXScheduler` 不在本次 diff 中（骨架已有方法签名）。不要把「接口文件没改」当成漏实现。

## 5. 真相源（冲突时以这些为准）

按此顺序，后者不能覆盖前者的已确认契约：

1. `docs/reviews/2026-12-23-java-api.md`（调度入口、四态裁决表、快照字段、时间对齐、禁用入口）
2. `docs/specs/2026-12-23-deferx-v1.md` 用户故事 11 及持久化/事务段落
3. `docs/adr/` 已确认条目（尤其 ADR-0002/0004/0007/0009/0012：DB 真相源、无 Leader、无 SKIP LOCKED、Redis 可选）
4. `GLOSSARY.md` 用词（不要把业务标识叫成任务 ID）
5. GitHub Issue #8 正文（工单范围）；与规格冲突时报冲突并停止该项，**不要即兴裁决**

实现者自述、测试名字、`AGENTS.md` 进度句、GREEN XML **都不是**契约。

## 6. 必查行为（逐条给 VERIFIED / 未验证）

对照 `2026-12-23-java-api.md` 裁决表与时间规则，每条必须读到源码调用链（调度器 → 仓储 SQL 条件 → 返回枚举），不要从测试名推断。

1. `find(UUID)` / `find(Class, key)` 只返回活跃快照（`PENDING` / `PROCESSING`）；终态与未知返回 empty。
2. 快照含 `taskId, status, scheduledAt, executeAt, attempts, maxAttempts, remark`；**不**暴露 payload、租约、领取令牌。
3. 重试等待仍为 `PENDING`；`scheduledAt` = 业务计划时间，`executeAt` = 下次可领取时间。
4. 首次等待改期：同时更新 `scheduledAt` 与 `executeAt`。
5. 退避等待改期：只改 `executeAt`，不重置 `attempts`，不改 `scheduledAt`。
6. 目标向上对齐到毫秒后与当前 `executeAt` 相同 → `RESCHEDULED`，不是 `NOT_FOUND`。
7. 取消首次/退避等待 → `CANCELLED`；按 ID 与按键对**当前活跃任务**同结果。
8. 正在处理：改期/取消 → `ALREADY_CLAIMED`；`find` 仍为 `PROCESSING`。
9. 终态仍保留且无新活跃任务：按 ID → `ALREADY_FINISHED`，按键 → `NOT_FOUND`。
10. 旧任务已结束、同键已创建 B：旧 ID 的改期/取消**不得作用到 B**；按键只按 B 当前状态裁决。
11. 按键一旦定位到具体 ID，后续条件更新只针对该 ID；竞争失败后不得改追同键新任务。
12. 不能把更新零行直接当成 `NOT_FOUND`；已定位任务并发终结且仍能确认终态时允许 `ALREADY_FINISHED`。
13. 创建/改期/取消加入同数据源本地事务；无外层事务时自开短事务。
14. 改期非法时间（空值/越界/溢出）抛 `IllegalArgumentException`，不写表、不碰 Redis。
15. 按键类型不匹配：报错须含 expected 类型、actual 类型、eventType。
16. Redis 启用且操作成功：改期 `ZADD` 更新分值，使旧 cutoff 弹不出；取消 `ZREM` 移除成员。Redis 故障不得阻断 DB 正确性（本轮只读成功路径代码；**不要**把未实现的 #10 矩阵报成缺陷）。
17. 全局禁用 Bean 的 `find`/`reschedule`/`cancel` 仍须抛明确 `deferx.enabled=false`。若禁用实现不在白名单 diff 中：只确认本次未削弱该契约；未打开禁用类则标 `未验证`，不编造。

## 7. 证据规则

- **禁止** `mvn`、编译、跑测试、起 Docker、连 DB/Redis、改文件、stash/commit。
- TDD 原始 Surefire 已落在 `docs/reviews/evidence/issue-8/`。需要核对某片是否绿过时，**亲自读 XML**（`tests` / `failures` / `errors` / `testcase name`），不要信实现者口头计数。
- 已绿 XML ≠ Spec 已满足。XML 只证明那条测试当时跑过；行为对错仍以源码调用链为准。
- 下列是**证据完整性质疑**，默认记「未验证边界」，**不要**写成产品 P0/P1，除非你从源码证明行为错误：
  - `slice-2-red/` 只有 README，无 Surefire XML
  - `slice-5/6/8/9/10` 无 red 目录
  - `slice-2`、`slice-3` GREEN 仅 MySQL
  - `slice-11-green` 仅 MySQL，无 PostgreSQL 归档
- 不得把「测试没覆盖」升级成「实现缺失」，除非白名单源码里确实没有对应分支。
- 缺锚点时用 `git status` / `git diff HEAD -- <file>` 定位，禁止虚构 commit SHA 或行号。

## 8. 禁止事项

- 修改任何文件（含本委托、证据、测试、空格）
- 派子代理
- 为了「更全面」扩大白名单或审查主仓
- 把禁用 Redis 故障、清理、Worker 续租报进本轮
- 把风格问题写成 P0/P1
- 无调用链的「看起来」「应该会」
- 合入建议当成授权（本轮不问能不能 merge）

## 9. 发现格式（固定字段序）

每条发现按此顺序，缺一项即无效：

1. **ID**（`I8-R-01` 起）
2. **严重度**（P0 阻断正确性/数据/契约；P1 明显错误或重要偏离；P2 不得作为本轮阻断，能不报就不报）
3. **file:line**
4. **证据状态**：`VERIFIED` / `未验证`
5. **触发条件**
6. **调用链**（源码，不是搜索命中）
7. **影响**
8. **最小修复建议**（只建议，不改）

无阻断时必须显式写：**无 P0/P1 阻断项**。不要凑条数。

汇总须分开计数：已证实 P0/P1 vs 未验证疑点。未验证不得算作已证实缺陷，也不得降级后改口成「没问题」。

## 10. 交付物

对话内一份即可，结构：

1. 钉核验（toplevel / branch / HEAD / status 是否匹配）
2. 覆盖边界：审了什么、明确没审什么
3. 必查 17 条逐条结论（通过 / 偏离 / 未验证）
4. 发现列表（可空）
5. 最终裁决一句：`无 P0/P1` 或 `有 P0/P1，不可合入，直到…`

不要落盘新报告，除非委托方另给路径。

## 11. 建议加载的 Skills

- `code-review`（变更/WIP 模式；本委托已把维度收窄到 Spec+正确性，不要再跑 8 维审计）
- `human-chat-protocol`（面向人类回复）

不要加载 tdd / unit-testing 去重跑容器。不要加载 grouped-commit。
