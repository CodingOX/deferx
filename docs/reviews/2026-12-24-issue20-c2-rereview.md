# #20 · C2 六项修复独立复评

**结论：六项原发现均通过本次复评，无新增 P0/P1。一个归档差异和一处历史证据归属限制见下。** 这不是 #9 全量放行或关票。原 [#20 首评](https://github.com/CodingOX/deferx/issues/20#issuecomment-8029084274) 仍对应旧版，不改写当时结论。

- 冻结范围：本地 `2b43078..c56541bc81c191c0b42047c1c0a9b31b06f31263`；#12 夹具参数适配 6b5fa4d、生产 79cc13f、测试 9776cf4、#21 记录 d265d9a、#22 记录 c56541b。#21/#22 改动共享文件，按层分组；不能将 79cc13f 单独视为完整验收点。
- 方法：三路 Reviewer 分别复核 01/06、02/03、04/05；主代理另读冻结源码、原始 Surefire XML、退出码、散列与差异，复核分歧。未重跑 Maven、未连库、未访问生产服务。下文“已核实”指代码和既有原件，不是新运行。源码坐标均指冻结点；测试路径省略 scheduler 包，Harness 指 support/C2RetryContainerHarness.java。
- [#21 分轮记录](2026-12-24-issue21-c2-verification.md) 和 [#22 分轮记录](2026-12-24-issue22-c2-verification.md) 中“未提交”均是当时状态。以本报告为后续冻结与证据范围说明。

## 逐项裁决

| ID / 首评级别 | 冻结坐标 | 核实范围、触发链与结论 |
| --- | --- | --- |
| C2-01 / P1 | DeferXWorker.java:437,576,782,885–896；DeferXWorkerUnitTest.java:638–695 | 已核实：双向 cause 按对象身份判重，显式不可重试标记优先，否则按行额度裁决。单槽测试捕获 PENDING 更新并执行下一条。JDBC 桩不证明事务提交；环内同时带显式标记只核对代码。通过，旧版重放归属另见下。 |
| C2-02 / P1 | C2ReplicaSwitchContainerTest.java:51–97,118–141；Worker:699,782,838 | 已核实：创建 5/60s → 当前 1/20s，普通失败和过期恢复仍保留行上限 5、重试 20s；反向创建 1 → 当前 5 首次失败即 FAILED，活跃键释放。下一副本按 ID 查询已落库的两个时间不变。双库通过；不外推到反向过期或运行时热改。 |
| C2-03 / P2 | AbstractC2OrdinaryFailureRetryContainerTest.java:66–76,96–97；AbstractC2RoutedExpiredRecoveryContainerTest.java:44,53–54；Harness:489–536 | 已核实：同一行 execute_at − updated_at 精确 20s，15s 误写不再通过。普通失败持锁时双库原始 beforeUnlock → updatedAt 分别为 49.660→49.664、19.462→19.465（秒及毫秒），见最终 XML。恢复路径证明差值，未另加恢复持锁实验。通过。 |
| C2-04 / P2 | Harness:749–751,787–791；AbstractC2OrdinaryFailureThenSuccessContainerTest.java:57–100 | 已核实：切片 1/2/3/9 在读取领取行后放行，异常时兜底；9 两轮分别读令牌并比较，最终另查已提交状态，不能把监听返回当提交。通过；不承诺多测试类并行使用静态闩。 |
| C2-05 / P2 | 2026-12-24-c2-verification.md:7–10；AbstractC2OrdinaryFailureThenSuccessContainerTest.java:121 | 已核实：原报告缩至同配置；2/3 租约内，8 预置过期才恢复；9 是 find(taskId)，未冒称业务键查询。通过。 |
| C2-06 / P2 | Worker:699,720–750,838；单测:62–76；C2SubmillisecondBackoffContainerTest.java:45–65 | 已核实：保留 Duration 倍增、封顶后向上对齐毫秒。0.5ms × 2 红例 0S，修复后 1ms；两库预置领取 14 次，真实 Worker 第 15 次无路由失败写回 8192ms，不是实跑前 14 次。通过；超出 DB 日期范围不在结论内。 |

## 原件复核与裁决差异

- **#21 历史归属限制**：保留 [red2 原件](artifacts/2026-12-24-issue21-c2-01-red2/)。run.txt 声明 git archive 2b43078；直接从该提交读取 Worker 内容计算 SHA-256 为 `c1f24ef7…`，而 source.sha256 写的是 `870864a3…`，与 #21 修复后 files.sha256 一致。主代理在内存中把 frozen.patch 前两段逐行应用到 2b43078，Worker 和单测 SHA-256 分别为 `870864a3…`、`cf86ca0a…`，再次证实该散列不能识别未修复 Worker。两者均按文件字节计算，并非拿 Git 对象 ID 作比较。red2 的失败断言、green2 通过、测试散列一致可以核对；**不能证明 red2 编译的生产源码就是干净基线**。首轮 red/green 均失败，不把 green 当通过，也不把 red2 回填到修复前。旧版循环缺少判重可由源码确认。若验收要求严格绑定，需另行授权隔离重放；不得修改旧证据。
- **#22 对照成立**：[red](artifacts/2026-12-24-issue22-c2-06-red/) 与 [green](artifacts/2026-12-24-issue22-c2-06-green/) 的单测 SHA-256 相同，1 failure → 1 pass；其生产文件分别对应 #21 冻结差异与本次冻结 Worker。另查 [worker](artifacts/2026-12-24-issue22-c2-06-worker/) 10/10，含异常环；[final](artifacts/2026-12-24-issue22-c2-06-final/) 20 XML、22 tests、0 failures/errors/skips，run.txt exit=0，14/14 源码散列匹配。Worker 全类与容器不是同一轮，#21 的 9/9 和 16/16 也非最终版结果。
- **归档范围**：本机 #22 原清单 175/175；其中 9 份 Maven 日志受 .gitignore 的 *.log 规则排除，不在冻结提交，不能把本地日志当作 Git 内原件。#21 同理。Git 内 #21/#22 各有 15/73 份 XML，含历史失败轮次。原清单不改；仅查 Git 可移交的 #22 子集时，在仓库根目录执行下列命令，应为 166 个 OK（非 175）。#21 的 files.sha256 面向其历史冻结树，不应拿当前源码直接检查。

```bash
a=docs/reviews/artifacts/2026-12-24-issue22-c2-06-final
awk '$2 !~ /\.log$/' "$a/files.sha256" | shasum -a 256 -c
shasum -a 256 -c "$a/source.sha256"
```

## 结论边界

未认定原票已关闭、远端已交付、重新运行通过或 #9 全部验收通过。建议保留 #9 开放，先处置 red2 的来源缺口，再按父票清单判断。未要求为本次复评新增环内不可重试、极限 Duration 或恢复行锁探针。

> **复评后补证**：[C2-01 独立隔离重放](2026-12-24-issue21-c2-01-replay.md) 已完成。旧版 `2b43078` 命中第 670 行回写断言，修复版 `c56541b` 同测试通过；历史 red2 的版本归属仍未证实。下文结论保留原轮次口径。
