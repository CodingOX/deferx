# #22 · #20 C2-03～06 核验记录

本地 main `2b43078` + #21 未提交差异；JDK 17，Maven，仅定向测试。证据目录按轮次独立保存，原始日志不跨轮替换。C2-03/04 的历史轮次使用原退避实现，C2-06 获准修改后的结果单列，未据此追认早期版本。

## C2-03 · 数据库裁决时间

用独立观察连接从同一行读出 `updated_at` 和 `execute_at`。断言两者之差精确等于监听的 20 秒（切片 1、5、7、9）或全局的 10 秒（4、6），不把观察耗时算入退避。这些值均来自真实任务行，不代表亚毫秒路径。

切片 1 用独立事务锁住已领取的唯一任务，放行失败监听。MySQL 5.7 在 processlist 观察到 Worker 特有投影的 FOR UPDATE 正在执行；PostgreSQL 用 pg_blocking_pids 核对阻塞者为持锁连接。命中后跨过毫秒刻度，在放锁前取 DB 下界；回写基准不得更早。MySQL 没有借此断言通用锁等待拓扑，也没有人为让原租约过期。

- [探针首轮](artifacts/2026-12-24-issue22-c2-03-lock/)：MySQL 通过，PostgreSQL 未命中。误用观察连接自身 PID，不能作为 Worker 行为 RED。后改为在持锁连接上查询 PID。
- [修正后双库定向回归](artifacts/2026-12-24-issue22-c2-03-04-suite/)：19 份 XML，9 切片 × 2 库 + 2 跨副本用例。20 通过，失败、错误和跳过均为 0。run.txt 留命令和退出码，锁等待证据见两份 OrdinaryFailureRetryContainerTest XML 的 system-out。

| 数据库 | 放锁前 DB 时间下界（UTC） | updated_at（UTC） |
| --- | --- | --- |
| MySQL 5.7.44 | 10:30:30.675 | 10:30:30.679 |
| PostgreSQL 15.20 | 10:33:51.910 | 10:33:51.913 |

## C2-04 · 双向观察

切片 1、2、3、9 先等待监听进入，再独立读 PROCESSING，完成观察后放行。切片 9 两轮栅栏独立，检查同一个 executionId 与不同领取令牌。监听超时不会发出通过栅栏的信号。离开栅栏不等于已提交，终态仍由独立连接轮询。同步缺口不是已复现的生产故障。

复核发现切片 9 的两个放行栅栏在其他用例中也默认关闭；跨副本用例没有调这一路监听，首轮绿灯不能排除该风险。改为初始及 reset 均为 0，只有切片 9 在创建前置 1；两轮等待进入均在 finally 保护范围内，关闭上下文前兜底放行。切片 9 的监听也不再注册到创建上下文。第二轮领取令牌另要求非空。

[调整后复跑](artifacts/2026-12-24-issue22-c2-04-gate-final/) 只覆盖双库切片 1、2、3、9 与两项切换，共 9 份 XML，10 通过、0 失败、0 错误、0 跳过；未在该轮重跑 4～8。两库切片 1 分别是 10:37:17.831 → 10:37:17.835、10:39:00.605 → 10:39:00.608（UTC），均再命中锁等待。独立复核对同 JVM 串行场景未再发现该阻断；不是多测试类并发隔离证明。

## C2-05 · 历史口径

[原核验记录](2026-12-24-c2-verification.md) 对照历史提交 e9ff96c：切片 2/3 租约内、8 过期后，9 只核对 find(taskId)。跨副本差异的证据属于 #21，不能追认原来已覆盖。

## C2-06 · 生产修改前的行为 RED

[原始报告、命令、源码校验值](artifacts/2026-12-24-issue22-c2-06-red/) · DeferXWorkerUnitTest#shouldDoubleBeforeRoundingBackoffToDatabaseMillis，第 68 行。
`Tests run: 1, Failures: 1, Errors: 0, Skipped: 0`，第 2 次失败退避 0.5ms × 2，原始报告为 `expected: 0.001S`、`but was: 0S`。直接调用 Worker 计算方法，未实测 DB 立即再领；该轮未执行后续断言。原 #21 的 9/9 不含这条用例。

## C2-06 · 修复与证据边界

用户确认 RED 后，仅调整 `DeferXWorker.computeBackoff`。每轮比较当前间隔与距上限的剩余量，若再翻倍会触顶则直接取上限，避免先乘后溢出。未触顶时保留纳秒精度倍增，直到最后才向上对齐整毫秒。尝试次数包含首次领取，第一次失败不翻倍。监听失败与过期恢复共用该计算，均从持锁后的 DB 时间起算。未改配置、额度、租约或 DDL。

| 独立轮次 | 原件 | 结果与范围 |
| --- | --- | --- |
| 同方法 GREEN | [green](artifacts/2026-12-24-issue22-c2-06-green/) | 1/1，含 0.5ms、非整毫秒封顶、10s 到 60s 及极高次数。RED/GREEN 的 source.sha256 中单测一致，仅生产文件散列变化。 |
| Worker 全类 | [worker](artifacts/2026-12-24-issue22-c2-06-worker/) | 10/10，含 #21 的环形异常还槽；不是全仓单测。 |
| 原 9 个切片与跨副本 | [suite](artifacts/2026-12-24-issue22-c2-06-suite/) | 双库 19 份 XML / 20 通过，无错、无失败、无跳过。该轮使用扩展前的测试夹具，未覆盖亚毫秒配置。 |
| 新双库行为用例 | [db](artifacts/2026-12-24-issue22-c2-06-db/) | 2/2 首跑通过，无单独容器 RED。首次断言原因非空，XML 可见 ROUTE:missing。随后加强为原因精确匹配。 |

[独立精度对照](artifacts/2026-12-24-issue22-c2-06-precision/)：在现有编译产物上用 JDK 17 JShell 加载生产方法，Spring DurationStyle 解析 PT0.0005S 为 500000ns。用 BigInteger 纳秒公式独立核对 340 组，含 1ns、跨秒进位、高次数和大上限，均一致。另测极限 Duration 上溢回退。首轮本地执行器找不到 Worker，原错误留在 output.txt；标准执行器输出见 remote-jshell.txt，复现入口为从仓库根目录执行该目录的 run.sh。此项不计作 JUnit。

**边界**：向上对齐后可比非整毫秒上限多不足 1ms，避免提前重试。极端 Duration 连下一毫秒都无法表示时保留上限；这不是超出 Instant 或 SQL 日期范围仍可写库的保证。未改变这类配置的准入规则。独立只读复核未发现 P0/P1，记录了该极限边界。

### 双库真实写回

新增 C2SubmillisecondBackoffContainerTest。每例独占 Testcontainers，用既有权威 DDL。创建端关闭 Worker，插入一条无路由到期行，预置 attempts=14、max_attempts=16。裁决端显式传入 PT0.0005S，按当前全局退避处理缺失路由，领取后 attempts=15，仍可重试。独立 JDBC 观察 PENDING 的 execute_at − updated_at = 0.5ms × 2^14 = **8192ms**，可区分先截断的 0ms 与先向上取整的 16384ms。没有人为写入退避结果，也未实际等待前 14 次领取、测试亚毫秒监听覆盖或统计 1ms 内再领次数。

### 最终合跑（加强断言后）

[最终容器原件](artifacts/2026-12-24-issue22-c2-06-final/)：JDK 17，Maven container-test，20 份 Surefire XML（切片 1～9 各两库，切换与精度类各两例），逐份解析并核对类名和 testcase 节点。**Tests run: 22, Failures: 0, Errors: 0, Skipped: 0；BUILD SUCCESS；exit=0**。不与前轮相加。两条记录均为 attempts=15、ROUTE:missing，且已清空领取令牌：

| 库 | updated_at（UTC） | execute_at（UTC） | 差值 |
| --- | --- | --- | --- |
| MySQL 5.7.44 | 11:33:02.723 | 11:33:10.915 | 8192ms |
| PostgreSQL 15.20 | 11:33:04.459 | 11:33:12.651 | 8192ms |

独立复核直接读了首轮双库 XML 与夹具，没有发现阻断；最终轮由主代理另读 XML，不冒充复核方重跑。最终目录含命令 run.txt、日志、XML/TXT、source.sha256 和本地差异。worktree-tracked.patch 含 #21 相关前置和 #22，另存两个未跟踪测试的补丁；backoff-hunks.diff 仅是本次生产方法差异片段，不是完整提交。所有 #22 归档的校验清单见 [files.sha256](artifacts/2026-12-24-issue22-c2-06-final/files.sha256)，在仓库根目录用 shasum -a 256 -c 检查。未提交、未推送，未跑全仓或 Redis。

> **冻结后补充**：[独立复评与证据边界](2026-12-24-issue20-c2-rereview.md)（`c56541b`）。原始 175 项清单含本地 9 份忽略日志；Git 中可复验 166 项。以下记录各轮运行时的工作区状态。
