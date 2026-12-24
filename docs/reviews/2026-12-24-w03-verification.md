# DeferX V1 · W-03 核验记录

2026-12-24 · 对应 GitHub Issue `#7`「[V1 06] W-03：关停跨越领取提交，旧领取不能再交接」。本文只记录本机容器实测与实现边界，不替代 Worker 规格，不宣称 V1 整体通过，**不替代独立评审**。

## 结论

工单三条验收在 MySQL 5.7.44 与 PostgreSQL 15.20 **纯 DB** 路径均有切片 1 RED → GREEN 原件：

1. 关停闸门关闭后，已发出但晚提交的领取不能跨过闸门调用业务（A 监听入口未进入）。
2. 该领取仍消耗一次领取次数（迟到提交后 `status=PROCESSING`、`attempts=1`）。
3. 另一副本在租约到期后可恢复并重新领取（恢复不改 `attempts`；B 再领 `attempts=2` 并进入监听）。切片 1 GREEN 原件最后快照是 `PROCESSING / attempts=2 / finishedAt=null`，**未验证**持久化 `SUCCESS`。

实现要点：`stop()` 只关闸门并唤醒循环，不打断领取线程；领取循环绑定 `start()` 时捕获的 `execPool`，领取前 / 提交后 / 循环入口失配则还槽并 `wake()`，不得把旧世代领取交进新池。

独立评审（1 P1 + 3 P2）已按裁定落地：W03-01 世代闸门用 L1 `shouldNotHandoffLateClaimAfterZeroBudgetStopThenStart` 证明零预算 `stop → start` 后旧领取不交接；W03-02 先布防且只拦 `deferx-worker` 领取提交；W03-03 补恢复观察时间 / `execute_at` / `B.claimedAt` 时序断言；W03-04 摘要按冻结 XML 改为未验证 `SUCCESS`。
复评新增 W03-05（P1，同意）：失配还槽后必须 `wake()`，L1 `shouldWakeClaimLoopAfterDiscardingStaleGenerationSlot` 红→绿。W03-06（P2，同意）：世代身份在创建线程时捕获，避免旧线程晚入 `runLoop` 误绑新池。

## 切片证据（JDK 17.0.15）

| 切片 | 验收 | RED 归档 | GREEN 归档 |
| --- | --- | --- | --- |
| 1 关停跨越领取提交 | AC1～AC3（单垂直切片覆盖三条） | [slice1-red](artifacts/2026-12-24-w03-slice1-red/) | [slice1-green](artifacts/2026-12-24-w03-slice1-green/) |

命令模板：

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=<TestClass>
```

镜像：

- `mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64`）
- `postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`）

GREEN XML（原件为准）：MySQL suite `time=15.526` / testcase `4.094`；PostgreSQL suite `time=8.125` / testcase `4.235`。

RED 失败点：`stop()` 对循环线程 `interrupt()`，测试侧 `doCommit` 栅栏被打断，领取事务回滚，`status` 仍为 `0`（PENDING）。

## 明确未验证

- 规格「附小对照：已开始的监听在关停窗口内完成或超时」——工单正文三条验收未单列，本轮未另开切片
- Redis 路径下的 W-03
- R-01～R-04（`#15`）已另文记录，见 [R-01～R-04 核验记录](./2026-12-24-w01-r01-r04-verification.md)；Redis 故障矩阵（`#10`）
- 独立复评通过：W03-01～06 均为 fixed；残留 W03-07 P2（L1 用固定 150ms 等待新循环入槽，不是生产漏唤醒）
- 同实例关停超时后再 start 的双库容器对照未开；W03-01/05/06 仅 L1
