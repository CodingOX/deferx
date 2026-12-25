# #18 终态清理整改 · L1 RED 证据

日期：2026-12-25。基线：`aea9977`（`origin/main`）。JDK 17.0.15。

## 命令与退出码

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXCleanupUnitTest,DeferXWorkerAndRedisConfigTest
```

退出码：`1`（按预期命中全部待修缺陷，生产代码尚未修改）。

## 命中明细

- `DeferXCleanupUnitTest`：`Tests run: 8, Failures: 6, Errors: 1, Skipped: 0`
  - `shouldBoundWorkWhenConcurrentZeroRowDeletesKeepOccurring`: FAIL（并发零行删除调用 13 次突破单轮预算）
  - `shouldShareRoundBudgetAcrossTerminalStatusesWithoutStarvingCancelledOrFailed`: FAIL（`CANCELLED` 删除 0，被 `SUCCESS` 饿死）
  - `shouldIsolateSingleStatusFailureAndContinueOtherTerminalStatuses`: ERR（`SUCCESS` 故障直接中断整轮）
  - `shouldRejectSubMillisecondDurationsAtConstruction`: FAIL（`PT0.0005S` 未拒绝）
  - `shouldKeepCleanupThreadAliveWhenIntervalExceedsLongMaxNanos`: FAIL（超大 `interval` 致清理线程因 `toNanos()` 溢出死亡）
  - `shouldSkipSafelyWhenRetentionCutoffPrecedesMysqlLowerBound`: FAIL（早于 `1000-01-01` 仍发起查询）
  - `shouldTruncateSubMillisecondRetentionCutoffToMillisConservatively`: FAIL（`cutoff` 纳秒尾数 `500000` 未截断到整毫秒）
  - `shouldParseValidFailedRetentionValuesIncludingCaseInsensitiveNever`: PASS（正例回归锁）
- `DeferXWorkerAndRedisConfigTest`：`Tests run: 11, Failures: 1, Errors: 0, Skipped: 0`
  - `shouldRejectInvalidCleanupPropertiesAtStartup`: FAIL（`--deferx.cleanup.interval=PT0.0005S` 启动成功未拒绝）
  - `shouldKeepWorkerRunningWhenOnlyCleanupIsDisabled`: PASS（回归锁）
