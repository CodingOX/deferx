# Issue #19 C1 整改 TDD RED 原始证据（C1-01 / C1-03 / C1-04）

冻结时间：2026-12-25。JDK 17.0.15。对应 `#19` 评审项 `C1-01`、`C1-02`（L1 非原始键/POJO 盲区补齐）、`C1-03`、`C1-04`。

## 命令与退出码

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXEventCodecC1Test,DeferXWorkerUnitTest#shouldNotEnterListenerWhenKeylessEventClaimsRowWithPersistedBusinessKey
```

- 退出码：`1`（`BUILD FAILURE`，无编译/环境错误）
- 汇总：`Tests run: 21, Failures: 9, Errors: 0, Skipped: 0`

## 命中失败清单

- `DeferXEventCodecC1Test`（20 tests / 8 failures / 0 errors / 0 skipped，0.059s）：
  - **C1-01**：`shouldRejectPersistedBusinessKeyWhenEventDeclaresNoBusinessKey`（无 `@DeferXKey` 事件面对非空 `business_key` 未抛错）
  - **C1-03**：`shouldRejectDecodedKeyThatDoesNotMatchPersistedBusinessKey`、`shouldSanitizeSensitiveStringKeysWhenBusinessKeyMismatchOccurs`、`shouldRejectNullPersistedBusinessKeyWhenEventDeclaresBusinessKey`（异常消息泄露原始 `persisted=...` / `decoded=...`）
  - **C1-04**：`shouldRejectJsonStringCoercedIntoLongBusinessKey`、`shouldRejectJsonNumberCoercedIntoStringBusinessKey`、`shouldRejectJsonFloatCoercedIntoLongBusinessKey`、`shouldAcceptIntAndUuidBusinessKeysAndRejectTypeDrift`（Jackson 标量隐式强转未拦截）
- `DeferXWorkerUnitTest`（1 test / 1 failure / 0 errors / 0 skipped，0.221s）：
  - **C1-01**：`shouldNotEnterListenerWhenKeylessEventClaimsRowWithPersistedBusinessKey`（无 `@DeferXKey` 事件领取带非空 `business_key` 行后仍进入了监听）
- 其余 4 条新增 C1-02 L1 防回归用例（`String` 缺键/`null`、装箱 `Long` 缺键、POJO 默认 `0L` 缺键）按预期首跑即绿。

## 原始文件

- `TEST-io.github.codingox.deferx.internal.event.DeferXEventCodecC1Test.xml`
- `TEST-io.github.codingox.deferx.internal.worker.DeferXWorkerUnitTest.xml`
