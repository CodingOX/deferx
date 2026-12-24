# C2 切片 1 GREEN

冻结时间：2026-12-24。JDK 17.0.15，`mvn test -Pcontainer-test`。
RED 归档：`docs/reviews/artifacts/2026-12-24-c2-slice1-red/`（不得覆盖）。

## 用例

- `MySqlC2OrdinaryFailureRetryContainerTest#shouldWritePendingRetryWithListenerBackoffAfterOrdinaryFailure`
- `PostgresC2OrdinaryFailureRetryContainerTest#shouldWritePendingRetryWithListenerBackoffAfterOrdinaryFailure`

## 通过摘要（以 XML 原件为准）

两侧同型：监听抛出 `RuntimeException("transient-close-failed")` 后，Worker 在租约到期前把任务写回 `PENDING`：`attempts=1`、`max_attempts=5`、租约列清空、`last_error=LISTENER:RuntimeException`、`execute_at` 相对观测点剩余约 20s（监听 `initialBackoff`）。

观测点早于原 `lease_until`，排除过期恢复假绿。

| 套件 | tests | failures | errors | suite time | 用例 time | remainingBackoff |
| --- | --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 | 1 | 0 | 0 | 12.454s | 0.849s | PT19.937S |
| PostgreSQL 15.20 | 1 | 0 | 0 | 3.098s | 0.775s | PT19.983S |
