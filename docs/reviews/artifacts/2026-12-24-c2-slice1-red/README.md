# C2 切片 1 RED

冻结时间：2026-12-24。JDK 17.0.15，`mvn test -Pcontainer-test`。

## 用例

- `MySqlC2OrdinaryFailureRetryContainerTest#shouldWritePendingRetryWithListenerBackoffAfterOrdinaryFailure`
- `PostgresC2OrdinaryFailureRetryContainerTest#shouldWritePendingRetryWithListenerBackoffAfterOrdinaryFailure`

## 失败摘要（以 XML 原件为准）

两侧同型：监听抛出 `RuntimeException("transient-close-failed")` 后，Worker 只打 WARN、不回写。5s 有界轮询仍为 `PROCESSING`（`status=1`），`last_error=null`，`claim_token` 仍在，`execute_at` 仍是原计划时间。

断言：`等待 PENDING 超时`。观测点早于原 `lease_until`，排除过期恢复假绿。

| 套件 | tests | failures | errors | suite time | 用例 time |
| --- | --- | --- | --- | --- | --- |
| MySQL 5.7.44 | 1 | 1 | 0 | 16.785s | 5.367s |
| PostgreSQL 15.20 | 1 | 1 | 0 | 9.111s | 5.307s |

## 根因

`DeferXWorker.executeClaimed` 对监听异常 `catch` 后直接 `return`，未按 C2 把任务写回 PENDING 并按当前监听 `initialBackoff=20s` 后移 `execute_at`。
