# W-02 切片 2 RED（过期恢复不改 attempts）

2026-12-24 · Issue `#6`。本目录保存 **GREEN 之前** 的 Surefire 原件，禁止覆盖。

## 判定

双库容器测试均已跑到目标用例并失败，版本探针命中基线镜像。这是产品缺失行为，不是编译/镜像/连错版本。

当前失败点：**租约过期后任务仍停在 `PROCESSING`、`attempts=1`**。切片 1 已能跨期拒绝续租，但 `DeferXWorker` 没有独立恢复循环，不会把过期行按退避带回 `PENDING`。后续「B 再领 / 旧 token 不得覆盖」断言尚未执行。

未改生产代码。获准后再写实现并复跑同一用例。

## 命令与退出码

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW02ExpiredLeaseRecoveryContainerTest
# exit 1 · 2026-12-24T10:43:54+08:00

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PostgresW02ExpiredLeaseRecoveryContainerTest
# exit 1 · 2026-12-24T10:45:38+08:00
```

| 方言 | 用例 | 失败断言 | 实测版本 |
| --- | --- | --- | --- |
| MySQL | `shouldRecoverExpiredLeaseWithoutChangingAttemptsThenRejectStaleWriteOnMysql57` | `过期恢复未把任务带回 PENDING 且保持 attempts=1（PT8S） last=TaskRow[status=1, attempts=1, …]` | `mysql:5.7.44` `linux/amd64` digest `sha256:4bc6bc…` · Connector/J 8.0.33 |
| PostgreSQL | `shouldRecoverExpiredLeaseWithoutChangingAttemptsThenRejectStaleWriteOnPostgres15` | `过期恢复未把任务带回 PENDING 且保持 attempts=1（PT8S） last=TaskRow[status=1, attempts=1, …]` | `PostgreSQL 15.20` `linux/arm64` digest `sha256:dc4093…` · PGJDBC 42.5.4 |
