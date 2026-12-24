# W-02 切片 3 RED（到期前续租成功，旧快照恢复仍覆盖）

2026-12-24 · Issue `#6`。本目录保存 **GREEN 之前** 的 Surefire 原件，禁止覆盖。

## 判定

双库容器测试均已跑到目标用例并失败，版本探针命中基线镜像。续租成功路径已绿；失败点是 **持旧快照的恢复 UPDATE 仍覆盖了尚有效租约**。

当前 `markExpiredRecoveredPending` 的 WHERE 只有 `id + status + claim_token`。续租不换 token，只延长 `lease_until`，因此旧快照用原 token 能把已续租行改回 `PENDING`。

## 命令与退出码

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW02RenewBeforeExpiryOldSnapshotContainerTest
# exit 1 · 2026-12-24T10:56:49+08:00

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PostgresW02RenewBeforeExpiryOldSnapshotContainerTest
# exit 1 · 2026-12-24T10:57:17+08:00
```

| 方言 | 用例 | 失败断言 | 实测版本 |
| --- | --- | --- | --- |
| MySQL | `shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnMysql57` | `持旧快照的恢复不得覆盖尚有效租约；更新影响行数必须为 0` Expecting false but was true | `mysql:5.7.44` `linux/amd64` digest `sha256:4bc6bc…` |
| PostgreSQL | `shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnPostgres15` | 同上 | `PostgreSQL 15.20` `linux/arm64` digest `sha256:dc4093…` |
