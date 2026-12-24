# W-02 切片 3 GREEN

到期前续租成功；持旧快照的恢复不得覆盖尚有效租约。恢复 UPDATE 增加 `lease_until IS NOT NULL AND lease_until <= dbNow`。

## MySQL 5.7.44

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlW02RenewBeforeExpiryOldSnapshotContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS · `2026-12-24T10:58:16+08:00`
- 用例：`shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnMysql57`
- 实测：`remainingLeaseAtLock=PT1.945S`，`holdMillis=536`，`recovered=false`，续租后 `lease_until` 延长且 token 不变
- 版本：`mysql:5.7.44` `linux/amd64` digest `sha256:4bc6bc…`

## PostgreSQL 15.20

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresW02RenewBeforeExpiryOldSnapshotContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS · `2026-12-24T10:58:23+08:00`
- 用例：`shouldRenewBeforeExpiryAndRejectOldSnapshotRecoveryOnPostgres15`
- 实测：`remainingLeaseAtLock=PT1.955S`，`holdMillis=558`，`recovered=false`
- 版本：`PostgreSQL 15.20` `linux/arm64` digest `sha256:dc4093…`
