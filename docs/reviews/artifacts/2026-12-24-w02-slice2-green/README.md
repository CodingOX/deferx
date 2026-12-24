# W-02 切片 2 GREEN

过期租约恢复：不改 `attempts`、按 DB 时间退避回 `PENDING`；B 再领才加一次并换 token；旧 token 迟到回写不能覆盖新领取。

闸门必须放在业务表 `UPDATE` 之前，否则 B 会卡在同一把行锁上进不了进入标记。

## MySQL 5.7.44

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlW02ExpiredLeaseRecoveryContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS
- 用例：`shouldRecoverExpiredLeaseWithoutChangingAttemptsThenRejectStaleWriteOnMysql57`
- 实测：`mysql:5.7.44` `linux/amd64` digest `sha256:4bc6bc…` · Connector/J 8.0.33

## PostgreSQL 15.20

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresW02ExpiredLeaseRecoveryContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS
- 用例：`shouldRecoverExpiredLeaseWithoutChangingAttemptsThenRejectStaleWriteOnPostgres15`
- 实测：`PostgreSQL 15.20` `linux/arm64` digest `sha256:dc4093…` · PGJDBC 42.5.4
- 日志：`[W02-PG 过期恢复] status=0 attempts=1 remainingBackoff=PT1.975S`；B 再领 `attempts=2`；迟到回写后仍是 B 的 token
