# W-02 切片 1 GREEN

跨租约续租拒绝：执行中独立续租在取得行锁后以 DB 时间裁决；已过期则拒绝，`lease_until` / `claim_token` / `attempts` 保持原值。

## MySQL 5.7.44

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=MySqlW02CrossLeaseRenewRejectedContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS
- 用例：`shouldRefuseRenewAndKeepOriginalLeaseAfterWaitingAcrossExpiryOnMysql57`
- 探针：MySQL 5.7 上 `innodb_lock_waits` 对本场景经常为空；改用 PROCESSLIST 观察续租 `SELECT ... FOR UPDATE` 被持锁连接阻塞
- 实测：`remainingLeaseAtLock=PT1.951S`，`holdMillis=2002`，拒绝后续租约原文不变

## PostgreSQL 15.20

- 命令：`JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false -Dtest=PostgresW02CrossLeaseRenewRejectedContainerTest`
- 结果：`Tests run: 1, Failures: 0`，BUILD SUCCESS
- 用例：`shouldRefuseRenewAndKeepOriginalLeaseAfterWaitingAcrossExpiryOnPostgres15`
- 探针：`pg_stat_activity.wait_event_type=Lock` + `pg_blocking_pids`
- 实测：`remainingLeaseAtLock=PT1.941S`，`holdMillis=1965`，拒绝后续租约原文不变
