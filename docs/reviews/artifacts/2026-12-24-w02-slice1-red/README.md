# W-02 切片 1 RED（跨租约续租拒绝）

2026-12-24 · Issue `#6`。本目录保存 **GREEN 之前** 的 Surefire 原件，禁止覆盖。

## 判定

双库容器测试均已跑到目标用例并失败，版本探针命中基线镜像。这是产品缺失行为，不是编译/镜像/连错版本。

当前失败点：**监听执行期间没有任何并发续租去撞行锁**（8s 内 `innodb_lock_waits` / `pg_stat_activity.wait_event=Lock` 均为空）。`DeferXWorker` 只在领取时写 `lease_until`，执行中无续租循环。后续「过期后拒绝且保持原租约」断言尚未执行。

未改生产代码。获准后再写实现并复跑同一用例。

## 命令与退出码

```bash
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW02CrossLeaseRenewRejectedContainerTest
# exit 1 · 2026-12-24T10:13:27+08:00

JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=PostgresW02CrossLeaseRenewRejectedContainerTest
# exit 1 · 2026-12-24T10:14:40+08:00
```

| 方言 | 用例 | 失败断言 | 实测版本 |
| --- | --- | --- | --- |
| MySQL | `shouldRefuseRenewAndKeepOriginalLeaseAfterWaitingAcrossExpiryOnMysql57` | `未观察到被持锁连接阻塞的真实续租锁等待（PT8S） holderThreadId=14 last=null` | `mysql:5.7.44` `linux/amd64` digest `sha256:4bc6bc…` · Connector/J 8.0.33 |
| PostgreSQL | `shouldRefuseRenewAndKeepOriginalLeaseAfterWaitingAcrossExpiryOnPostgres15` | `未观察到被持锁连接阻塞的真实续租锁等待（PT8S） holderPid=76 last=null` | `PostgreSQL 15.20` `linux/arm64` digest `sha256:dc4093…` · PGJDBC 42.5.4 |

首轮 MySQL 因测试账号缺 `PROCESS` 查不了 `innodb_lock_waits`，已在测试 `BeforeAll` 用 root `GRANT PROCESS` 后重跑；该轮 **不算 RED**，未归档。
