# #17 W-01 / R-01～R-04 整改 · 双库与 Redis 容器 GREEN 证据

日期：2026-12-25。JDK 17.0.15。权威 DDL：`docs/sql/deferx-mysql.sql` / `docs/sql/deferx-postgresql.sql`。

## 镜像与环境

- **MySQL**：`mysql:5.7.44@sha256:4bc6bc963e6d8443453676cae56536f4b8156d78bae03c0145cbe47c2aad73bb`（`linux/amd64` 仿真，driver 8.0.33）
- **PostgreSQL**：`postgres:15@sha256:dc4093953f104054d485ef4829eb20b7e72d7aec8851de75408333d4002f9dcd`（`linux/arm64`，PostgreSQL 15.20，driver 42.5.4）
- **Redis**：`redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231`（`linux/arm64`，`redis_version:6.2.24`）

## 命令与退出码

按组运行（均 exit 0）：

```bash
# Group 1: R-01（4 类 4 例，exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW01R01SequentialHandoffContainerTest,PostgresW01R01SequentialHandoffContainerTest,MySqlW01R01RedisSequentialHandoffContainerTest,PostgresW01R01RedisSequentialHandoffContainerTest

# Group 2: R-02（8 类 8 例，exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW01R02CandidateCapContainerTest,PostgresW01R02CandidateCapContainerTest,MySqlW01R02InternalCapContainerTest,PostgresW01R02InternalCapContainerTest,MySqlW01R02RedisCandidateCapContainerTest,PostgresW01R02RedisCandidateCapContainerTest,MySqlW01R02RedisInternalCapContainerTest,PostgresW01R02RedisInternalCapContainerTest

# Group 3: R-03（4 类 8 例，exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW01R03DrainBacklogContainerTest,PostgresW01R03DrainBacklogContainerTest,MySqlW01R03RedisDrainBacklogContainerTest,PostgresW01R03RedisDrainBacklogContainerTest

# Group 4: R-04（4 类 8 例，exit 0）
JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15) mvn test -B -Pcontainer-test \
  -pl deferx-spring-boot-autoconfigure -am -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=MySqlW01R04EmptyScanDoesNotSelfWakeContainerTest,PostgresW01R04EmptyScanDoesNotSelfWakeContainerTest,MySqlW01R04RedisEmptyScanDoesNotSelfWakeContainerTest,PostgresW01R04RedisEmptyScanDoesNotSelfWakeContainerTest
```

## 汇总（20 XML / 20 TXT，共 28 tests / 0 failures / 0 errors / 0 skipped）

| 测试类 | 用例/失败/错/跳 | 耗时 | 路径 | 关键观测 |
| --- | --- | --- | --- | --- |
| `MySqlW01R01SequentialHandoffContainerTest` | `1/0/0/0` | `10.263s` | MySQL 纯 DB | 单批 `limit=4, returned=2`，动态 `firstTaskId/secondTaskId`，次序与终态 `SUCCESS` 全绿 |
| `PostgresW01R01SequentialHandoffContainerTest` | `1/0/0/0` | `4.142s` | PG 纯 DB | 同上 |
| `MySqlW01R01RedisSequentialHandoffContainerTest` | `1/0/0/0` | `10.740s` | MySQL + Redis 6.2.24 | `popsDelta=2`, `dbFallbackScanCount=3`, `luaCalls[0]=(4,2)` |
| `PostgresW01R01RedisSequentialHandoffContainerTest` | `1/0/0/0` | `3.692s` | PG + Redis 6.2.24 | `popsDelta=2`, `dbFallbackScanCount=3`, `luaCalls[0]=(4,2)` |
| `MySqlW01R02CandidateCapContainerTest` | `1/0/0/0` | `10.306s` | MySQL 纯 DB | `calls=[(4,4),(1,1)]`，快照 `pending=16/processing=4` |
| `PostgresW01R02CandidateCapContainerTest` | `1/0/0/0` | `1.928s` | PG 纯 DB | `calls=[(4,4),(1,1)]` |
| `MySqlW01R02InternalCapContainerTest` | `1/0/0/0` | `11.915s` | MySQL 纯 DB | `calls=[(32,32),(1,1)]`，快照 `pending=7/processing=33` |
| `PostgresW01R02InternalCapContainerTest` | `1/0/0/0` | `2.646s` | PG 纯 DB | `calls=[(32,32),(1,1)]`，快照 `pending=7/processing=33` |
| `MySqlW01R02RedisCandidateCapContainerTest` | `1/0/0/0` | `10.984s` | MySQL + Redis 6.2.24 | `calls=[(4,4),(1,1)]`, `popsDelta=5` |
| `PostgresW01R02RedisCandidateCapContainerTest` | `1/0/0/0` | `4.641s` | PG + Redis 6.2.24 | `calls=[(4,4),(1,1)]`, `popsDelta=5` |
| `MySqlW01R02RedisInternalCapContainerTest` | `1/0/0/0` | `11.849s` | MySQL + Redis 6.2.24 | `calls=[(32,32),(1,1)]`, `popsDelta=33` |
| `PostgresW01R02RedisInternalCapContainerTest` | `1/0/0/0` | `4.412s` | PG + Redis 6.2.24 | `calls=[(32,32),(1,1)]`, `popsDelta=33` |
| `MySqlW01R03DrainBacklogContainerTest` | `2/0/0/0` | `11.411s` | MySQL 纯 DB | `c=4`: 11 轮 `129ms`；`c=33`: 6 轮 `236ms`；逐轮 `limit <= min(c,32)` |
| `PostgresW01R03DrainBacklogContainerTest` | `2/0/0/0` | `3.453s` | PG 纯 DB | `c=4`: 11 轮 `302ms`；`c=33`: 5 轮 `143ms` |
| `MySqlW01R03RedisDrainBacklogContainerTest` | `2/0/0/0` | `12.114s` | MySQL + Redis 6.2.24 | `c=4`: `popsDelta=20, 155ms`；`c=33`: `popsDelta=40, 242ms` |
| `PostgresW01R03RedisDrainBacklogContainerTest` | `2/0/0/0` | `6.831s` | PG + Redis 6.2.24 | `c=4`: `popsDelta=20, 241ms`；`c=33`: `popsDelta=40, 141ms` |
| `MySqlW01R04EmptyScanDoesNotSelfWakeContainerTest` | `2/0/0/0` | `15.298s` | MySQL 纯 DB | `c=4/33` 均 `SCAN_TIMEOUT`, `windowDelta=0`, `elapsed≈2001/2004ms` |
| `PostgresW01R04EmptyScanDoesNotSelfWakeContainerTest` | `2/0/0/0` | `9.726s` | PG 纯 DB | `c=4/33` 均 `SCAN_TIMEOUT`, `windowDelta=0`, `elapsed≈2005ms` |
| `MySqlW01R04RedisEmptyScanDoesNotSelfWakeContainerTest` | `2/0/0/0` | `15.983s` | MySQL + Redis 6.2.24 | `c=4/33` 均 `SCAN_TIMEOUT`, `lua/db/fallbackWindowDelta=0`, `elapsed≈2001/2002ms` |
| `PostgresW01R04RedisEmptyScanDoesNotSelfWakeContainerTest` | `2/0/0/0` | `9.737s` | PG + Redis 6.2.24 | `c=4/33` 均 `SCAN_TIMEOUT`, `lua/db/fallbackWindowDelta=0`, `elapsed≈1996/1997ms` |

## 备注

- Redis 候选弹出探测按 `"deferx-redis-discovery"` / `"deferx-worker"` 线程过滤，并在 `method.invoke` 成功后记录（避免 `#10` 独立发现线程漏记）。
- R-04 使用 `WorkerDiagnosticObserver.onIdleWaitEntered/Exited` 精确锚定安静窗起点与唤醒原因，全程零固定 sleep，且在 `idleExitedLatch` 后校验下一次合法候选发现仍发生。
