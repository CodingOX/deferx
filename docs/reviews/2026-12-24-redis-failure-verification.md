# #10 Redis 故障回退、重连与隔离核验

2026-12-24 · [工单 #10](https://github.com/CodingOX/deferx/issues/10)。验收依据：[V1 规格](../specs/2026-12-23-deferx-v1.md)、[ADR-0009](../adr/0009-optional-redis-and-failure-policy.md)、[ADR-0013](../adr/0013-application-resource-isolation.md)。

## 正确性边界

- DB 裁决到期和执行权；Redis 频道与 Lua 弹出的成员都只是线索。空弹出、命令失败、缺索引和漏通知不会取消 DB 的独立扫描。未配置扫描周期时，正常 Redis 路径为 10 秒，发现故障后按 1 秒走 DB 兜底；显式扫描周期优先。这是调度间隔，不是端到端时延承诺。
- 普通 `SUBSCRIBE` 独立启动；首次连接被拒会重试，重新收到频道订阅确认后发出队头重查信号，并按队头到期时间等待。等待前用信号版本检查扫描期间是否收到唤醒。只复用应用的连接工厂，不增加公开配置。
- Redis 发现与提交后索引同步使用独立、有界命令等待（每次分别 150 ms、500 ms）。超时不表示 Redis 命令一定没有执行；迟到线索仍交由 DB 裁决。加速失败不会逆转已提交事务。
- 同组共享前缀；显式配置优先。没有显式配置时，要求应用名和唯一激活环境能可靠构成 `deferx:<环境>:<应用名>`。ZSET 和频道用同一前缀；名称隔离不是权限边界。

## 实测矩阵

| 场景 | 验收区分 |
| --- | --- |
| 缺 Redis 类、缺工厂、工厂歧义、前缀空白或环境不明确 | 装配测试要求启动失败；单 profile + 应用名走自动前缀。另用连接栅栏证明慢连接不占住应用关停。 |
| 同组副本收到更早队头（MySQL） | A 用公开 API 提交，禁用 A 的 Worker；B 在 30 秒 DB 周期前监听一次，且实际 Lua 弹出计数为 1。后续队头保持未领取。 |
| 启动离线、运行断连以及 Redis 无响应（MySQL） | 真实 Redis 进程拒绝连接、运行中关停、暂停容器分别验证；独立连接读到终态和一次领取，Lua 弹出为 0。暂停中调度 API 完成提交并返回。 |
| 重连后无新通知（MySQL） | 用真实 `ZRANGE` 命令计数确认 Worker 已读旧队头；更新分值而不发布，重启 Redis，观察 `PUBSUB NUMSUB` 恢复及真实 Lua 弹出。 |
| 漏通知、漏索引、陈旧线索（PostgreSQL） | 人工从真实 ZSET 移除线索，再仅 `ZADD` 一条且不发布。验证真实 Lua 弹出无法提前领取改期任务或执行已取消任务，独立 DB 兜底仍补回缺索引任务。 |
| 应用与环境隔离（PostgreSQL） | 三个独立 DB 共用同一 Redis；验证三个自动前缀的真实频道订阅、ZSET 成员和监听。只改期其中一组，另外两组无领取、监听或成员变化。 |
| 事务边界（PostgreSQL） | 事务提交前无 Redis 变化；回滚不创建、不取消 Redis 成员；模拟哨兵分值证明 `AlreadyExists` 不重刷索引；改期、取消提交后的分值和删除分别验证。另有 #8 双库成员回归。 |

环境：Java 17.0.15、Spring Boot 3.0.13、Spring Data Redis 3.0.12、Lettuce；Docker Engine 29.8.2（linux/arm64）。MySQL 5.7.44 为 linux/amd64 兼容执行，Connector/J 8.0.33；PostgreSQL 15.20 为 linux/arm64，JDBC 42.5.4。Redis 6.2.24 为 linux/arm64 单机，官方镜像摘要 `sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231`。用例直接加载权威双库 DDL。结果不外推到 Redis Cluster、托管代理、Redis 5.0 或容量/时延目标。

## RED / GREEN

| 切片 | RED（退出 1，命中断言） | GREEN |
| --- | --- | --- |
| 更早队头 | `head-red-assertion.log` / `head-red.xml`：30 秒 DB 扫描前仍为 PENDING | `head-green.log` / `head-green.xml` |
| 自动前缀与工厂歧义 | `prefix-red.log` / `prefix-red.xml`：自动前缀启动失败、同名工厂被按注入参数名误选 | `fault-second.log` / 对应 XML |
| 启动离线后的首次订阅恢复 | `fault-first.log` / `fault-first.xml`：Redis 恢复后仍无订阅者 | `fault-second.log` / 对应 XML |
| Redis 无响应时的 Worker | `blackhole-red.log` / `blackhole-red.xml`：暂停期间 DB 未按时领取 | `fault-green.log` / `fault-green.xml` |
| Redis 无响应时的提交后调用 | `publish-red.log` / `publish-red.xml`：暂停期间 `schedule` 已提交但未按时返回 | `matrix-green.log` / `matrix-xml/` |

重复运行不覆盖 RED；初次测试编译或测试数据精度错误不计为 RED。原始 Maven 日志和 JUnit XML 在本地 `target/issue10-evidence/`，不当作发布制品。

最终回归基于 `f26dc7d`（已含 #15）：默认 L1 **66 个通过**，全量 L2 **113 个通过**，均无失败、错误或跳过。L2 包含本工单 7 个真实容器用例（MySQL 4 个、PostgreSQL 3 个）。对应证据为 `l1-final.log`、`l2-final.log`、`l2-final-xml/`。并行并入主线的 #12 不在此轮回归范围内。

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15)
mvn -B clean test
mvn -B test -Pcontainer-test
# 仅复跑本工单相关测试（包含 L1 配置与生命周期测试）
mvn -B test -Pall-tests -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXWorkerAndRedisConfigTest,DeferXRedisWakeSubscriptionTest,MySqlIssue10RedisRecoveryContainerTest,PostgresIssue10RedisIsolationContainerTest
```
