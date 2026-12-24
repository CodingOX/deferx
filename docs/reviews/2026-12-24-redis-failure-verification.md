# #10 Redis 故障回退、重连与隔离核验

2026-12-24 · [工单 #10](https://github.com/CodingOX/deferx/issues/10)。验收依据：[V1 规格](../specs/2026-12-23-deferx-v1.md)、[ADR-0009](../adr/0009-optional-redis-and-failure-policy.md)、[ADR-0013](../adr/0013-application-resource-isolation.md)。

## 正确性边界

- DB 裁决到期和执行权；Redis 频道与 Lua 弹出的成员都只是线索。空弹出、命令失败、缺索引和漏通知不会取消 DB 的独立扫描。未配置扫描周期时，正常 Redis 路径为 10 秒，发现故障后按 1 秒走 DB 兜底；显式扫描周期优先。这是调度间隔，不是端到端时延承诺。
- 普通 `SUBSCRIBE` 独立启动；首次连接失败或订阅注册超时会重试。收到新一轮订阅确认后允许提前探测并重查队头。等待前用信号版本检查扫描期间是否收到唤醒。反复启停不并行开启新的订阅建连；旧连接调用何时退出仍由底层驱动决定。只复用应用的连接工厂，不增加公开配置。
- Redis 发现与提交后索引同步使用独立、有界命令等待（每次分别 150 ms、500 ms）。发现失败后，退避期间继续扫描 DB，不逐批等待 Redis；到达重试时间（至少 1 秒，且不短于离线扫描间隔）或收到新的订阅确认才重新探测，普通发布不绕过退避。
- 索引写入仍为单命令执行、最多 16 条排队，500 ms 预算含排队。饱和时拒绝新增索引同步；调用仍可能在提交后事务中持当前行锁等待 Redis。超时不代表在途命令没有执行；迟到或缺失的线索仍由 DB 裁决。加速失败不会逆转已提交事务，容量与端到端时延不作保证。
- 同组共享前缀；显式配置优先。没有显式配置时，要求应用名和唯一激活环境能可靠构成 `deferx:<环境>:<应用名>`。ZSET 和频道用同一前缀；名称隔离不是权限边界。

## 实测矩阵

| 场景 | 验收区分 |
| --- | --- |
| 缺 Redis 类、缺工厂、工厂歧义、前缀空白或环境不明确 | 装配测试要求启动失败；单 profile + 应用名走自动前缀。另用连接栅栏检验有界关停、阻塞订阅注册超时后再重试，以及重复启停不会并行积压建连。 |
| 同组副本收到更早队头（MySQL） | B 已按旧队头分值进入等待后，A 用公开 API 提交更早的任务（A 不开 Worker）；B 在 30 秒 DB 周期前监听一次，实际 Lua 弹出计数为 1。旧队头保持未领取。 |
| 启动离线、运行断连以及 Redis 无响应（MySQL） | 真实 Redis 进程拒绝连接、运行中关停、暂停容器分别验证；独立连接读到终态和一次领取，Lua 弹出为 0。暂停中调度 API 完成提交并返回。 |
| 重连后无新通知（MySQL） | 先确认 Worker 进入旧队头等待；断连恢复期间更新分值但不发布。观察新一轮频道订阅确认后 Worker 读入新队头并进入等待，再由真实 Lua 弹出。 |
| 漏通知、漏索引、陈旧线索（PostgreSQL） | 人工修改真实 ZSET 而不发布。等 Worker 处理完两个已弹出的陈旧候选并重新空闲后检查：改期任务未被提前领取、取消任务未执行，独立 DB 兜底仍补回缺索引任务。 |
| 应用与环境隔离（PostgreSQL） | 三个独立 DB 共用同一 Redis；只改期一组，各频道再发送标记以确认回调已推进。其他两组没有收到该改期唤醒，且无领取、监听或成员变化。 |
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
| 订阅注册超时且容器内部恢复失败 | 阻塞型订阅夹具：工厂只尝试连接 2 次，没有第三次 | 外层生命周期接管重试；保留注册超时以及多次启停的回归 |

重复运行不覆盖 RED；初次测试编译或测试数据精度错误不计为 RED。原始 Maven 日志和 JUnit XML 在本地 `target/issue10-evidence/`，不当作发布制品。

首轮回归基于 `f26dc7d`（已含 #15）：默认 L1 **66 个通过**，全量 L2 **113 个通过**，均无失败、错误或跳过。L2 包含本工单 7 个真实容器用例（MySQL 4 个、PostgreSQL 3 个）。对应证据为 `l1-final.log`、`l2-final.log`、`l2-final-xml/`。首轮不含并行并入主线的 #11、#12、#9。

## 评审后集成

- 基于主线 `2b43078` 集成。对齐 #9 的失败回写契约：#12 双库清理夹具为过期失败补传 `LEASE:expired`；#11 双库错键场景不再断言停在 `PROCESSING`，改用单次额度并等待 `FAILED` / `DECODE:*`，同时确认未进入监听。
- L1 在集成树上通过 83 个测试（自动配置模块 78 个，core 1 个，starter 4 个），证据为 `review-integrated-l1-final.log`。
- 全量 L2 在集成树上通过 147 个测试，失败、错误和跳过均为 0，证据为 `review-integrated-l2-final.log`。其中 #10 MySQL 4/4、PostgreSQL 3/3 全部通过。运行环境为 Docker linux/arm64，MySQL 使用 linux/amd64 兼容执行，全程耗时约 12 分钟。
- #10 定向 L1/L2 及故障测试结果保留在 `target/issue10-evidence/`。首次集成失败日志也保留，用于说明修复过的 #12 签名和 #11 C1 断言适配，不作为最终通过结果。
- L1 定向测试覆盖 DB 持续发现、Redis 退避跳过与到期探测，也覆盖慢索引写入的饱和边界。一条在途、16 条排队时拒绝下一条，超出等待预算的排队项不执行，释放在途命令后写入可恢复。这些是定向故障测试，并非吞吐压测。

## 合入 main 前复验

- 以最新主线 `9464074` 合入 #10 分支 `0b37a04`。双库 #12 夹具冲突仅为同一调用的换行差异，保留主线写法；Worker 与现有 C2 路径合并后完成全量回归。
- Java 17.0.15 下执行 `mvn -B test`，L1 共 85 个通过（core 1、自动配置 80、starter 4），失败、错误、跳过均为 0。
- 执行 `mvn -B test -Pcontainer-test`，全量 L2 共 153 个通过，失败、错误、跳过均为 0，耗时 13 分 41 秒。其中 #10 MySQL 4/4、PostgreSQL 3/3，双库 C2 回归同时通过。
- 本地原始日志保留在 `target/issue10-evidence/main-merge-l1.log` 与 `target/issue10-evidence/main-merge-l2.log`。上节 83 / 147 的结果属于较早的 `2b43078` 集成树。

```sh
export JAVA_HOME=$(/usr/libexec/java_home -v 17.0.15)
mvn -B clean test
mvn -B test -Pcontainer-test
# 仅复跑本工单相关测试（包含 L1 配置与生命周期测试）
mvn -B test -Pall-tests -pl deferx-spring-boot-autoconfigure -am \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dtest=DeferXWorkerAndRedisConfigTest,DeferXRedisWakeSubscriptionTest,LuaDeferXRedisIndexMutationTest,DeferXWorkerUnitTest,MySqlIssue10RedisRecoveryContainerTest,PostgresIssue10RedisIsolationContainerTest
```
