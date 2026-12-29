# 接入步骤与注意点

先读本文件，再按目标语言打开 [scaffold.md](scaffold.md) 取代码模板。配置与公开 API 见 [config.md](config.md)。建表脚本在 [sql/](sql/)。

## 1. 先确认适不适合

DeferX 解决的是**同应用、同库内的延迟任务**（订单超时关单、预约释放这类“到期后按最新业务状态裁决”）。下列情况应劝退，不要硬接：

- 需要 Cron 表达式、自然日零点、跨应用投递或当通用消息队列
- 业务监听无法做成幂等条件更新，又要求“绝不能执行两次”
- 要求最终失败通知 100% 必达（通知是 at-most-once，要对账 DB `status=4`）
- 希望 Starter 自动建表，或滚动发布时动态改业务标识字段

## 2. 前置条件

| 项 | 要求 |
| --- | --- |
| 运行时 | Java 17、Spring Boot 3.0.x～3.5.x |
| 依赖 | `deferx-spring-boot-starter` + 应用已有的 Spring JDBC（Starter **不传递** `spring-boot-starter-jdbc`） |
| 数据源 | 唯一可匹配的 `DataSource` + 绑定它的本地 `ResourceTransactionManager`（如 `DataSourceTransactionManager`）；多候选需 `@Primary` |
| 数据库 | MySQL 5.7.44+ / 8.0（InnoDB、utf8mb4、严格模式）或 PostgreSQL 15（UTF8） |
| 建表 | 接入方迁移流程在启用 Starter **之前**执行本目录权威 DDL；禁止 Hibernate/Flyway 自造变体、禁止启动期自动建表 |

Maven：

```xml
<dependency>
    <groupId>io.github.codingox</groupId>
    <artifactId>deferx-spring-boot-starter</artifactId>
    <version>${deferx.version}</version>
</dependency>
```

版本号换成目标工程实际使用的发行版。Gradle 同坐标。Kotlin 工程不需要为 DeferX 另加 `KotlinModule`；事件绑定见 scaffold 的 Kotlin 示例。

## 3. 接入顺序（按这个做，不要跳）

### ① 建表

按方言原样执行 [sql/deferx-mysql.sql](sql/deferx-mysql.sql) 或 [sql/deferx-postgresql.sql](sql/deferx-postgresql.sql)。应用账号至少 `SELECT/INSERT/UPDATE`；启用清理的实例还要 `DELETE`。启动探测是 `SELECT ... WHERE 1=0`，只证明表和列在，不证明索引被改对。

### ② 定义事件

稳定的 `@DeferXType("业务.动作")`，不要用 Java 全限定类名。有业务去重要求时用一个 `@DeferXKey`（`String` / `int`/`Integer` / `long`/`Long` / `UUID`）。键的有无、字段位置、类型和编码都是持久化契约，发布后不能悄悄改（见下文「事件契约（C1）」）。

### ③ 同事务调度

在可代理的 Spring Bean 上，先写业务行，再 `scheduler.schedule(event, delayOrInstant)`。外层已有同源本地事务则加入；没有则 Starter 自开短事务。区分：

- `ScheduleResult.Created`：任务行已写入**当前事务**，外层提交后才生效；提交前不要拿 `taskId` 去别的连接查。
- `ScheduleResult.AlreadyExists`：同事件类型 + 同业务标识已有活跃任务；**不覆盖、不返回 ID、不把外层事务标 rollback-only**。要改期用 `reschedule`，不要再 `schedule`。

### ④ 同步幂等监听

Spring Bean 的 `public`、非 `static`、同步 `void`/`Unit` 方法，签名 `(Event)` 或 `(Event, DeferXContext)`。禁止 `@Async`。方法体内按**当前 DB 业务事实**做条件更新（状态 + 最新截止时间）；影响 0 行就正常返回。明确不可重试时抛 `NonRetryableDeferXException`。

### ⑤ 启动核对

任意配置/监听/表结构/依赖错误都会启动失败，不会静默降级。能起来且 `schedule` 不抛 `deferx.enabled=false`，才算装配成功。排障关键字见 [troubleshoot.md](troubleshoot.md)。

### ⑥ 可选能力，用户没点名就不要加

- Redis：新接入默认纯 DB。用户点名时默认 `deferx.redis.enabled=true` + 可解析前缀 + 唯一或 `@Primary` 的 `RedisConnectionFactory`（已验证 Lettuce / Redisson）。解析顺序：唯一 `DeferXRedisAcceleratorFactory` → 唯一 `DeferXRedisConnectionProvider`（`shared` / `managed`） → 唯一或 `@Primary` 的工厂。Factory 与 Provider 多于 1 个或两类并存一律快失败，`@Primary` 不消歧 SPI。`managed(...)` 的工厂**绝不能再注册成容器 `RedisConnectionFactory` Bean**（否则启动快失败，且会挤掉 `RedisAutoConfiguration`）；已是容器 Bean 的走 `shared(...)`。业务工厂可以和 Tier 1 共存。只有「要隔离 / 不要 Spring Data Redis」才给原生 SPI：实现方抛异常才由框架每 1s 重试；句柄返回后重连归实现方，**重新订阅成功后须回调 `onSubscribed`**。中小流量继续纯 DB。
- Micrometer：类路径有 `MeterRegistry` 才桥接；不是接入必选项。
- 最终失败通知：实现 `DeferXTerminalFailureNotifier`，回调里只向**有界**池非阻塞提交，禁止 `CallerRunsPolicy`。

可以完全不写 `deferx.*`，按默认纯 DB 跑。想显式关闭 Redis：

```yaml
deferx:
  redis:
    enabled: false
```

JDBC 池用应用自己的 `spring.datasource.hikari.*`，不要发明 `deferx.datasource.*`。

## 4. 接入时必须盯住的点

### 事务代理

- Java 自调用、Kotlin `final` 方法会绕过 `@Transactional`，业务行和任务行会不在一个事务里。Kotlin 类/方法用 `open`，或确认 `kotlin-spring`/all-open 已生效。
- 业务入口必须经 Spring Bean 代理，不能 `new` 出来调。
- 外层回滚后，业务行和 `deferx_task` 都应不存在这次写入。这是第一条要写的验证。

### AlreadyExists 不是任意 SQL 异常

- 只有活跃唯一键 `uk_deferx_task_active (event_type, active_key)` 冲突才变成 `AlreadyExists`。
- 业务表自己的主键冲突、死锁、超时原样抛出，不要翻译成 `AlreadyExists`。
- 示例里业务 `INSERT` 若先撞业务唯一约束，那是业务异常，不是 DeferX 结果。

### 监听幂等

- 租约过期、崩溃接管、重试都会再次进入监听；旧线程失权后也可能还在跑。
- 同任务重试用 `context.taskId()`；跨任务（终态后新建）用业务操作标识或原子状态条件。
- `claimToken` 每轮领取都变，不能当幂等键。
- 载荷是创建时快照。改期**不改载荷**。截止时间以业务表当前值为准，不要读 `event.expiresAt()` 来决定放不放。

### 改期 / 取消

- `reschedule` 只收绝对 `Instant`，只改时间，不改载荷、键、备注，不重置次数。
- `ALREADY_CLAIMED`：正在处理，不能承诺延期成功；监听仍按 DB 最新状态裁决。
- `ALREADY_FINISHED` / `NOT_FOUND` 要有业务分支，不要当成成功。
- 更新业务截止时间与 `reschedule` 放进同一事务；非 `RESCHEDULED` 时显式决定回滚还是改由业务处理。

### 时间口径

- 相对延迟从**调用时读到的 DB 时间**起算，不是提交时间。外层事务很长时，计划时间不会跟着提交点后移。
- 业务截止时间列若用无时区类型，会话时区须与写入口径一致（推荐连接初始化设 UTC：MySQL `SET time_zone = '+00:00'`，PostgreSQL `SET TIME ZONE 'UTC'`）。只改 JVM 时区不够。
- 任务表：MySQL 是 UTC `DATETIME(3)`；PostgreSQL 是 `TIMESTAMPTZ(3)`。不要和业务表的无时区列混为一谈。

### 事件契约（C1）

同一 `event_type` 仍有活跃任务或新旧副本可能共存时，禁止：删掉/移动 `@DeferXKey`、改键类型、改大小写/编码规则。兼容变更只允许新增可选 JSON 字段。破坏性变更必须：停旧写入 → 排空活跃任务 → 退出旧副本 → 再启用新规则。

### 键的空值语义（容易踩）

- 未声明 `@DeferXKey` = 无键任务，不参与活跃去重；不能按键 `reschedule`/`cancel`/`find`。
- 声明了键但值为 `null`：`schedule` 抛 `IllegalArgumentException`，不写表。
- 空串 `""` 是合法 `String` 键，会占用活跃唯一约束。

### Kotlin 序列化

- `@field:DeferXKey` 打在 backing field 上；`@param:JsonProperty` 名称与字段名一致。
- 不要试图改应用侧 `ObjectMapper` 来迁就 DeferX——Starter 用私有 mapper。

### 通知回调

- 在 Worker 收尾线程同步调用。直接发 HTTP/邮件会占执行槽。
- 队列满要丢弃并可观测，事后用 DB `status=4` 对账；不宣称必达。

## 5. 验证清单（接入方自己跑）

生成脚手架时把下面几条写成待办，标明哪些已跑、哪些未跑：

1. 外层事务回滚 → 业务行和任务行都没有这次插入。
2. 同键再 `schedule` → `AlreadyExists`，原任务时间/载荷不变，外层事务仍能提交。
3. 监听重复投递 / 业务已完成 → 条件更新 0 行，方法正常返回，任务可进 `SUCCESS`。
4. 先改期再到期 → 监听按业务表**新**截止时间裁决，不按旧载荷提前释放。
5. `ALREADY_CLAIMED` / `NOT_FOUND` 有明确处理，没有把失败当成功提交。
6. 连接会话非 UTC 时，到期前后的条件更新仍然正确（若业务列是无时区类型）。
7. 若启用通知：队列饱和不阻塞 Worker 线程；丢弃可数；保留期内能按 `status=4` 对账。

流量、连接池、清理预算必须用目标环境和真实监听器测，本 Skill 里的压测数字只是审查对照，不是 SLA。

## 6. 交付时对接入方说清的实现边界

框架能保证：同事务写入、活跃唯一不覆盖且不污染外层事务、租约以 DB 时间为准、配置错误启动失败、Redis 离线走 DB 兜底。

框架不能保证：监听线程在租约过期后已经退出、外部副作用只发生一次、通知必达、零业务耗时压测吞吐等于生产容量。
