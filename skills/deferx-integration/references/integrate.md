# 接入步骤与注意点

先读本文件，再按目标语言打开 [scaffold.md](scaffold.md) 取代码模板。配置与公开 API 见 [config.md](config.md)。建表脚本在 [sql/](sql/)。

## 1. 先确认适不适合

DeferX 解决的是**同应用、同库内的延迟任务**（订单超时关单、预约释放这类“到期后按最新业务状态裁决”）。下列情况应劝退，不要硬接：

- 需要 Cron 表达式、自然日零点、跨应用投递或当通用消息队列
- 既不做 DB 最新状态校验、也不建业务侧防重机制（唯一键台账或原子占位），却要求“绝不能执行两次”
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
- 业务入口必须经 Spring Bean 代理，不能 `new` 出来调；外层 `@Transactional` 也不得经 `@Async` 或自建线程池异步调用 `schedule`/`reschedule`/`cancel`（切线程会脱离原事务）。
- 老代码补齐 `@Transactional` 接入 DeferX 时，应摘掉调度调用链上的 `@Async`，并把同方法内的缓存清理、搜索索引同步、即时短信/推送等非事务外部副作用移至 `TransactionSynchronizationManager.afterCommit`，避免长事务占连或回滚污染。
- 外层回滚后，业务行和 `deferx_task` 都应不存在这次写入。这是第一条要写的验证。

### AlreadyExists 不是任意 SQL 异常

- 只有活跃唯一键 `uk_deferx_task_active (event_type, active_key)` 冲突才变成 `AlreadyExists`。
- 业务表自己的主键冲突、死锁、超时原样抛出，不要翻译成 `AlreadyExists`。
- 示例里业务 `INSERT` 若先撞业务唯一约束，那是业务异常，不是 DeferX 结果。

### 监听幂等与事务边界

- **监听执行期间框架不持 DB 连接**：DeferX 的领取与回写是独立短事务，调用 `@DeferXListener` 前领取事务已提交。纯 DB 状态流转监听可按需加 `@Transactional`；**含外部 HTTP/短信/推送 IO 的监听严禁在方法级加 `@Transactional`**（发外部请求期间占 0 条 DB 连接，仅占 Worker 执行槽与每 `renew-interval` 的毫秒级续租短事务），局部 DB 写操作单独下沉为短事务。
- 租约过期、崩溃接管、重试都会再次进入监听；旧线程失权后也可能还在跑。
- 同任务重试用 `context.taskId()`；跨任务（终态后新建）用业务操作标识或原子状态条件。
- `claimToken` 每轮领取都变，不能当幂等键。
- 载荷是创建时快照。改期**不改载荷**。截止时间以业务表当前值为准，不要读 `event.expiresAt()` 来决定放不放。

#### 短信、推送等外部副作用：可选 Redis 限时防重

业务优先避免重复触达、能接受偶发漏发时，推荐在监听中用 Redis 原子占位。它独立于 `deferx.redis.enabled`，不需要开启框架唤醒加速。**占位和发送不是同一个原子操作，不能保证恰好一次。**

1. **发送前**执行 `SET <应用>:<环境>:dfx:dedup:<业务操作标识>:<渠道> <本次随机令牌> NX EX <秒数>`。同一次通知的重试复用键，不同提醒轮次、收件人和渠道分别占位。TTL 从占位时算，覆盖预计执行、重试和接管窗口；键过期或丢失后仍可能重发。
2. **未抢到**只说明键已存在。前一次可能还在发送，也可能占位后就崩溃了。直接正常返回会结束本次任务，只有允许漏发时才这样跳过。Redis 请求异常不能当成命中。
3. **发送成功**保留键至过期。仅在确认未发出且需要重试时，原子比对令牌并删除自己的占位（例如用 Lua），再抛出异常触发重试。不要无条件 `DEL`，否则旧线程可能删掉新执行者的占位。
4. **超时或结果不明**不要直接释放重发；按业务操作标识查下游结果或对账。若既不能漏发也不能重复，优先选支持幂等键的下游，配合持久化业务台账跟踪确认与补偿，不能只靠 Redis。

验证时模拟占位后崩溃、下游已受理但响应超时、旧线程在键过期重占后释放，分别检查漏发处理、重复触达和新占位是否保留。

### 改期 / 取消

- `reschedule` 只收绝对 `Instant`，只改时间，不改载荷、键、备注，不重置次数。
- **从覆盖式延时队列迁移（如 Redis 延时队列）**：旧队列“重复投递 = 覆盖”或“先删后加”的习惯不能直接映射成 `schedule`（命中活跃键返回 `AlreadyExists` 且不覆盖）。改期/提前触发入口应优先调用 `reschedule`，仅在返回 `NOT_FOUND` 或 `ALREADY_FINISHED` 时再补 `schedule`；不要机械地先 `cancel` 再 `schedule`。
- `ALREADY_CLAIMED`：正在处理，不能承诺延期成功；监听仍按 DB 最新状态裁决。
- `ALREADY_FINISHED` / `NOT_FOUND` 要有业务分支，不要当成成功。
- 更新业务截止时间与 `reschedule` 放进同一事务；非 `RESCHEDULED` 时显式决定回滚还是改由业务处理。

### 时间口径

- 相对延迟从**调用时读到的 DB 时间**起算，不是提交时间。外层事务很长时，计划时间不会跟着提交点后移。
- 交给 DeferX 的绝对时刻是 `Instant`（时间线上的一个点）。业务墙钟只在调用处显式按固定业务 `ZoneId`（如 `ZoneId.of("Asia/Shanghai")`）转一次，**禁止隐式依赖 `ZoneId.systemDefault()`**（避免本地东八区通过、UTC 的 CI Runner 或容器偏移），不要为此改业务表时区。
- 业务截止列沿用现有口径。无时区列的会话时区必须和写入同一口钟（东八区就继续东八区）；只改 JVM 时区不够。不要为了接入把整库改成 UTC。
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
7. **L1 事件编解码契约快测（Kotlin 工程必做）**：用不注册 `KotlinModule`、仅注册 `JavaTimeModule` 且开启 `FAIL_ON_NULL_FOR_PRIMITIVES` 的独立 `ObjectMapper` 校验全部 `@DeferXType` 事件往返与唯一 `@field:DeferXKey`，在单测阶段直接拦截漏写 `@JsonCreator` / `@param:JsonProperty` 的失误。
8. 若启用通知：队列饱和不阻塞 Worker 线程；丢弃可数；保留期内能按 `status=4` 对账。

流量、连接池、清理预算必须用目标环境和真实监听器测，本 Skill 里的压测数字只是审查对照，不是 SLA。

## 6. 交付时对接入方说清的实现边界

框架能保证：同事务写入、活跃唯一不覆盖且不污染外层事务、租约以 DB 时间为准、配置错误启动失败、Redis 离线走 DB 兜底。

框架不能保证：监听线程在租约过期后已经退出、外部副作用只发生一次、通知必达、零业务耗时压测吞吐等于生产容量。
