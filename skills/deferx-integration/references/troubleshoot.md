# 排障手册

先分流，再查关键字。不要一上来改配置或改任务表。

```text
起不来？ → 第 1 节（启动快失败）
能起来但不调度 / 到期不跑 / 重复执行 / Redis / 最终失败 → 第 2 节
只想看库里现在怎样 → 第 3 节只读 SQL
想“修”任务行 → 先看第 4 节禁止项
```

查询前把会话时区打到 UTC（MySQL `SET time_zone = '+00:00'`，PostgreSQL `SET TIME ZONE 'UTC'`）。

## 1. 启动失败

Starter 在启动期抛 `IllegalStateException`（或监听注册异常），**不会静默跳过**。按日志原文对表：

| 日志关键字（截一段即可） | 原因 | 处置 |
| --- | --- | --- |
| `当前类路径缺少必需的 Spring JDBC` | 启用了 Starter 但没有 JDBC | 加 `spring-boot-starter-jdbc`，或 `deferx.enabled=false` |
| `未找到可用的 DataSource` / `PlatformTransactionManager` | 缺 Bean | 配唯一数据源和本地事务管理器 |
| `找到多个候选 DataSource` / 多个事务管理器 | 多候选无 `@Primary` | 标 `@Primary` 或合并；V1 不支持动态路由 |
| `不支持非 JDBC 本地事务管理器` / `绑定的 DataSource 引用不一致` | 不是同源 JDBC 事务 | 用绑定同一 `DataSource` 的 `DataSourceTransactionManager` |
| `不支持的数据库方言` | 不是 MySQL / PostgreSQL | V1 只支持这两种 |
| `校验任务表 deferx_task 失败` / `初始化探测 DataSource 失败` | 没建表、缺列、连错库、账号无 `SELECT` | 对**当前 JDBC URL 指向的库**执行本 Skill 的权威 DDL；不要 `CREATE TABLE IF NOT EXISTS` 掩盖缺列 |
| `事件类型 [X] 重复注册监听` | 同一应用里同名事件两个监听 | 每个 `@DeferXType` 只留一个方法 |
| `必须为 public` / `不能为 static` / `返回类型必须为 void` / `参数签名非法` / `@Async` | 监听契约不符 | `public` 非静态同步 `void`，参数 `(Event)` 或 `(Event, DeferXContext)`，去掉 `@Async` |
| `无法通过当前 Spring 代理调用` / `必须声明唯一的 @DeferXType` / 多个 `@DeferXKey` | 代理或事件声明问题 | 暴露接口方法；一个类型、最多一个键；键类型限 `String`/`int`/`Integer`/`long`/`Long`/`UUID` |
| `concurrency 必须 >= 1` / `max-duration 不得小于 lease-duration` / `retry.*` 非法 / `cleanup.*` 非法 | 配置越界 | 对照 [config.md](config.md) 改成合法正值；失败保留期可以是 `never` |
| `Redis 加速已启用...缺少必需的 Spring Data Redis` | 开了 Redis、没有 `DeferXRedisAcceleratorFactory`，且类路径无 Spring Data Redis | 加 `spring-boot-starter-data-redis` 并提供工厂，或提供唯一 `DeferXRedisAcceleratorFactory`，或把 `deferx.redis.enabled` 设回 `false` |
| `需要唯一可选的 RedisConnectionFactory` | 走默认档时 0 个或多个工厂、且没有 SPI | 唯一 Bean 或 `@Primary`（`@Primary` 只消歧业务工厂），否则关 Redis |
| `需要唯一 DeferXRedisAcceleratorFactory` | AcceleratorFactory 多于 1 个 | 只留一个；禁止用 `@Primary` 消歧 SPI |
| `需要唯一 DeferXRedisConnectionProvider` | Provider 多于 1 个 | 只留一个；禁止用 `@Primary` 消歧 SPI |
| `不能同时注册 DeferXRedisAcceleratorFactory 与 DeferXRedisConnectionProvider` | 两类并存 | 二选一 |
| `managed(...) 的工厂不得再注册为容器 Bean` | `managed` 入参已是容器 Bean | 改 `shared(...)`，或不要把该工厂注册成 Bean |
| `DeferXRedisAcceleratorFactory.create 不得返回 null` | Factory.create 返回 null | 返回非空加速器 |
| `Redis 加速需要有效的 deferx.redis.prefix` | 前缀解析不出来 | 显式配同组一致的 `deferx.redis.prefix` |
| 启动成功但一调 Scheduler 就 `deferx.enabled=false` | 全局关闭 | 设计如此：禁用时 Bean 仍可注入，调用必失败，且不探测 DB |

表在但缺列/旧 DDL，同样是 `校验任务表 deferx_task 失败`。`deferx.enabled=false` 时不探测表、不扫监听、不启后台线程。

多个 `MeterRegistry` 且都无 `@Primary` 只打 WARN、跳过指标桥接，**不阻断启动**。

## 2. 运行时现象

### 2.1 `schedule()` 返回 `AlreadyExists`

同事件类型 + 同业务标识已有 `status IN (0,1)` 的任务。这次调用什么都没覆盖，外层事务也没被标记回滚。

- 只想推迟：`reschedule`，不要再 `schedule`。
- 确认是不是业务自己的唯一约束先炸了——那不是 `AlreadyExists`。
- 无键事件（没 `@DeferXKey`）不走这条去重。

### 2.2 任务到期了却一直不执行

按顺序核对，不要跳：

1. **创建事务提交了吗？** `Created` 在外层提交前查不到。未提交的任务对 Worker 不存在。
2. **看的是 `execute_at` 不是 `scheduled_at`。** 重试退避只后移 `execute_at`。对照 **DB 时间**。
3. **`status=0` 且 `execute_at` 已到：** 是否至少一台副本 `deferx.worker.enabled=true`？扫描间隔是否被显式配得过大？执行槽是否满（监听卡住）？连接池是否在等连接？
4. **`status=1`：** 已被领取。看监听耗时和 `lease_until`。租约过期由恢复循环处理，不要手工改回 `PENDING`。
5. **Redis 已启用但前缀不一致：** 唤醒可能漏，但 DB 兜底仍应在 `scan-interval` 内扫到。完全不跑更可能是 Worker 关闭或槽满。

满槽不再领取：查 `deferx-worker` 线程栈，区分监听外部调用卡住 vs 通知回调同步 IO。租约到期**不会**打断业务线程。

### 2.3 监听执行了两次（或看起来重复扣减）

这是预期语义，不是框架 bug。活跃去重限制的是**创建次数**，不保证业务动作只做一次。

- 关单/释放必须 `UPDATE ... WHERE 状态=待处理 AND 截止时间<=当前DB时间`。
- 同任务重试：`context.taskId()` + 唯一约束/台账。
- 终态后再 `schedule` 是新 `taskId`，跨任务防重靠业务键。

### 2.4 Redis 掉线 / 开启失败

| 情况 | 行为 |
| --- | --- |
| 运行中断连、暂停 | 自动回退 DB 扫描，任务不丢；可能变慢。不需要手工补 ZSET |
| 启动时无可用接入源（缺依赖且无 AcceleratorFactory / Factory·Provider 冲突 / `managed` 入参是容器 Bean / 前缀无效） | **启动失败**（与运行中掉线不同） |
| 日志 `DeferX Redis 索引同步失败，DB 任务已提交` | DB 已成功，仅索引没写上；忽略索引，靠 DB 兜底。该 WARN **不承诺脱敏** |

不要为了“看起来更快”打开 Redis。中小流量、单副本、到期分散 → 保持默认关闭。

### 2.5 最终失败（`status=4`）之后

`status=4` 表示不再自动重试，**不代表业务没发生过**（旧线程可能已经对外发过请求）。

1. 用 `taskId`（日志 `event=deferx.task.terminal_failed` 或通知事件）只读核对任务行：`status` 必须已经是 `4`。
2. 到业务库核对当前状态和外部副作用。
3. 目标已达成 → 不补偿。仍需执行 → 走授权业务入口，或用当前业务数据重新 `schedule()`（新 `taskId`）。
4. 没收到通知 ≠ 没有失败。以 DB 为准对账。

`last_error` 是脱敏短摘要，不是根因全文，也不是公开契约文案。

### 2.6 积压（到期未领持续变多）

止血顺序：确认有副本在消费 → 查 DB CPU/锁等待/连接池 pending → 查监听是否变慢占满槽 → 多副本同秒洪峰才考虑开 Redis。不要调大 `concurrency` 硬扛下游。禁止删活跃行清积压。

## 3. 只读定位 SQL

应用账号即可。不要在排查时对 `deferx_task` 做 `UPDATE`/`DELETE`。

到期未领（MySQL）：

```sql
SELECT COUNT(*) AS due_backlog
FROM deferx_task
WHERE status = 0 AND execute_at <= UTC_TIMESTAMP(3);
```

到期未领（PostgreSQL，会话已 `SET TIME ZONE 'UTC'`）：

```sql
SELECT COUNT(*) AS due_backlog
FROM deferx_task
WHERE status = 0 AND execute_at <= CURRENT_TIMESTAMP;
```

领取中且租约已过期：把条件改成 `status = 1 AND lease_until <= <同上的当前时间>`。

按业务标识找活跃任务（`event_type` 存的是 UTF-8 字节）：

```sql
SELECT id, status, scheduled_at, execute_at, attempts, max_attempts, last_error, finished_at
FROM deferx_task
WHERE event_type = CAST('order.timeout.close' AS BINARY)  -- MySQL；PG 用 convert_to('order.timeout.close','UTF8')
  AND business_key = 'REPLACE_ME'
  AND status IN (0, 1);
```

最近最终失败：

```sql
SELECT id, event_type, attempts, max_attempts, last_error, finished_at
FROM deferx_task
WHERE status = 4
ORDER BY finished_at DESC, id DESC
LIMIT 20;
```

`status`：`0` PENDING，`1` PROCESSING，`2` SUCCESS，`3` CANCELLED，`4` FAILED。

## 4. 明确禁止

- `UPDATE deferx_task SET status=0`、清空 `attempts`/`finished_at`、把失败改回待执行
- 复制旧 `payload` 绕过 `schedule()` 重插
- 向 Redis ZSET 手工加成员或改分值“重放”
- 把“没收到回调 / 告警没响”当成“没有最终失败”
- 建议接入方改 Starter 内部类或新增第 20 项 `deferx.*` 配置

补偿只通过业务入口或新任务。框架不提供通用重放。
