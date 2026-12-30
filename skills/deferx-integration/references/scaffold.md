# Java / Kotlin 接入参考

以下两种写法二选一。示例业务是预约超时释放；应用自己维护 `reservation(reservation_no, state, expires_at)`，其中 `reservation_no` 是主键且不跨预约复用。这不是新增的 DeferX 表或 DDL。应用使用同一自动装配的数据源和本地事务管理器，业务入口经 Spring Bean 代理调用，不能通过自调用绕过代理。安装对应版本 Starter 和 JDBC 依赖，先由迁移流程应用对应的 [MySQL](sql/deferx-mysql.sql) 或 [PostgreSQL](sql/deferx-postgresql.sql) 权威 DDL。

**时间口径**：交给 DeferX 的必须是 `Instant` 或 `Duration`。业务墙钟（如北京时间 18:00）只在调用 `schedule` / `reschedule` 时转成 `Instant`，不要为此把业务表或连接会话改成 UTC。业务截止列沿用现有口径；监听里「截止 vs 当前时间」必须和写入同一口钟。下面示例为自洽，业务列写成 UTC `LocalDateTime`、用 `LOCALTIMESTAMP(3)` 比较——这是示例自己的钟，已有东八区列不要照抄 `ZoneOffset.UTC` 和 `SET time_zone`。

## Java 17：事件、同事务调度、同步监听

`ReservationTimeouts.java`：

```java
package example.reservation;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;

@Service
public class ReservationTimeouts {
    @DeferXType("reservation.timeout.release")
    public record ReleaseReservation(@DeferXKey String reservationNo) {}

    private final JdbcTemplate jdbc;
    private final DeferXScheduler scheduler;

    public ReservationTimeouts(JdbcTemplate jdbc, DeferXScheduler scheduler) {
        this.jdbc = jdbc;
        this.scheduler = scheduler;
    }

    @Transactional
    public ScheduleResult reserve(String reservationNo, Instant expiresAt) {
        jdbc.update("INSERT INTO reservation (reservation_no, state, expires_at) VALUES (?, 'HELD', ?)",
                reservationNo, LocalDateTime.ofInstant(expiresAt, ZoneOffset.UTC));
        return scheduler.schedule(new ReleaseReservation(reservationNo), expiresAt);
    }

    @DeferXListener
    @Transactional
    public void release(ReleaseReservation event) {
        jdbc.update("""
                UPDATE reservation SET state = 'RELEASED'
                WHERE reservation_no = ? AND state = 'HELD' AND expires_at <= LOCALTIMESTAMP(3)
                """, event.reservationNo());
    }
}
```

## Kotlin/JVM 17：同一契约，不依赖 Starter 加载 KotlinModule

`ReservationTimeouts.kt`（选择此实现时不要另注册同事件类型的 Java 监听）：

```kotlin
package example.reservation

import com.fasterxml.jackson.annotation.JsonCreator
import com.fasterxml.jackson.annotation.JsonProperty
import io.github.codingox.deferx.DeferXKey
import io.github.codingox.deferx.DeferXListener
import io.github.codingox.deferx.DeferXScheduler
import io.github.codingox.deferx.DeferXType
import io.github.codingox.deferx.ScheduleResult
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset

@DeferXType("reservation.timeout.release")
data class ReleaseReservation @JsonCreator constructor(
    @field:DeferXKey @param:JsonProperty("reservationNo") val reservationNo: String,
)

@Service
open class ReservationTimeouts(private val jdbc: JdbcTemplate, private val scheduler: DeferXScheduler) {
    @Transactional
    open fun reserve(reservationNo: String, expiresAt: Instant): ScheduleResult {
        jdbc.update("INSERT INTO reservation (reservation_no, state, expires_at) VALUES (?, 'HELD', ?)",
            reservationNo, LocalDateTime.ofInstant(expiresAt, ZoneOffset.UTC))
        return scheduler.schedule(ReleaseReservation(reservationNo), expiresAt)
    }

    @DeferXListener
    @Transactional
    open fun release(event: ReleaseReservation) {
        jdbc.update("""
            UPDATE reservation SET state = 'RELEASED'
            WHERE reservation_no = ? AND state = 'HELD' AND expires_at <= LOCALTIMESTAMP(3)
        """.trimIndent(), event.reservationNo)
    }
}
```

- Kotlin 的业务标识显式注解到 backing field，字段名与 `@param:JsonProperty` 名称一致；有嵌套事件对象时也显式标注各构造参数。事务类与方法用 `open`，或由应用验证 `kotlin-spring`/all-open 确实使其可代理。不要试图用应用侧 `ObjectMapper` 配置改变 Starter 私有 mapper。
- `ScheduleResult.Created` 不代表外层事务已经提交；`ScheduleResult.AlreadyExists` 不返回任务 ID、不覆盖活跃任务，也不会令外层事务回滚。示例的业务 `INSERT` 自有主键约束；重复调用业务入口可能先遇到业务唯一冲突，这不是 DeferX 的 `AlreadyExists`。业务重复提交按应用自己的规则处理，不把任意 SQL 异常翻译为该结果。
- `UPDATE` 的条件就是对 DB **最新**业务事实的原子复核；影响 0 行可能表示已释放或已确认，这时正常返回。若仍为 `HELD` 且未到期，正常返回不会自动获得下一次投递：须核对 DB 会话时区、时间精度和延期路径，并确认新的截止时间有后续触发。示例只做 DB 内部状态迁移；若扩展外部副作用，单任务重试可用 `DeferXContext.taskId()`，跨任务用业务操作标识及唯一约束、下游幂等机制或可靠业务台账。不要把 `claimToken` 或单次 `SELECT` 当成防重。
- 若增加延期入口，应把更新业务截止时间与 `reschedule(..., Instant)` 放在同源事务内，显式决定非 `RESCHEDULED` 的返回如何处理（例如回滚这次延期并交由业务决策）。`ALREADY_CLAIMED` 时不能假定有新一轮投递；不要提交更晚截止时间却没有后续触发路径。即使改期成功，监听也从 DB 读取当前业务事实，不使用旧载荷或 `scheduledAt` 快照代替业务截止时间。

## 可选模式：外部副作用（通知 / 短信 / Webhook）无事务监听 + 业务幂等占位

DeferX 在进入监听前已提交领取短事务，框架本身不持有 DB 连接。对包含外部网络 IO 的提醒类监听，**不要在监听方法上加 `@Transactional`**，避免发外部请求期间长时间占着连接池；改为“先查 DB 最新状态与时间窗口 + 稳定业务键随机令牌原子占位 + 仅确认未发出时原子比对令牌释放”（完整边界见 [integrate.md](integrate.md)）：

```kotlin
@Component
open class ReminderListener(
    private val bizRepo: BizRepository,
    private val dedup: NoticeDedupStore, // Redis SET key token NX EX + Lua 比对令牌释放，或持久化唯一键台账
    private val gateway: ExternalNoticeGateway,
) {
    @DeferXListener(maxAttempts = 3, initialBackoff = "15s", maxBackoff = "1m")
    open fun onRemind(event: BizRemindEvent, context: DeferXContext) {
        val latest = bizRepo.findById(event.bizId) ?: return
        // 按 DB 最新状态与时间窗口裁决（含并发改期延后防提前触发）
        if (!latest.isWaitingRemind() || latest.isRescheduledFarther()) return

        val dedupKey = "remind:${event.bizId}"
        val token = UUID.randomUUID().toString()
        if (!dedup.tryAcquire(dedupKey, token)) return
        try {
            gateway.send(latest, context.taskId())
        } catch (ex: ConfirmedNotSentException) {
            // 仅确认未发出且需重试时原子比对令牌释放；超时或结果不明不直接删占位
            dedup.releaseIfMatches(dedupKey, token)
            throw ex
        }
    }
}
```

## 可选：最终失败通知外移（Java / Kotlin 均可使用）

下例为 JVM 配置，可放在 Java 源集中供 Java 或混编 Kotlin 工程使用。纯 Kotlin 工程可采用下方等价 Bean。应用实现 `FailureAlertSink` 并注入 Bean；在执行器线程内做有超时的外部调用，只传递必要的脱敏字段，不重新读取并外发原始业务载荷。队列尺寸为示例，不是容量建议。

`FailureAlerts.java`：

```java
package example.reservation;

import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.TerminalFailureCategory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

@Configuration(proxyBeanMethods = false)
public class FailureAlerts {
    public interface FailureAlertSink {
        void send(UUID taskId, TerminalFailureCategory category);
    }

    public static final class AlertDispatcher {
        private final AtomicInteger threadSeq = new AtomicInteger(0);
        private final LongAdder dropped = new LongAdder();
        private final ThreadPoolExecutor pool = new ThreadPoolExecutor(
                1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(128),
                r -> {
                    Thread t = new Thread(r, "deferx-alert-" + threadSeq.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                },
                (task, executor) -> dropped.increment());

        public boolean submit(Runnable task) {
            if (pool.isShutdown()) {
                dropped.increment();
                return false;
            }
            long before = dropped.sum();
            pool.execute(task);
            return dropped.sum() == before;
        }
        public void shutdown() { pool.shutdown(); }
        public long droppedCount() { return dropped.sum(); }
    }

    @Bean(destroyMethod = "shutdown")
    public AlertDispatcher reservationAlertDispatcher() {
        return new AlertDispatcher();
    }

    @Bean
    public DeferXTerminalFailureNotifier reservationFailureNotifier(AlertDispatcher dispatcher, FailureAlertSink sink) {
        return event -> dispatcher.submit(() -> {
            // 异步发送内部捕获异常并按环境控制外发（非生产仅记脱敏日志）
            try {
                sink.send(event.taskId(), event.category());
            } catch (RuntimeException ignored) {
                // 记录脱敏告警发送失败日志，保留期内以 DB status=4 对账
            }
        });
    }
}
```

`FailureAlerts.kt`（纯 Kotlin 替代）：

```kotlin
package example.reservation

import io.github.codingox.deferx.DeferXTerminalFailureNotifier
import io.github.codingox.deferx.TerminalFailureCategory
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import java.util.UUID
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.LongAdder

@Configuration(proxyBeanMethods = false)
class FailureAlerts {
    fun interface FailureAlertSink {
        fun send(taskId: UUID, category: TerminalFailureCategory)
    }

    class AlertDispatcher {
        private val threadSeq = AtomicInteger(0)
        private val dropped = LongAdder()
        private val pool = ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS, ArrayBlockingQueue<Runnable>(128),
            { runnable -> Thread(runnable, "deferx-alert-${threadSeq.incrementAndGet()}").apply { isDaemon = true } },
            { _, _ -> dropped.increment() },
        )

        fun submit(task: Runnable): Boolean {
            if (pool.isShutdown) {
                dropped.increment()
                return false
            }
            val before = dropped.sum()
            pool.execute(task)
            return dropped.sum() == before
        }
        fun shutdown() = pool.shutdown()
        fun droppedCount(): Long = dropped.sum()
    }

    @Bean(destroyMethod = "shutdown")
    fun reservationAlertDispatcher() = AlertDispatcher()

    @Bean
    fun reservationFailureNotifier(
        dispatcher: AlertDispatcher, sink: FailureAlertSink,
    ): DeferXTerminalFailureNotifier = DeferXTerminalFailureNotifier { event ->
        dispatcher.submit {
            // 异步发送内部捕获异常并按环境控制外发（非生产仅记脱敏日志）
            runCatching { sink.send(event.taskId(), event.category()) }
        }
    }
}
```

回调在 Worker 收尾路径同步触发，外移后的通知仍是 at-most-once、尽力通知。禁止 `CallerRunsPolicy`、阻塞入队、等待 Future；示例拒绝处理仅做内存计数并丢弃。通知专用 Bean 不暴露 `Executor`，避免改变 Boot 默认的业务异步路由。应用需导出 `droppedCount()` 的低基数统计、监测异步发送失败，在保留期内以 DB `status=4` 和发送台账对账；不宣称必达，也不手改任务表补偿。

## 最小配置与验证

可以完全不配置 `deferx.*`，以纯 DB 默认值运行；如果希望明确表达不使用 Redis：

```yaml
deferx:
  redis:
    enabled: false
```

- JDBC 连接池属于应用配置（Spring Boot/HikariCP），不是 `deferx.*`。如需启用 Redis，默认加 `spring-boot-starter-data-redis` 并提供唯一或 `@Primary` 的连接工厂（已验证 Lettuce 与 Redisson；`RedissonConnectionFactory` 的唤醒订阅透明走原生 `RTopic`，无需额外引入 Lettuce 或配置项）、应用与环境隔离的前缀；DB 仍兜底。不要同时挂 `DeferXRedisAcceleratorFactory` 与 `DeferXRedisConnectionProvider`。`managed(...)` 的工厂绝不能再注册成容器 `RedisConnectionFactory` Bean（否则启动快失败，且会挤掉 `RedisAutoConfiguration`）；已是容器 Bean 的走 `shared(...)`。业务工厂可以和 Tier 1 共存。无 Spring Data Redis 时只能用 `DeferXRedisAccelerator*`，不要引用 `DeferXRedisConnectionProvider`。Micrometer 需类路径依赖及应用 `MeterRegistry` Bean。
- 执行接入工程的编译与代理校验，在隔离的目标方言库中验证事务提交/回滚、活跃重复、幂等更新与改期。验证监听比较与业务列同一口钟（本示例用 UTC 会话和 UTC `LocalDateTime`；已有东八区列就按东八区验，不要改成 UTC 再接入）。复验截止前不更新、到期后更新。上述片段不是完整应用；验证项与容量边界见 [integrate.md](integrate.md) 和 [config.md](config.md)，运行时对不上号见 [troubleshoot.md](troubleshoot.md)。
