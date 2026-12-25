package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.metrics.MicrometerDeferXMetricsBridge;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerObservability;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ADR-0019 双库抽象容器测试：
 * 验证可选 Micrometer 桥接按 {@code event_type} 拆分成功时延、
 * 重试 PENDING 期间不误报、三类最终失败同步触发多 Notifier 且异常隔离、
 * 脱敏载荷与低基数标签边界。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Tag("container")
@Timeout(60)
abstract class AbstractAdr0019ObservabilityAndNotifierContainerTest {

    protected static final short STATUS_SUCCESS = 2;
    protected static final short STATUS_FAILED = 4;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(25);

    private static final String SECRET_PAYLOAD = "ADR19_SECRET_PAYLOAD_999";
    private static final String SECRET_BIZ_KEY = "ADR19_BIZ_KEY_SECRET_888";
    private static final String SECRET_REMARK = "ADR19_REMARK_SECRET_777";
    private static final String SECRET_RAW_EX = "ADR19_RAW_EX_MSG_SECRET_666";

    private HikariDataSource workerPool;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private SimpleMeterRegistry meterRegistry;
    private RecordingObserver observer;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract short readStatus(Connection conn, UUID taskId) throws SQLException;

    protected abstract Instant readDbNow(Connection conn) throws SQLException;

    protected abstract void insertExpiredProcessing(
            Connection conn, UUID taskId, String eventType, String businessKey, String payload,
            String remark, int attempts, int maxAttempts, Instant expiredAt) throws SQLException;

    protected abstract String dbLabel();

    @BeforeEach
    void resetState() throws SQLException {
        ListenerState.reset();
        NotifierState.reset();
        observer = new RecordingObserver();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @AfterEach
    void stopApp() {
        if (context != null) {
            context.close();
            context = null;
        }
        if (workerPool != null) {
            workerPool.close();
            workerPool = null;
        }
        deferX = null;
        worker = null;
        meterRegistry = null;
    }

    @Test
    void shouldSplitScheduledToFinishedMetricsByEventType() throws SQLException {
        startApp();
        Instant dbNow;
        try (Connection conn = openIndependentConnection()) {
            dbNow = readDbNow(conn);
        }

        ScheduleResult alphaRes = deferX.schedule(
                new AlphaEvent(SECRET_BIZ_KEY + "_A1", SECRET_PAYLOAD),
                dbNow.minusSeconds(3), SECRET_REMARK);
        ScheduleResult betaRes = deferX.schedule(
                new BetaEvent(SECRET_BIZ_KEY + "_B1", SECRET_PAYLOAD),
                dbNow.minusSeconds(6), SECRET_REMARK);
        UUID alphaId = ((ScheduleResult.Created) alphaRes).taskId();
        UUID betaId = ((ScheduleResult.Created) betaRes).taskId();

        awaitStatus(alphaId, STATUS_SUCCESS);
        awaitStatus(betaId, STATUS_SUCCESS);
        awaitCondition(() -> {
            var map = worker.observabilitySnapshot().scheduledToFinishedStatsByEventType();
            return map.containsKey("ADR0019_ALPHA") && map.containsKey("ADR0019_BETA");
        }, "等待双事件类型成功时延观测完成");

        WorkerObservability.Snapshot snap = worker.observabilitySnapshot();
        var alphaStats = snap.scheduledToFinishedStatsByEventType().get("ADR0019_ALPHA");
        var betaStats = snap.scheduledToFinishedStatsByEventType().get("ADR0019_BETA");
        assertThat(alphaStats.count()).isEqualTo(1L);
        assertThat(betaStats.count()).isEqualTo(1L);
        assertThat(snap.scheduledToFinishedStats().count()).isEqualTo(2L);
        assertThat(snap.scheduledToFinishedStats().totalMillis())
                .isEqualTo(alphaStats.totalMillis() + betaStats.totalMillis());

        assertThat(meterRegistry.get("deferx.task.success")
                .tag("event_type", "ADR0019_ALPHA").counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("deferx.task.success")
                .tag("event_type", "ADR0019_BETA").counter().count()).isEqualTo(1.0);

        Timer alphaTimer = meterRegistry.get("deferx.task.scheduled_to_finished")
                .tag("event_type", "ADR0019_ALPHA").timer();
        Timer betaTimer = meterRegistry.get("deferx.task.scheduled_to_finished")
                .tag("event_type", "ADR0019_BETA").timer();
        assertThat(alphaTimer.count()).isEqualTo(1L);
        assertThat(betaTimer.count()).isEqualTo(1L);
        assertThat((long) alphaTimer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(alphaStats.totalMillis());
        assertThat((long) betaTimer.totalTime(TimeUnit.MILLISECONDS)).isEqualTo(betaStats.totalMillis());
        assertThat(NotifierState.received).isEmpty();
        assertThat(meterRegistry.find("deferx.task.terminal_failed").counter()).isNull();
        System.out.println("[ADR-0019 Timing] db=" + dbLabel()
                + " alphaMs=" + alphaStats.totalMillis() + " betaMs=" + betaStats.totalMillis());
    }

    @Test
    void shouldClassifyThreeTerminalFailuresNotifySynchronouslyWithIsolationAndKeepTagsLowCardinality()
            throws SQLException {
        startApp();
        Instant past = Instant.parse("2020-01-01T00:00:00Z");

        // 1. 重试 PENDING 期间不触发通知回调、不计入 terminal_failed；第 2 次耗尽才触发 ATTEMPTS_EXHAUSTED
        ListenerState.alphaMode = "retry_then_fail";
        UUID exhaustedId = ((ScheduleResult.Created) deferX.schedule(
                new AlphaEvent(SECRET_BIZ_KEY + "_EX", SECRET_PAYLOAD), past, SECRET_REMARK)).taskId();
        observer.awaitDbCall(
                e -> e.operation() == WorkerDiagnostics.DbOperation.COMPLETE_RETRY_PENDING
                        && exhaustedId.equals(e.taskId())
                        && e.outcome() == WorkerDiagnostics.DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待首次重试回写 PENDING");
        assertThat(NotifierState.received).noneMatch(e -> exhaustedId.equals(e.taskId()));
        assertThat(meterRegistry.get("deferx.worker.listener")
                .tag("event_type", "ADR0019_ALPHA").tag("outcome", "EXCEPTION")
                .timer().count()).isGreaterThanOrEqualTo(1L);
        assertThat(meterRegistry.find("deferx.task.terminal_failed").counter()).isNull();

        DeferXTerminalFailureEvent exhaustedEvt = NotifierState.awaitEvent(
                e -> exhaustedId.equals(e.taskId()), EVENT_WAIT, "等待 ATTEMPTS_EXHAUSTED 回调");
        assertThat(exhaustedEvt.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
        assertThat(exhaustedEvt.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);
        assertThat(exhaustedEvt.attempts()).isEqualTo(2);
        assertThat(exhaustedEvt.maxAttempts()).isEqualTo(2);

        // 2. NON_RETRYABLE
        ListenerState.alphaMode = "non_retryable";
        UUID nonRetryId = ((ScheduleResult.Created) deferX.schedule(
                new AlphaEvent(SECRET_BIZ_KEY + "_NR", SECRET_PAYLOAD), past, SECRET_REMARK)).taskId();
        DeferXTerminalFailureEvent nonRetryEvt = NotifierState.awaitEvent(
                e -> nonRetryId.equals(e.taskId()), EVENT_WAIT, "等待 NON_RETRYABLE 回调");
        assertThat(nonRetryEvt.category()).isEqualTo(TerminalFailureCategory.NON_RETRYABLE);
        assertThat(nonRetryEvt.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);

        // 3. LEASE_EXPIRED_EXHAUSTED
        UUID expiredId = UUID.randomUUID();
        try (Connection conn = openIndependentConnection()) {
            Instant dbNow = readDbNow(conn);
            insertExpiredProcessing(
                    conn, expiredId, "ADR0019_BETA", SECRET_BIZ_KEY + "_EXP",
                    "{\"secret\":\"" + SECRET_PAYLOAD + "\"}", SECRET_REMARK,
                    3, 3, dbNow.minusSeconds(2));
        }
        DeferXTerminalFailureEvent expiredEvt = NotifierState.awaitEvent(
                e -> expiredId.equals(e.taskId()), EVENT_WAIT, "等待 LEASE_EXPIRED_EXHAUSTED 回调");
        assertThat(expiredEvt.category()).isEqualTo(TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED);
        assertThat(expiredEvt.subReason()).isEqualTo(TerminalFailureSubReason.LEASE_EXPIRED);
        assertThat(expiredEvt.sanitizedLastError()).isEqualTo("LEASE:expired");

        // 校验首回调抛异常未阻断次回调、未破坏终态、且脱敏无敏感字面量
        assertThat(NotifierState.throwingCalls.get()).isEqualTo(3);
        assertThat(NotifierState.received).hasSize(3);
        for (DeferXTerminalFailureEvent evt : NotifierState.received) {
            assertThat(String.valueOf(evt.sanitizedLastError()))
                    .doesNotContain(SECRET_PAYLOAD)
                    .doesNotContain(SECRET_BIZ_KEY)
                    .doesNotContain(SECRET_REMARK)
                    .doesNotContain(SECRET_RAW_EX);
        }
        awaitStatus(exhaustedId, STATUS_FAILED);
        awaitStatus(nonRetryId, STATUS_FAILED);
        awaitStatus(expiredId, STATUS_FAILED);

        // 校验 Micrometer 三分类精确计数
        assertThat(meterRegistry.get("deferx.task.terminal_failed")
                .tag("event_type", "ADR0019_ALPHA")
                .tag("category", "ATTEMPTS_EXHAUSTED")
                .tag("sub_reason", "LISTENER")
                .counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("deferx.task.terminal_failed")
                .tag("event_type", "ADR0019_ALPHA")
                .tag("category", "NON_RETRYABLE")
                .tag("sub_reason", "LISTENER")
                .counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.get("deferx.task.terminal_failed")
                .tag("event_type", "ADR0019_BETA")
                .tag("category", "LEASE_EXPIRED_EXHAUSTED")
                .tag("sub_reason", "LEASE_EXPIRED")
                .counter().count()).isEqualTo(1.0);

        // 校验所有已注册 Meter 的 tag 键与值均无高基数或敏感信息
        Set<String> forbiddenKeys = Set.of(
                "taskid", "task_id", "businesskey", "business_key",
                "claimtoken", "claim_token", "payload", "remark", "last_error", "exception");
        for (Meter meter : meterRegistry.getMeters()) {
            meter.getId().getTags().forEach(tag -> {
                assertThat(forbiddenKeys).doesNotContain(tag.getKey().toLowerCase(Locale.ROOT));
                assertThat(tag.getValue())
                        .doesNotContain(SECRET_PAYLOAD)
                        .doesNotContain(SECRET_BIZ_KEY)
                        .doesNotContain(SECRET_REMARK)
                        .doesNotContain(SECRET_RAW_EX);
            });
        }

        // 校验单槽已正常释放，后续任务可执行成功
        UUID recoveryOkId = ((ScheduleResult.Created) deferX.schedule(
                new BetaEvent(SECRET_BIZ_KEY + "_OK", SECRET_PAYLOAD), past, SECRET_REMARK)).taskId();
        awaitStatus(recoveryOkId, STATUS_SUCCESS);
        System.out.println("[ADR-0019 Terminal] db=" + dbLabel()
                + " throwingCalls=" + NotifierState.throwingCalls.get()
                + " received=" + NotifierState.received.size()
                + " meters=" + meterRegistry.getMeters().size());
    }

    private void startApp() {
        HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(jdbcUrl());
        cfg.setUsername(username());
        cfg.setPassword(password());
        cfg.setDriverClassName(driverClassName());
        cfg.setMaximumPoolSize(4);
        workerPool = new HikariDataSource(cfg);
        DbHolder.dataSource = workerPool;

        SpringApplication app = new SpringApplication(Adr0019App.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=100ms",
                "--deferx.worker.recovery-interval=200ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=10s",
                "--deferx.execution.renew-interval=5s",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=100ms",
                "--deferx.retry.max-backoff=1s"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        meterRegistry = (SimpleMeterRegistry) context.getBean(MeterRegistry.class);
        assertThat(context.getBean(WorkerObservability.MetricsSink.class))
                .isInstanceOf(MicrometerDeferXMetricsBridge.class);
        worker.setDiagnosticObserver(observer);
    }

    private void awaitStatus(UUID taskId, short expected) throws SQLException {
        long deadline = System.nanoTime() + EVENT_WAIT.toNanos();
        short last = -1;
        while (System.nanoTime() < deadline) {
            try (Connection conn = openIndependentConnection()) {
                last = readStatus(conn, taskId);
            }
            if (last == expected) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待状态 " + expected + " 超时，last=" + last);
    }

    private static void awaitCondition(java.util.function.BooleanSupplier cond, String desc) {
        long deadline = System.nanoTime() + EVENT_WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError(desc + " 超时");
    }

    private static void tick(Duration wait) {
        try {
            new CountDownLatch(1).await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerState {
        static volatile String alphaMode = "success";

        static void reset() {
            alphaMode = "success";
        }
    }

    static final class NotifierState {
        static final AtomicInteger throwingCalls = new AtomicInteger();
        static final List<DeferXTerminalFailureEvent> received = new CopyOnWriteArrayList<>();

        static void reset() {
            throwingCalls.set(0);
            received.clear();
        }

        static DeferXTerminalFailureEvent awaitEvent(
                Predicate<DeferXTerminalFailureEvent> predicate, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (DeferXTerminalFailureEvent item : received) {
                    if (predicate.test(item)) {
                        return item;
                    }
                }
                tick(POLL_TICK);
            }
            throw new AssertionError(desc + " 超时，已收到=" + received);
        }
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        final List<WorkerDiagnostics.DbCallEvent> dbCalls = new CopyOnWriteArrayList<>();

        @Override
        public void onDbCall(WorkerDiagnostics.DbCallEvent event) {
            dbCalls.add(event);
        }

        void awaitDbCall(Predicate<WorkerDiagnostics.DbCallEvent> p, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (WorkerDiagnostics.DbCallEvent item : dbCalls) {
                    if (p.test(item)) {
                        return;
                    }
                }
                tick(POLL_TICK);
            }
            throw new AssertionError(desc + " 超时");
        }
    }

    @DeferXType("ADR0019_ALPHA")
    record AlphaEvent(@DeferXKey String bizKey, String secret) {
    }

    @DeferXType("ADR0019_BETA")
    record BetaEvent(@DeferXKey String bizKey, String secret) {
    }

    public static class DualListeners {
        @DeferXListener(maxAttempts = 2)
        public void onAlpha(AlphaEvent event) {
            String m = ListenerState.alphaMode;
            if ("non_retryable".equals(m)) {
                throw new NonRetryableDeferXException(SECRET_RAW_EX);
            }
            if ("retry_then_fail".equals(m)) {
                throw new IllegalStateException(SECRET_RAW_EX);
            }
        }

        @DeferXListener(maxAttempts = 3)
        public void onBeta(BetaEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class Adr0019App {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        DualListeners dualListeners() {
            return new DualListeners();
        }

        @Bean
        @Order(1)
        DeferXTerminalFailureNotifier throwingNotifier() {
            return event -> {
                NotifierState.throwingCalls.incrementAndGet();
                throw new RuntimeException("simulated first notifier failure");
            };
        }

        @Bean
        @Order(2)
        DeferXTerminalFailureNotifier recordingNotifier() {
            return NotifierState.received::add;
        }
    }
}
