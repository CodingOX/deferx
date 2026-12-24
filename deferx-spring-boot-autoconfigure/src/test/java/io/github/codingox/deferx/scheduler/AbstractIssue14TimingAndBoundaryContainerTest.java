package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TaskSuccessEvent;
import io.github.codingox.deferx.scheduler.support.CommitFaultDataSource;
import io.github.codingox.deferx.scheduler.support.CommitFaultDataSource.ArmedFault;
import io.github.codingox.deferx.scheduler.support.CommitFaultDataSource.FaultMode;
import io.github.codingox.deferx.scheduler.support.CommitFaultDataSource.FaultOp;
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
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 3（AC 3）双库抽象容器测试：
 * 验证成功任务的计划到终态时延（纯 DB 时钟）与单调时钟监听耗时分离、
 * {@code scheduled_at} 不被重试改写，以及取消/失败/回滚不产生成功时延统计且 {@code finished_at} 语义准确。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue14TimingAndBoundaryContainerTest {

    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final short STATUS_CANCELLED = 3;
    protected static final short STATUS_FAILED = 4;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(25);

    private HikariDataSource workerPool;
    private CommitFaultDataSource faultDataSource;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private RecordingObserver observer;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract Instant readDbNow(Connection conn) throws SQLException;

    protected abstract TimingRow readTimingRow(Connection conn, UUID taskId) throws SQLException;

    protected abstract String dbLabel();

    @BeforeEach
    void resetState() throws SQLException {
        TimingListenerState.reset();
        observer = new RecordingObserver();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @AfterEach
    void stopApp() {
        if (faultDataSource != null) {
            faultDataSource.clear();
        }
        if (context != null) {
            context.close();
            context = null;
        }
        if (workerPool != null) {
            workerPool.close();
            workerPool = null;
        }
        faultDataSource = null;
        deferX = null;
        worker = null;
    }

    /**
     * 场景 1：带 1 次 500ms 退避重试后快速成功（<100ms），
     * 验证 scheduledToFinishedMillis 精确等于 DB finished_at - scheduled_at（>=500ms），
     * 单调时钟监听耗时 <200ms，且 scheduled_at 未被重试改写。
     */
    @Test
    void shouldMeasureScheduledToFinishedWithDbClockSeparatelyFromMonotonicListenerDuration() throws SQLException {
        startApp(Duration.ofMillis(100), Duration.ofMillis(500));
        TimingListenerState.mode = "fail_once_then_ok";
        Instant dbNow;
        try (Connection conn = openIndependentConnection()) {
            dbNow = readDbNow(conn);
        }
        Instant plannedAt = dbNow;
        UUID taskId = schedule("RETRY_OK", plannedAt);

        TaskSuccessEvent success = observer.awaitSuccess(
                e -> taskId.equals(e.taskId()), EVENT_WAIT, "等待重试后成功 TaskSuccessEvent");
        TimingRow finalRow;
        try (Connection conn = openIndependentConnection()) {
            finalRow = readTimingRow(conn, taskId);
        }

        assertThat(finalRow.status()).isEqualTo(STATUS_SUCCESS);
        assertThat(finalRow.attempts()).isEqualTo(2);
        assertThat(finalRow.scheduledAt())
                .as("重试不得改写初始 scheduled_at")
                .isEqualTo(plannedAt);
        assertThat(finalRow.finishedAt()).isNotNull();

        long expectedDbMillis = Duration.between(finalRow.scheduledAt(), finalRow.finishedAt()).toMillis();
        assertThat(success.attempts()).isEqualTo(2);
        assertThat(success.scheduledAt()).isEqualTo(finalRow.scheduledAt());
        assertThat(success.finishedAt()).isEqualTo(finalRow.finishedAt());
        assertThat(success.scheduledToFinishedMillis())
                .as("scheduledToFinishedMillis 必须精确等于纯 DB finished_at - scheduled_at")
                .isEqualTo(expectedDbMillis)
                .isGreaterThanOrEqualTo(500L);

        List<ListenerEvent> listenerEvents = observer.listeners.stream()
                .filter(l -> taskId.equals(l.taskId())).toList();
        assertThat(listenerEvents).hasSize(2);
        long maxListenerMs = listenerEvents.stream()
                .mapToLong(l -> TimeUnit.NANOSECONDS.toMillis(l.durationNanos()))
                .max().orElse(-1L);
        assertThat(maxListenerMs)
                .as("单次监听耗时应远小于 500ms 退避等待")
                .isLessThan(200L);

        var snap = worker.observabilitySnapshot();
        assertThat(snap.successCounts().get("C3_TIMING_EVENT")).isEqualTo(1L);
        assertThat(snap.scheduledToFinishedStats().count()).isEqualTo(1L);
        assertThat(snap.scheduledToFinishedStats().minMillis()).isEqualTo(expectedDbMillis);
        assertThat(snap.scheduledToFinishedStats().maxMillis()).isEqualTo(expectedDbMillis);

        System.out.println("[Issue14-Slice3 GREEN Timing] db=" + dbLabel()
                + " scheduledToFinishedMs=" + expectedDbMillis
                + " listenerMaxMs=" + maxListenerMs
                + " attempts=" + finalRow.attempts());
    }

    /**
     * 场景 2：对照 CANCELLED、FAILED 与回滚任务：
     * finished_at 随终态原子写入或随回滚保持 NULL，均不产生 TaskSuccessEvent、不混入成功时延统计。
     */
    @Test
    void shouldExcludeCancelledFailedAndRolledBackTasksFromSuccessLatencyStats() throws SQLException {
        startApp(Duration.ofMillis(100), Duration.ofMillis(100));

        // 2a. CANCELLED（未来任务直接取消）
        Instant dbNow;
        try (Connection conn = openIndependentConnection()) {
            dbNow = readDbNow(conn);
        }
        UUID cancelledId = schedule("CANCEL_ME", dbNow.plusSeconds(30));
        CancelResult cancelResult = deferX.cancel(cancelledId);
        assertThat(cancelResult).isEqualTo(CancelResult.CANCELLED);
        TimingRow cancelledRow;
        try (Connection conn = openIndependentConnection()) {
            cancelledRow = readTimingRow(conn, cancelledId);
        }
        assertThat(cancelledRow.status()).isEqualTo(STATUS_CANCELLED);
        assertThat(cancelledRow.finishedAt()).isNotNull();

        // 2b. FAILED（不可重试失败）
        TimingListenerState.mode = "non_retryable";
        UUID failedId = schedule("FAIL_ME", dbNow.minusSeconds(1));
        awaitStatus(failedId, STATUS_FAILED);
        TimingRow failedRow;
        try (Connection conn = openIndependentConnection()) {
            failedRow = readTimingRow(conn, failedId);
        }
        assertThat(failedRow.status()).isEqualTo(STATUS_FAILED);
        assertThat(failedRow.finishedAt()).isNotNull();

        // 2c. 回滚（利用 onWriteback 同步屏障在首次回滚后、第 2 次重试发起前确定性暂停核查）
        TimingListenerState.mode = "success";
        CountDownLatch rollbackPaused = new CountDownLatch(1);
        CountDownLatch allowRetry = new CountDownLatch(1);
        observer.onWritebackHook = wb -> {
            if (wb.operation() == WorkerDiagnostics.DbOperation.COMPLETE_SUCCESS
                    && wb.attemptIndex() == 1
                    && wb.outcome() == WorkerDiagnostics.DbOutcomeKind.COMMIT_UNKNOWN) {
                rollbackPaused.countDown();
                try {
                    assertThat(allowRetry.await(EVENT_WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(ex);
                }
            }
        };
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_SUCCESS, FaultMode.UNCOMMITTED_DROPPED);
        UUID rollbackId = schedule("ROLLBACK_ME", dbNow.minusSeconds(1));
        try {
            assertThat(fault.injected().await(EVENT_WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
            assertThat(rollbackPaused.await(EVENT_WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
        // 在第 2 次重试发起前无条件核查回滚结果：status=PROCESSING、finished_at=NULL、无 TaskSuccessEvent
        TimingRow afterRollback;
        try (Connection conn = openIndependentConnection()) {
            afterRollback = readTimingRow(conn, rollbackId);
        }
        assertThat(afterRollback.status())
                .as("回滚后、重试前任务必须仍处于 PROCESSING")
                .isEqualTo(STATUS_PROCESSING);
        assertThat(afterRollback.finishedAt())
                .as("回滚后 finished_at 必须保持 NULL")
                .isNull();
        assertThat(observer.successEvents)
                .as("CANCELLED、FAILED 与回滚均不得产生 TaskSuccessEvent")
                .isEmpty();

        // 放行第 2 次重试，最终成功时应严格只有 1 条 TaskSuccessEvent
        allowRetry.countDown();
        awaitStatus(rollbackId, STATUS_SUCCESS);
        observer.awaitSuccess(e -> rollbackId.equals(e.taskId()), EVENT_WAIT, "等待重试后真正成功");
        var snap = worker.observabilitySnapshot();
        assertThat(snap.successCounts().get("C3_TIMING_EVENT"))
                .as("CANCELLED 与 FAILED 不得混入成功计数或成功时延统计")
                .isEqualTo(1L);
        assertThat(snap.scheduledToFinishedStats().count()).isEqualTo(1L);
    }

    private void startApp(Duration scanInterval, Duration initialBackoff) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("issue14-slice3-pool");
        cfg.setJdbcUrl(jdbcUrl());
        cfg.setUsername(username());
        cfg.setPassword(password());
        cfg.setDriverClassName(driverClassName());
        cfg.setMaximumPoolSize(4);
        cfg.setMinimumIdle(1);
        cfg.setConnectionTimeout(2000L);
        workerPool = new HikariDataSource(cfg);
        faultDataSource = new CommitFaultDataSource(workerPool);
        DbHolder.dataSource = faultDataSource;

        SpringApplication app = new SpringApplication(Issue14Slice3App.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms",
                "--deferx.worker.recovery-interval=200ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=10s",
                "--deferx.execution.renew-interval=5s",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=" + initialBackoff.toMillis() + "ms",
                "--deferx.retry.max-backoff=5s"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(observer);
    }

    private UUID schedule(String key, Instant executeAt) {
        ScheduleResult res = deferX.schedule(new TimingEvent(key), executeAt);
        assertThat(res).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) res).taskId();
    }

    private void awaitStatus(UUID taskId, short expected) throws SQLException {
        long deadline = System.nanoTime() + EVENT_WAIT.toNanos();
        short last = -1;
        while (System.nanoTime() < deadline) {
            try (Connection conn = openIndependentConnection()) {
                last = readTimingRow(conn, taskId).status();
            }
            if (last == expected) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待状态 " + expected + " 超时，last=" + last);
    }

    protected static void tick(Duration wait) {
        try {
            new CountDownLatch(1).await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    protected record TimingRow(short status, int attempts, Instant scheduledAt, Instant finishedAt) {
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        final List<TaskSuccessEvent> successEvents = new CopyOnWriteArrayList<>();
        final List<ListenerEvent> listeners = new CopyOnWriteArrayList<>();
        volatile java.util.function.Consumer<WorkerDiagnostics.WritebackEvent> onWritebackHook;

        @Override
        public void onTaskSuccess(TaskSuccessEvent event) {
            successEvents.add(event);
        }

        @Override
        public void onListener(ListenerEvent event) {
            listeners.add(event);
        }

        @Override
        public void onWriteback(WorkerDiagnostics.WritebackEvent event) {
            var hook = onWritebackHook;
            if (hook != null) {
                hook.accept(event);
            }
        }

        TaskSuccessEvent awaitSuccess(Predicate<TaskSuccessEvent> p, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (TaskSuccessEvent e : successEvents) {
                    if (p.test(e)) {
                        return e;
                    }
                }
                tick(POLL_TICK);
            }
            throw new AssertionError(desc + " 超时，已观察=" + successEvents);
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class TimingListenerState {
        static volatile String mode = "success";
        static final AtomicInteger attempts = new AtomicInteger();

        static void reset() {
            mode = "success";
            attempts.set(0);
        }
    }

    @DeferXType("C3_TIMING_EVENT")
    record TimingEvent(@DeferXKey String key) {
    }

    public static class TimingListener {
        @DeferXListener(maxAttempts = 3)
        public void onEvent(TimingEvent event) {
            int n = TimingListenerState.attempts.incrementAndGet();
            String m = TimingListenerState.mode;
            if ("fail_once_then_ok".equals(m) && n == 1) {
                throw new IllegalStateException("first attempt retry");
            }
            if ("non_retryable".equals(m)) {
                throw new NonRetryableDeferXException("non retryable");
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class Issue14Slice3App {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        TimingListener timingListener() {
            return new TimingListener();
        }
    }
}
