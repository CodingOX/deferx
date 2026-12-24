package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureCategory;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.worker.WorkerObservability;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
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
import java.lang.reflect.RecordComponent;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 2（AC 2）双库抽象容器测试：
 * 验证最终失败三分类日志与低基数计数、只读 DB 定位查询、脱敏边界、
 * 出口异常隔离，以及 DB 已提交但观测未发/提交未知边界。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue14TerminalFailureDiagnosticsContainerTest {

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_SUCCESS = 2;
    protected static final short STATUS_FAILED = 4;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(25);

    private static final String SECRET_PAYLOAD = "SECRET_PAYLOAD_999";
    private static final String SECRET_BIZ_KEY = "BIZ_KEY_SECRET_888";
    private static final String SECRET_REMARK = "REMARK_SECRET_777";
    private static final String SECRET_RAW_EX = "RAW_EX_MSG_SECRET_666";

    private HikariDataSource workerPool;
    private CommitFaultDataSource faultDataSource;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private DeferXTaskRepository repository;
    private RecordingObserver observer;
    private List<String> capturedLogs;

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
        ListenerBehavior.reset();
        observer = new RecordingObserver();
        capturedLogs = new CopyOnWriteArrayList<>();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @AfterEach
    void stopApp() {
        ListenerBehavior.allowExit.countDown();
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
        repository = null;
    }

    /**
     * 场景 1 & 2：三分类（NON_RETRYABLE、ATTEMPTS_EXHAUSTED、LEASE_EXPIRED_EXHAUSTED）、
     * 重试 PENDING 期间不误报、findTerminalFailedById 完整且不含 payload、find() 返回 empty、
     * 脱敏日志与低基数计数不含敏感字面量和高基数字段。
     */
    @Test
    void shouldClassifyThreeTerminalFailuresExposeReadOnlyDiagnosticAndRedactSecrets() throws SQLException {
        startApp(1, Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofSeconds(10));
        Instant past = Instant.parse("2020-01-01T00:00:00Z");

        // 1a. Retryable 首次失败回 PENDING 期间绝不误报；第 2 次耗尽才记 ATTEMPTS_EXHAUSTED
        ListenerBehavior.mode = "retry_then_fail";
        UUID exhaustedId = scheduleSecret("EXHAUSTED", past);
        observer.awaitDbCall(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING && exhaustedId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待首次重试回写 PENDING");
        assertThat(observer.terminalEvents).noneMatch(e -> exhaustedId.equals(e.taskId()));
        assertThat(repository.findTerminalFailedById(exhaustedId))
                .as("PENDING 重试中不得被 findTerminalFailedById 查到")
                .isEmpty();

        TerminalFailureEvent exhaustedEvt = observer.awaitTerminal(
                e -> exhaustedId.equals(e.taskId()), EVENT_WAIT, "等待 ATTEMPTS_EXHAUSTED 事件");
        assertThat(exhaustedEvt.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
        assertThat(exhaustedEvt.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);
        assertThat(exhaustedEvt.attempts()).isEqualTo(2);
        assertThat(exhaustedEvt.maxAttempts()).isEqualTo(2);

        // 1b. NON_RETRYABLE（maxAttempts=2 下首次即终态失败，区分于额度耗尽）
        ListenerBehavior.mode = "non_retryable";
        UUID nonRetryId = scheduleSecret("NON_RETRY", past);
        TerminalFailureEvent nonRetryEvt = observer.awaitTerminal(
                e -> nonRetryId.equals(e.taskId()), EVENT_WAIT, "等待 NON_RETRYABLE 事件");
        assertThat(nonRetryEvt.category()).isEqualTo(TerminalFailureCategory.NON_RETRYABLE);
        assertThat(nonRetryEvt.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);

        // 1c. LEASE_EXPIRED_EXHAUSTED
        UUID expiredId = UUID.randomUUID();
        try (Connection conn = openIndependentConnection()) {
            Instant dbNow = readDbNow(conn);
            insertExpiredProcessing(
                    conn, expiredId, "C3_DIAG_EVENT", SECRET_BIZ_KEY + "_EXP",
                    "{\"secret\":\"" + SECRET_PAYLOAD + "\"}", SECRET_REMARK,
                    3, 3, dbNow.minusSeconds(2));
        }
        TerminalFailureEvent expiredEvt = observer.awaitTerminal(
                e -> expiredId.equals(e.taskId()), EVENT_WAIT, "等待 LEASE_EXPIRED_EXHAUSTED 事件");
        assertThat(expiredEvt.category()).isEqualTo(TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED);
        assertThat(expiredEvt.subReason()).isEqualTo(TerminalFailureSubReason.LEASE_EXPIRED);
        assertThat(expiredEvt.sanitizedLastError()).isEqualTo("LEASE:expired");

        // 校验 findTerminalFailedById 完整且 DeferXScheduler.find() 返回 empty
        for (UUID id : List.of(exhaustedId, nonRetryId, expiredId)) {
            assertThat(deferX.find(id)).as("公开 find() 不得返回终态失败任务 %s", id).isEmpty();
            Optional<DeferXTaskRepository.FailedTaskDiagnostic> diag = repository.findTerminalFailedById(id);
            assertThat(diag).as("findTerminalFailedById 必须定位到已提交 FAILED 任务 %s", id).isPresent();
            assertThat(diag.get().taskId()).isEqualTo(id);
            assertThat(diag.get().eventType()).isEqualTo("C3_DIAG_EVENT");
            assertThat(diag.get().finishedAt()).isNotNull();
            assertThat(diag.get().lastError()).isNotBlank().doesNotContain(SECRET_RAW_EX);
        }

        // 校验脱敏与低基数维度
        Set<String> forbiddenFields = Set.of("taskid", "businesskey", "claimtoken", "lasterror", "payload", "remark");
        for (RecordComponent rc : WorkerObservability.TerminalFailureCounterKey.class.getRecordComponents()) {
            assertThat(forbiddenFields).doesNotContain(rc.getName().toLowerCase(Locale.ROOT));
        }
        assertThat(capturedLogs).hasSize(3);
        for (String line : capturedLogs) {
            assertThat(line)
                    .contains("event=deferx.task.terminal_failed")
                    .doesNotContain(SECRET_PAYLOAD)
                    .doesNotContain(SECRET_BIZ_KEY)
                    .doesNotContain(SECRET_REMARK)
                    .doesNotContain(SECRET_RAW_EX)
                    .doesNotContain("\r").doesNotContain("\n").doesNotContain("\u0000");
            System.out.println("[Issue14-Slice2 GREEN Log] db=" + dbLabel() + " " + line);
        }

        var counts = worker.observabilitySnapshot().terminalFailureCounts();
        assertThat(counts.get(new WorkerObservability.TerminalFailureCounterKey(
                "C3_DIAG_EVENT", TerminalFailureCategory.ATTEMPTS_EXHAUSTED, TerminalFailureSubReason.LISTENER)))
                .isEqualTo(1L);
        assertThat(counts.get(new WorkerObservability.TerminalFailureCounterKey(
                "C3_DIAG_EVENT", TerminalFailureCategory.NON_RETRYABLE, TerminalFailureSubReason.LISTENER)))
                .isEqualTo(1L);
        assertThat(counts.get(new WorkerObservability.TerminalFailureCounterKey(
                "C3_DIAG_EVENT", TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED, TerminalFailureSubReason.LEASE_EXPIRED)))
                .isEqualTo(1L);
    }

    /**
     * 场景 3：注入抛异常的 observer 与 logSink 后，任务仍正常落 SUCCESS / FAILED 并释放执行槽。
     */
    @Test
    void shouldIsolateObserverAndLogSinkFaultsAndStillReleaseSlots() throws SQLException {
        startApp(1, Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofSeconds(10));
        worker.setTerminalFailureLogSink(line -> {
            throw new RuntimeException("simulated log sink crash");
        });
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDbCall(WorkerDiagnostics.DbCallEvent event) {
                throw new RuntimeException("dbcall boom");
            }

            @Override
            public void onClaimStage(WorkerDiagnostics.ClaimStageEvent event) {
                throw new RuntimeException("claim boom");
            }

            @Override
            public void onHandoff(WorkerDiagnostics.HandoffEvent event) {
                throw new RuntimeException("handoff boom");
            }

            @Override
            public void onListener(WorkerDiagnostics.ListenerEvent event) {
                throw new RuntimeException("listener boom");
            }

            @Override
            public void onWriteback(WorkerDiagnostics.WritebackEvent event) {
                throw new RuntimeException("writeback boom");
            }

            @Override
            public void onTerminalFailure(TerminalFailureEvent event) {
                throw new RuntimeException("terminal boom");
            }
        });

        Instant past = Instant.parse("2020-01-01T00:00:00Z");
        ListenerBehavior.mode = "non_retryable";
        UUID failedId = scheduleSecret("FAULT_FAIL", past);
        awaitStatus(failedId, STATUS_FAILED);

        // 单槽必须已释放，后续 SUCCESS 任务才能正常执行并落库
        ListenerBehavior.mode = "success";
        UUID okId = scheduleSecret("FAULT_OK", past);
        awaitStatus(okId, STATUS_SUCCESS);

        assertThat(repository.findTerminalFailedById(failedId)).isPresent();
    }

    /**
     * 场景 4：COMPLETE_TERMINAL_FAILED 提交未知（已提交丢确认）→
     * 首次未知期间零最终失败观测/日志；同时 sink 故障丢弃时 DB 只读查询仍能定位 FAILED。
     */
    @Test
    void shouldNotEmitTerminalFailureOnCommitUnknownAndStillLocateCommittedFailedInDb() throws SQLException {
        startApp(1, Duration.ofMillis(100), Duration.ofMillis(200), Duration.ofSeconds(10));
        // 模拟 sink 丢弃（计数并抛异常），并制造 COMPLETE_TERMINAL_FAILED 提交确认丢失
        AtomicInteger sinkCalls = new AtomicInteger();
        worker.setTerminalFailureLogSink(line -> {
            sinkCalls.incrementAndGet();
            throw new RuntimeException("sink dropped");
        });
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_TERMINAL_FAILED, FaultMode.COMMITTED_ACK_LOST);
        ListenerBehavior.mode = "non_retryable";
        UUID taskId = scheduleSecret("UNKNOWN_TERM", Instant.parse("2020-01-01T00:00:00Z"));

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_TERMINAL_FAILED 丢确认");
        // 同轮重试会命中 EXPLICIT_REFUSAL 并停止 -> 整轮无 COMMITTED 确认
        observer.awaitDbCall(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                EVENT_WAIT, "等待同轮回写重试命中 EXPLICIT_REFUSAL");

        assertThat(observer.terminalEvents)
                .as("COMMIT_UNKNOWN 与 EXPLICIT_REFUSAL 绝不得发射最终失败观测")
                .noneMatch(e -> taskId.equals(e.taskId()));
        assertThat(worker.observabilitySnapshot().terminalFailureCounts()).isEmpty();
        assertThat(capturedLogs).isEmpty();
        assertThat(sinkCalls.get())
                .as("提交未知与明确拒绝期间不得调用终态失败日志出口")
                .isZero();

        // 独立只读 DB 定位仍可准确查到已提交 FAILED 行
        Optional<DeferXTaskRepository.FailedTaskDiagnostic> diag = repository.findTerminalFailedById(taskId);
        assertThat(diag).as("观测未发时 DB 只读查询仍须定位到 FAILED").isPresent();
        assertThat(diag.get().taskId()).isEqualTo(taskId);
        assertThat(diag.get().attempts()).isEqualTo(1);
        assertThat(diag.get().finishedAt()).isNotNull();
        assertThat(diag.get().lastError()).doesNotContain(SECRET_RAW_EX);
    }

    private void startApp(int concurrency, Duration scanInterval, Duration recoveryInterval, Duration leaseDuration) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("issue14-slice2-pool");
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

        SpringApplication app = new SpringApplication(Issue14Slice2App.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=" + concurrency,
                "--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms",
                "--deferx.worker.recovery-interval=" + recoveryInterval.toMillis() + "ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=" + leaseDuration.toMillis() + "ms",
                "--deferx.execution.renew-interval=5s",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=100ms",
                "--deferx.retry.max-backoff=1s"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        repository = context.getBean(DeferXTaskRepository.class);
        worker.setDiagnosticObserver(observer);
        worker.setTerminalFailureLogSink(capturedLogs::add);
    }

    private UUID scheduleSecret(String suffix, Instant executeAt) {
        ScheduleResult res = deferX.schedule(
                new DiagEvent(SECRET_BIZ_KEY + "_" + suffix, SECRET_PAYLOAD),
                executeAt,
                SECRET_REMARK);
        assertThat(res).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) res).taskId();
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

    protected static void tick(Duration wait) {
        try {
            new CountDownLatch(1).await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        final List<WorkerDiagnostics.DbCallEvent> dbCalls = new CopyOnWriteArrayList<>();
        final List<TerminalFailureEvent> terminalEvents = new CopyOnWriteArrayList<>();

        @Override
        public void onDbCall(WorkerDiagnostics.DbCallEvent event) {
            dbCalls.add(event);
        }

        @Override
        public void onTerminalFailure(TerminalFailureEvent event) {
            terminalEvents.add(event);
        }

        WorkerDiagnostics.DbCallEvent awaitDbCall(
                Predicate<WorkerDiagnostics.DbCallEvent> p, Duration timeout, String desc) {
            return awaitItem(dbCalls, p, timeout, desc);
        }

        TerminalFailureEvent awaitTerminal(
                Predicate<TerminalFailureEvent> p, Duration timeout, String desc) {
            return awaitItem(terminalEvents, p, timeout, desc);
        }

        private static <T> T awaitItem(List<T> list, Predicate<T> p, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (T item : list) {
                    if (p.test(item)) {
                        return item;
                    }
                }
                tick(POLL_TICK);
            }
            throw new AssertionError(desc + " 超时，已观察=" + list);
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerBehavior {
        static volatile String mode = "success";
        static final AtomicInteger calls = new AtomicInteger();
        static volatile CountDownLatch allowExit = new CountDownLatch(1);

        static void reset() {
            mode = "success";
            calls.set(0);
            allowExit = new CountDownLatch(1);
        }
    }

    @DeferXType("C3_DIAG_EVENT")
    record DiagEvent(@DeferXKey String bizKey, String secret) {
    }

    public static class DiagListener {
        @DeferXListener(maxAttempts = 2)
        public void onEvent(DiagEvent event) {
            ListenerBehavior.calls.incrementAndGet();
            String m = ListenerBehavior.mode;
            if ("non_retryable".equals(m)) {
                throw new NonRetryableDeferXException(SECRET_RAW_EX);
            }
            if ("retry_then_fail".equals(m)) {
                throw new IllegalStateException(SECRET_RAW_EX);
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
    static class Issue14Slice2App {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        DiagListener diagListener() {
            return new DiagListener();
        }
    }
}
