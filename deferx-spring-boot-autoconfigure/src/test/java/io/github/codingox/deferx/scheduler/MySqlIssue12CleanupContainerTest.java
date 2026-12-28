package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.cleanup.DeferXCleanup;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import io.github.codingox.deferx.scheduler.support.CleanupFixtureWriter;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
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
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #12 / #18：MySQL 5.7.44 按终态分批清理、预算公平、跨状态保护与带键终态释放。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(90)
class MySqlIssue12CleanupContainerTest {

    private static final DateTimeFormatter MYSQL_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final CleanupFixtureWriter.Dialect DIALECT = CleanupFixtureWriter.Dialect.MYSQL;
    private static final Instant BASE_TIME = Instant.parse("2020-01-01T00:00:00Z");

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXCleanup cleanup;
    private static DeferXJdbcResources jdbcResources;
    private static DeferXTaskRepository taskRepository;
    private static DeferXScheduler scheduler;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();
        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());
        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog(
                    "MySQL-Issue12Cleanup", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(MySqlCleanupApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=true",
                "--deferx.cleanup.interval=1h",
                "--deferx.cleanup.success-retention=1h",
                "--deferx.cleanup.cancelled-retention=1h",
                "--deferx.cleanup.failed-retention=never"
        );
        cleanup = context.getBean(DeferXCleanup.class);
        jdbcResources = context.getBean(DeferXJdbcResources.class);
        taskRepository = context.getBean(DeferXTaskRepository.class);
        scheduler = context.getBean(DeferXScheduler.class);
        assertThat(context.getBean(DeferXWorker.class).isRunning()).isFalse();
        assertThat(cleanup.isRunning()).isTrue();
        awaitInitialCleanupRound(cleanup);
    }

    /**
     * 等待后台 deferx-cleanup 线程在空表完成首轮 runOnceInternal 并进入 1h 休眠，
     * 避免首轮异步清理与后续用例的逐条自动提交插入发生竞态。
     */
    private static void awaitInitialCleanupRound(DeferXCleanup target) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (target.lastQueriedStatuses().isEmpty()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("等待 deferx-cleanup 首轮空表清理完成超时 (10s)");
            }
            try {
                Thread.sleep(20L);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待 deferx-cleanup 首轮空表清理时被中断", ex);
            }
        }
    }

    @AfterAll
    static void tearDown() {
        if (context != null) {
            context.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void truncate() throws SQLException {
        try (Connection conn = openIndependent(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @Test
    void shouldDeleteExpiredTerminalsKeepActiveNeverFailedEqualCutoffAndVerifyRecheck() throws SQLException {
        Instant now = taskRepository.queryDbNow();
        Instant cutoff = now.minus(Duration.ofHours(1));
        UUID expiredSuccess = UUID.randomUUID();
        UUID recentSuccess = UUID.randomUUID();
        UUID equalSuccess = UUID.randomUUID();
        UUID expiredCancelled = UUID.randomUUID();
        UUID expiredFailed = UUID.randomUUID();
        UUID pending = UUID.randomUUID();
        UUID processing = UUID.randomUUID();
        UUID retryPending = UUID.randomUUID();
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, expiredSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, cutoff.minusSeconds(5), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, recentSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, now.minusSeconds(30), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, equalSuccess, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, cutoff, 1);
            CleanupFixtureWriter.insert(conn, DIALECT, expiredCancelled, DeferXTaskRepository.STATUS_CANCELLED,
                    BASE_TIME, cutoff.minusSeconds(5), 0);
            CleanupFixtureWriter.insert(conn, DIALECT, expiredFailed, DeferXTaskRepository.STATUS_FAILED,
                    BASE_TIME, cutoff.minus(Duration.ofDays(40)), 5);
            CleanupFixtureWriter.insert(conn, DIALECT, pending, DeferXTaskRepository.STATUS_PENDING,
                    BASE_TIME, null, 0);
            CleanupFixtureWriter.insert(conn, DIALECT, processing, DeferXTaskRepository.STATUS_PROCESSING,
                    BASE_TIME, null, 1, UUID.randomUUID());
            CleanupFixtureWriter.insert(conn, DIALECT, retryPending, DeferXTaskRepository.STATUS_PENDING,
                    BASE_TIME, null, 2);
        }

        // 等于 cutoff、跨终态与活跃行删除复核均必须返回 0 且不误删
        assertThat(taskRepository.listFinishedIds(DeferXTaskRepository.STATUS_SUCCESS, cutoff, 32))
                .containsExactly(expiredSuccess);
        assertThat(taskRepository.deleteFinished(List.of(equalSuccess), DeferXTaskRepository.STATUS_SUCCESS, cutoff))
                .isZero();
        assertThat(taskRepository.deleteFinished(List.of(expiredCancelled), DeferXTaskRepository.STATUS_SUCCESS, cutoff))
                .as("跨终态复核不得删除 CANCELLED 行")
                .isZero();
        assertThat(taskRepository.deleteFinished(List.of(pending, processing), DeferXTaskRepository.STATUS_SUCCESS, cutoff))
                .as("删除复核不得删除活跃行")
                .isZero();
        assertThat(exists(equalSuccess)).isTrue();
        assertThat(exists(expiredCancelled)).isTrue();
        assertThat(exists(pending)).isTrue();
        assertThat(exists(processing)).isTrue();

        // runOnce 会重新采样更新的 DB 当前时间（可能比上面的 cutoff 晚数毫秒），
        // 清理 equalSuccess 边界行已在上一步固定 cutoff 严格核验，此处避免时间推进造成断言歧义。
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("DELETE FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(equalSuccess));
            assertThat(ps.executeUpdate()).isEqualTo(1);
        }

        int deleted = cleanup.runOnce();
        assertThat(deleted).isEqualTo(2);
        assertThat(cleanup.lastQueriedStatuses())
                .as("failed-retention=never 时不得查询 FAILED")
                .doesNotContain(DeferXTaskRepository.STATUS_FAILED);
        assertThat(exists(expiredSuccess)).isFalse();
        assertThat(exists(expiredCancelled)).isFalse();
        assertThat(exists(recentSuccess)).isTrue();
        assertThat(exists(expiredFailed)).isTrue();
        assertThat(exists(pending)).isTrue();
        assertThat(exists(processing)).isTrue();
        assertThat(exists(retryPending)).isTrue();
        assertThat(finishedAt(retryPending)).isNull();
    }

    @Test
    void shouldDeleteExpiredFailedWithDistinctFiniteRetentions() throws SQLException {
        DeferXProperties props = new DeferXProperties();
        props.getCleanup().setEnabled(true);
        props.getCleanup().setInterval(Duration.ofHours(1));
        props.getCleanup().setSuccessRetention(Duration.ofHours(1));
        props.getCleanup().setCancelledRetention(Duration.ofHours(2));
        props.getCleanup().setFailedRetention("3h");
        DeferXCleanup distinct = new DeferXCleanup(jdbcResources, props, taskRepository);

        Instant now = taskRepository.queryDbNow();
        UUID successExpired = UUID.randomUUID();
        UUID successKeep = UUID.randomUUID();
        UUID cancelledExpired = UUID.randomUUID();
        UUID cancelledKeep = UUID.randomUUID();
        UUID failedExpired = UUID.randomUUID();
        UUID failedKeep = UUID.randomUUID();
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, successExpired, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, now.minus(Duration.ofMinutes(70)), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, successKeep, DeferXTaskRepository.STATUS_SUCCESS,
                    BASE_TIME, now.minus(Duration.ofMinutes(50)), 1);
            CleanupFixtureWriter.insert(conn, DIALECT, cancelledExpired, DeferXTaskRepository.STATUS_CANCELLED,
                    BASE_TIME, now.minus(Duration.ofMinutes(130)), 0);
            CleanupFixtureWriter.insert(conn, DIALECT, cancelledKeep, DeferXTaskRepository.STATUS_CANCELLED,
                    BASE_TIME, now.minus(Duration.ofMinutes(110)), 0);
            CleanupFixtureWriter.insert(conn, DIALECT, failedExpired, DeferXTaskRepository.STATUS_FAILED,
                    BASE_TIME, now.minus(Duration.ofMinutes(190)), 5);
            CleanupFixtureWriter.insert(conn, DIALECT, failedKeep, DeferXTaskRepository.STATUS_FAILED,
                    BASE_TIME, now.minus(Duration.ofMinutes(170)), 5);
        }

        int deleted = distinct.runOnce();
        assertThat(deleted).isEqualTo(3);
        assertThat(exists(successExpired)).isFalse();
        assertThat(exists(successKeep)).isTrue();
        assertThat(exists(cancelledExpired)).isFalse();
        assertThat(exists(cancelledKeep)).isTrue();
        assertThat(exists(failedExpired)).isFalse();
        assertThat(exists(failedKeep)).isTrue();
    }

    @Test
    void shouldCapBatchWithoutShrinkingTruncateTailAndAvoidStarvation() throws SQLException {
        Instant finishedAt = taskRepository.queryDbNow().minus(Duration.ofHours(2));
        DeferXProperties smallProps = new DeferXProperties();
        smallProps.getCleanup().setEnabled(true);
        smallProps.getCleanup().setInterval(Duration.ofHours(1));
        smallProps.getCleanup().setSuccessRetention(Duration.ofHours(1));
        smallProps.getCleanup().setCancelledRetention(Duration.ofHours(1));
        smallProps.getCleanup().setFailedRetention("never");
        DeferXCleanup smallBudget = new DeferXCleanup(jdbcResources, smallProps, taskRepository, 32, 256);

        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 40; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
        }
        assertThat(smallBudget.runOnce()).isEqualTo(40);
        // 剩余不足 32 条时仍请求 LIMIT 32，不先 COUNT
        List<Integer> successLimits = new ArrayList<>();
        List<Short> statuses = smallBudget.lastQueriedStatuses();
        List<Integer> limits = smallBudget.lastListLimits();
        for (int i = 0; i < statuses.size(); i++) {
            if (statuses.get(i) == DeferXTaskRepository.STATUS_SUCCESS) {
                successLimits.add(limits.get(i));
            }
        }
        assertThat(successLimits)
                .as("40 条 SUCCESS 应分两批请求，且第二批仍请求 LIMIT 32 不缩水")
                .containsExactly(32, 32);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isZero();

        // 混合 40 SUCCESS + 230 CANCELLED：触发尾批预算截断（剩余 24 < 32）
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 40; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
            for (int i = 0; i < 230; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_CANCELLED, BASE_TIME, finishedAt, 0);
            }
        }
        assertThat(smallBudget.runOnce()).isEqualTo(256);
        assertThat(smallBudget.lastListLimits()).contains(24);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isZero();
        assertThat(countStatus(DeferXTaskRepository.STATUS_CANCELLED)).isEqualTo(14);
        assertThat(smallBudget.runOnce()).isEqualTo(14);

        // 混合 300 SUCCESS + 64 CANCELLED：SUCCESS 积压不得饿死 CANCELLED
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 300; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
            for (int i = 0; i < 64; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_CANCELLED, BASE_TIME, finishedAt, 0);
            }
        }
        assertThat(smallBudget.runOnce()).isEqualTo(256);
        assertThat(countStatus(DeferXTaskRepository.STATUS_CANCELLED))
                .as("SUCCESS 大量积压时单轮仍应推进 CANCELLED 清理")
                .isZero();
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isEqualTo(108);

        // 默认预算（批 100 / 轮 5,000）：单轮应可一次清空 350 条（突破旧 256 上限）
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 242; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
        }
        assertThat(cleanup.runOnce())
                .as("默认单轮预算应一次性清空全部 350 条过期 SUCCESS 行")
                .isEqualTo(350);
        assertThat(countStatus(DeferXTaskRepository.STATUS_SUCCESS)).isZero();
    }

    @Test
    void shouldUseFinishedIndexAndAllowIndependentCleanupsToRaceAcrossBatches() throws SQLException {
        Instant finishedAt = taskRepository.queryDbNow().minus(Duration.ofHours(2));
        Instant cutoff = taskRepository.queryDbNow().minus(Duration.ofHours(1));
        List<UUID> ids = new ArrayList<>();
        Instant recentFinishedAt = taskRepository.queryDbNow().minusSeconds(30);
        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 8; i++) {
                UUID id = UUID.randomUUID();
                ids.add(id);
                CleanupFixtureWriter.insert(conn, DIALECT, id,
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
            }
            // 写入非过期背景行以体现索引选择性
            for (int i = 0; i < 300; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, recentFinishedAt, 1);
            }
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("ANALYZE TABLE deferx_task");
            }
        }
        String plan = explainCleanupSelect(cutoff);
        System.out.println("MySQL-Issue12-EXPLAIN\n" + plan);
        assertThat(plan).contains("key=idx_deferx_task_finished");

        int first = taskRepository.deleteFinished(ids, DeferXTaskRepository.STATUS_SUCCESS, cutoff);
        int second = taskRepository.deleteFinished(ids, DeferXTaskRepository.STATUS_SUCCESS, cutoff);
        assertThat(first).isEqualTo(8);
        assertThat(second).isZero();

        try (Connection conn = openIndependent()) {
            for (int i = 0; i < 80; i++) {
                CleanupFixtureWriter.insert(conn, DIALECT, UUID.randomUUID(),
                        DeferXTaskRepository.STATUS_CANCELLED, BASE_TIME, finishedAt, 0);
            }
        }
        DeferXProperties props = new DeferXProperties();
        props.getCleanup().setEnabled(true);
        props.getCleanup().setInterval(Duration.ofHours(1));
        props.getCleanup().setSuccessRetention(Duration.ofHours(1));
        props.getCleanup().setCancelledRetention(Duration.ofHours(1));
        props.getCleanup().setFailedRetention("never");
        DeferXCleanup peerA = new DeferXCleanup(jdbcResources, props, taskRepository);
        DeferXCleanup peerB = new DeferXCleanup(jdbcResources, props, taskRepository);
        CountDownLatch gate = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<Integer> taskA = () -> {
                gate.await();
                return peerA.runOnce();
            };
            Callable<Integer> taskB = () -> {
                gate.await();
                return peerB.runOnce();
            };
            Future<Integer> a = pool.submit(taskA);
            Future<Integer> b = pool.submit(taskB);
            gate.countDown();
            int total = a.get() + b.get();
            assertThat(total).isEqualTo(80);
            assertThat(countStatus(DeferXTaskRepository.STATUS_CANCELLED)).isZero();
        } catch (Exception ex) {
            throw new IllegalStateException(ex);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void shouldAutoRunCleanupLoopOnShortInterval() throws Exception {
        Instant finishedAt = taskRepository.queryDbNow().minus(Duration.ofHours(2));
        UUID id = UUID.randomUUID();
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, id,
                    DeferXTaskRepository.STATUS_SUCCESS, BASE_TIME, finishedAt, 1);
        }
        DeferXProperties props = new DeferXProperties();
        props.getCleanup().setEnabled(true);
        props.getCleanup().setInterval(Duration.ofMillis(100));
        props.getCleanup().setSuccessRetention(Duration.ofHours(1));
        props.getCleanup().setCancelledRetention(Duration.ofHours(1));
        props.getCleanup().setFailedRetention("never");
        DeferXCleanup scheduled = new DeferXCleanup(jdbcResources, props, taskRepository);
        scheduled.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && exists(id)) {
                Thread.sleep(25);
            }
            assertThat(exists(id)).as("后台 runLoop 应在短间隔内自动删除过期行").isFalse();
        } finally {
            scheduled.stop();
        }
        assertThat(scheduled.isRunning()).isFalse();
    }

    @Test
    void shouldWriteFinishedAtAtomicallyReleaseActiveKeyAndKeepRetryPendingWithoutFinishedAt() throws SQLException {
        UUID successId = UUID.randomUUID();
        UUID successToken = UUID.randomUUID();
        UUID rollbackId = UUID.randomUUID();
        UUID rollbackToken = UUID.randomUUID();
        UUID failedId = UUID.randomUUID();
        UUID failedToken = UUID.randomUUID();
        UUID retryId = UUID.randomUUID();
        UUID retryToken = UUID.randomUUID();
        String failedKey = "expired-failed-key";
        String retryKey = "expired-retry-key";
        Instant now = BASE_TIME;
        try (Connection conn = openIndependent()) {
            CleanupFixtureWriter.insert(conn, DIALECT, successId, DeferXTaskRepository.STATUS_PROCESSING,
                    now, null, 1, successToken);
            CleanupFixtureWriter.insert(conn, DIALECT, rollbackId, DeferXTaskRepository.STATUS_PROCESSING,
                    now, null, 1, rollbackToken);
            // 夹具 PROCESSING 租约落在 2020-01-01T00:00:30Z，相对当前 DB 时间已过期
            CleanupFixtureWriter.insert(conn, DIALECT, failedId, "CLEANUP_PROBE_EVENT", failedKey,
                    DeferXTaskRepository.STATUS_PROCESSING, now, null, 5, failedToken);
            CleanupFixtureWriter.insert(conn, DIALECT, retryId, "CLEANUP_PROBE_EVENT", retryKey,
                    DeferXTaskRepository.STATUS_PROCESSING, now, null, 1, retryToken);
        }

        TransactionTemplate tx = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        tx.executeWithoutResult(status ->
                assertThat(taskRepository.markSuccess(successId, successToken, taskRepository.queryDbNow())).isTrue());
        assertThat(statusOf(successId)).isEqualTo(DeferXTaskRepository.STATUS_SUCCESS);
        assertThat(finishedAt(successId)).isNotNull();

        try {
            tx.executeWithoutResult(status -> {
                assertThat(taskRepository.markSuccess(rollbackId, rollbackToken, taskRepository.queryDbNow())).isTrue();
                status.setRollbackOnly();
            });
        } catch (RuntimeException ignored) {
            // rollbackOnly 不抛
        }
        assertThat(statusOf(rollbackId)).isEqualTo(DeferXTaskRepository.STATUS_PROCESSING);
        assertThat(finishedAt(rollbackId)).isNull();

        // 带 @DeferXKey 的过期失败必须写 finished_at、释放 active_key、保留 business_key 原文
        tx.executeWithoutResult(status ->
                assertThat(taskRepository.markExpiredFailed(failedId, failedToken, "LEASE:expired", taskRepository.queryDbNow())).isTrue());
        assertThat(statusOf(failedId)).isEqualTo(DeferXTaskRepository.STATUS_FAILED);
        assertThat(finishedAt(failedId)).isNotNull();
        assertThat(activeKeyOf(failedId)).isNull();
        assertThat(businessKeyOf(failedId)).isEqualTo(failedKey);
        ScheduleResult recreated = scheduler.schedule(
                new CleanupProbeEvent(failedKey), Instant.parse("2030-01-01T00:00:00Z"));
        assertThat(recreated).as("终态释放 active_key 后同键应可重新创建").isInstanceOf(ScheduleResult.Created.class);

        // 真实过期恢复回 PENDING 等待重试：不得写 finished_at，active_key 仍须占用
        tx.executeWithoutResult(status -> {
            Instant dbNow = taskRepository.queryDbNow();
            assertThat(taskRepository.markExpiredRecoveredPending(
                    retryId, retryToken, dbNow.plusSeconds(10), "LEASE:expired", dbNow)).isTrue();
        });
        assertThat(statusOf(retryId)).isEqualTo(DeferXTaskRepository.STATUS_PENDING);
        assertThat(finishedAt(retryId)).isNull();
        assertThat(activeKeyOf(retryId)).isNotNull();

        ScheduleResult created = scheduler.schedule(
                new CleanupProbeEvent("cancel-me"), Instant.parse("2030-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        UUID cancelId = ((ScheduleResult.Created) created).taskId();
        scheduler.cancel(cancelId);
        assertThat(statusOf(cancelId)).isEqualTo(DeferXTaskRepository.STATUS_CANCELLED);
        assertThat(finishedAt(cancelId)).isNotNull();
    }

    private static String explainCleanupSelect(Instant cutoff) throws SQLException {
        String sql = """
                EXPLAIN SELECT id FROM deferx_task
                WHERE `status` = 2 AND finished_at IS NOT NULL AND finished_at < ?
                ORDER BY finished_at, id
                LIMIT 32
                """;
        StringBuilder out = new StringBuilder();
        try (Connection conn = openIndependent(); PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, MYSQL_UTC.format(cutoff));
            try (ResultSet rs = ps.executeQuery()) {
                int cols = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    for (int i = 1; i <= cols; i++) {
                        if (i > 1) {
                            out.append('\t');
                        }
                        out.append(rs.getMetaData().getColumnLabel(i)).append('=').append(rs.getString(i));
                    }
                    out.append('\n');
                }
            }
        }
        return out.toString();
    }

    private static boolean exists(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    private static short statusOf(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT `status` FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getShort(1);
            }
        }
    }

    private static byte[] activeKeyOf(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT active_key FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getBytes(1);
            }
        }
    }

    private static String businessKeyOf(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement("SELECT business_key FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getString(1);
            }
        }
    }

    private static Instant finishedAt(UUID id) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, CleanupFixtureWriter.uuidToBytes(id));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                String raw = rs.getString(1);
                if (raw == null) {
                    return null;
                }
                return java.time.LocalDateTime.parse(
                                raw, DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS"))
                        .toInstant(ZoneOffset.UTC);
            }
        }
    }

    private static int countStatus(short status) throws SQLException {
        try (Connection conn = openIndependent();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT COUNT(*) FROM deferx_task WHERE `status` = ?")) {
            ps.setShort(1, status);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private static Connection openIndependent() throws SQLException {
        return DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    @DeferXType("CLEANUP_PROBE_EVENT")
    record CleanupProbeEvent(@io.github.codingox.deferx.DeferXKey String name) {
    }

    public static class CleanupProbeListener {
        @DeferXListener
        public void onEvent(CleanupProbeEvent event) {
        }
    }

    static final class DbHolder {
        static volatile DataSource dataSource;
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MySqlCleanupApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        CleanupProbeListener cleanupProbeListener() {
            return new CleanupProbeListener();
        }
    }
}
