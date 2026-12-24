package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.HikariPoolMXBean;
import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Value;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 3（AC 2）双库抽象容器测试：连接池饥饿双池对照。
 *
 * <p>副本 A 与副本 B 各自拥有独立 Spring 上下文与独立 {@link HikariDataSource} 连接池；
 * 所有 DB 时间、租约与状态核对均通过独立 {@code DriverManager} 观察连接执行，绝不占用 A/B 连接池。
 * 监听不持有业务事务锁，由测试屏障显式借尽 A 池全部 2 条连接，避免与 B 的监听产生无关行锁阻塞。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue13PoolStarvationContainerTest {

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final long ORDER_ID = 13301L;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(35);

    private static final Map<String, ReplicaFixture> FIXTURES = new ConcurrentHashMap<>();

    private long testStartNanos;
    private ReplicaHandle replicaA;
    private ReplicaHandle replicaB;
    private String replicaKeyA;
    private String replicaKeyB;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract Instant readDbNow(Connection observer) throws SQLException;

    protected abstract TaskSnapshot readTaskSnapshot(Connection observer, UUID taskId) throws SQLException;

    protected abstract String dbLabel();

    @BeforeEach
    void resetState() throws SQLException {
        testStartNanos = System.nanoTime();
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        replicaKeyA = "slice3-a-" + suffix;
        replicaKeyB = "slice3-b-" + suffix;
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @AfterEach
    void tearDown() {
        releaseHandle(replicaA);
        releaseHandle(replicaB);
        replicaA = null;
        replicaB = null;
        if (replicaKeyA != null) {
            FIXTURES.remove(replicaKeyA);
        }
        if (replicaKeyB != null) {
            FIXTURES.remove(replicaKeyB);
        }
    }

    /**
     * 用例 1：连接池饥饿发生后，在真实 DB 租约到期前释放连接并成功续租；
     * B 副本使用独立连接池与 {@link DeferXTaskRepository} 持旧快照恢复必须被拒绝，B 监听入口次数为 0。
     */
    @Test
    void shouldKeepLeaseAndRejectOldSnapshotWhenConnectionRecoversBeforeExpiry() throws SQLException {
        replicaA = startReplica(
                replicaKeyA,
                "issue13-slice3-pool-a",
                2,
                500L,
                Duration.ofSeconds(4),
                Duration.ofMillis(500),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofSeconds(1));
        replicaB = startReplica(
                replicaKeyB,
                "issue13-slice3-pool-b",
                3,
                2000L,
                Duration.ofSeconds(4),
                Duration.ofMillis(500),
                Duration.ofMillis(250),
                Duration.ofMillis(200),
                Duration.ofSeconds(1));
        assertThat(replicaB.pool()).isNotSameAs(replicaA.pool());
        assertThat(replicaB.pool().getPoolName()).isNotEqualTo(replicaA.pool().getPoolName());

        UUID taskId = schedulePastDueOrder(replicaA.scheduler());

        // 1. A 领取任务并进入监听阻塞，记录 tokenA、leaseUntil1、executionIdA
        DualReplicaTestHarness.awaitLatch(replicaA.fixture().entered, EVENT_WAIT, "等待 A 进入监听阻塞");
        DbCallEvent claimA = replicaA.observer().awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 A CLAIM 提交");
        TaskSnapshot afterClaim = readSnapshot(taskId);
        UUID tokenA = afterClaim.claimToken();
        Instant leaseUntil1 = afterClaim.leaseUntil();
        UUID executionIdA = replicaA.fixture().lastExecutionId.get();
        assertThat(afterClaim.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterClaim.attempts()).isEqualTo(1);
        assertThat(tokenA).isNotNull();
        assertThat(leaseUntil1).isNotNull();
        assertThat(executionIdA).isEqualTo(taskId);
        assertThat(claimA.claimToken()).isEqualTo(tokenA);

        List<Connection> held = new ArrayList<>();
        try {
            // 2. 屏障借尽 A 池全部 2 条连接，核对 active == 2 && idle == 0
            HikariPoolMXBean poolMxA = replicaA.pool().getHikariPoolMXBean();
            while (held.size() < replicaA.pool().getMaximumPoolSize()) {
                held.add(replicaA.pool().getConnection());
            }
            assertThat(poolMxA.getActiveConnections()).isEqualTo(2);
            assertThat(poolMxA.getIdleConnections()).isZero();
            logLine("case1-pool-exhausted", "active=" + poolMxA.getActiveConnections()
                    + " idle=" + poolMxA.getIdleConnections()
                    + " tokenA=" + tokenA + " leaseUntil1=" + leaseUntil1);

            // 3. 等待 A 续租观察到至少一次 CONNECTION_ACQUISITION_FAILED（writeStarted=false）
            DbCallEvent starvation = replicaA.observer().awaitEvent(
                    e -> e.operation() == DbOperation.RENEW
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED,
                    EVENT_WAIT,
                    "等待 A 续租触发 CONNECTION_ACQUISITION_FAILED");
            assertThat(starvation.writeStarted()).isFalse();

            TaskSnapshot duringStarvation = readSnapshot(taskId);
            assertThat(duringStarvation.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(duringStarvation.attempts()).isEqualTo(1);
            assertThat(duringStarvation.claimToken()).isEqualTo(tokenA);
            assertThat(duringStarvation.leaseUntil()).isEqualTo(leaseUntil1);
            logLine("case1-renew-starved", "outcome=" + starvation.outcome()
                    + " writeStarted=" + starvation.writeStarted()
                    + " durationMs=" + TimeUnit.NANOSECONDS.toMillis(starvation.durationNanos())
                    + " active=" + poolMxA.getActiveConnections()
                    + " idle=" + poolMxA.getIdleConnections()
                    + " leaseUntil=" + duringStarvation.leaseUntil());

            // 4. 在真实 DB 租约到期前释放 A 池屏障归还连接
            Instant dbNowBeforeRelease = readCurrentDbNow();
            assertThat(dbNowBeforeRelease)
                    .as("释放 A 池屏障时 DB 时间必须仍早于原租约 leaseUntil1")
                    .isBefore(leaseUntil1);
            releaseConnections(held);
            logLine("case1-pool-released", "dbNow=" + dbNowBeforeRelease
                    + " leaseUntil1=" + leaseUntil1
                    + " remainingMs=" + Duration.between(dbNowBeforeRelease, leaseUntil1).toMillis());
        } finally {
            releaseConnections(held);
        }

        // 5. 等待 A 续租成功（COMMITTED），独立连接核实 leaseUntil2 > leaseUntil1
        DbCallEvent renewCommitted = replicaA.observer().awaitEvent(
                e -> e.operation() == DbOperation.RENEW
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 A 恢复连接后 RENEW 提交");
        TaskSnapshot afterRenew = readSnapshot(taskId);
        Instant leaseUntil2 = afterRenew.leaseUntil();
        assertThat(afterRenew.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterRenew.attempts()).isEqualTo(1);
        assertThat(afterRenew.claimToken()).isEqualTo(tokenA);
        assertThat(leaseUntil2).isAfter(leaseUntil1);
        logLine("case1-renew-committed", "renewToken=" + renewCommitted.claimToken()
                + " leaseUntil1=" + leaseUntil1 + " leaseUntil2=" + leaseUntil2);

        // 6. B 独立池与 DeferXTaskRepository 持旧快照 (tokenA, leaseUntil1) 在 dbNow > leaseUntil1 && < currentLease 恢复
        DbNowAndSnapshot staleWindow = awaitOriginalExpiredWhileCurrentValid(taskId, leaseUntil1, EVENT_WAIT);
        DeferXJdbcResources resourcesB = replicaB.context().getBean(DeferXJdbcResources.class);
        DeferXTaskRepository repoB = new DeferXTaskRepository(resourcesB);
        Instant fakeExecuteAt = staleWindow.dbNow().plusSeconds(1);
        boolean recovered = repoB.markExpiredRecoveredPending(
                taskId, tokenA, fakeExecuteAt, "LEASE:expired", staleWindow.dbNow());
        TaskSnapshot afterStaleRecover = readSnapshot(taskId);
        assertThat(recovered)
                .as("旧快照 (tokenA, leaseUntil1) 在租约已续期且未到期时不得恢复，影响行数必须为 0")
                .isFalse();
        assertThat(afterStaleRecover.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterStaleRecover.attempts()).isEqualTo(1);
        assertThat(afterStaleRecover.claimToken()).isEqualTo(tokenA);
        assertThat(afterStaleRecover.leaseUntil()).isAfterOrEqualTo(leaseUntil2);
        logLine("case1-stale-recover-rejected", "recovered=" + recovered
                + " dbNow=" + staleWindow.dbNow()
                + " leaseUntil1=" + leaseUntil1
                + " leaseUntil2=" + leaseUntil2
                + " currentLeaseUntil=" + afterStaleRecover.leaseUntil());

        // 7. 放行 A 监听返回 → 等待 SUCCESS（attempts=1），核实 B 监听入口次数为 0
        replicaA.fixture().allowReturn.countDown();
        replicaA.observer().awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 A 回写 COMPLETE_SUCCESS 提交");
        TaskSnapshot finalRow = readSnapshot(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_SUCCESS);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(finalRow.activeKeyPresent()).isFalse();
        assertThat(replicaA.fixture().entries.get()).isEqualTo(1);
        assertThat(replicaB.fixture().entries.get())
                .as("到期前已续租成功，B 监听不得被调用")
                .isZero();
        logLine("case1-complete", "status=" + finalRow.status()
                + " attempts=" + finalRow.attempts()
                + " entriesA=" + replicaA.fixture().entries.get()
                + " entriesB=" + replicaB.fixture().entries.get()
                + " enteredAMs=" + relMs(replicaA.fixture().enteredNanos.get())
                + " exitedAMs=" + relMs(replicaA.fixture().exitedNanos.get()));
    }

    /**
     * 用例 2：持续饥饿 A 连接池至真实 DB 租约到期；B 独立池经恢复、退避和新领后才进入监听，
     * A 释放连接池并退出监听后其迟到 {@code COMPLETE_SUCCESS} 必须命中 {@code EXPLICIT_REFUSAL}，绝不覆盖 B。
     */
    @Test
    void shouldRecoverBackoffAndReclaimByBWithoutLateOverwriteByA() throws SQLException {
        // 先启动 A，确保 A 首先领取任务并建立租约（lease=2500ms, renew=500ms, initialBackoff=1000ms）
        replicaA = startReplica(
                replicaKeyA,
                "issue13-slice3-pool-a",
                2,
                500L,
                Duration.ofMillis(2500),
                Duration.ofMillis(500),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofSeconds(1));

        UUID taskId = schedulePastDueOrder(replicaA.scheduler());

        // 1. A 领取任务并进入监听阻塞
        DualReplicaTestHarness.awaitLatch(replicaA.fixture().entered, EVENT_WAIT, "等待 A 进入监听阻塞");
        DbCallEvent claimA = replicaA.observer().awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 A CLAIM 提交");
        TaskSnapshot afterClaimA = readSnapshot(taskId);
        UUID tokenA = afterClaimA.claimToken();
        Instant leaseUntil1 = afterClaimA.leaseUntil();
        UUID executionIdA = replicaA.fixture().lastExecutionId.get();
        assertThat(afterClaimA.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterClaimA.attempts()).isEqualTo(1);
        assertThat(tokenA).isNotNull();
        assertThat(leaseUntil1).isNotNull();
        assertThat(executionIdA).isEqualTo(taskId);
        assertThat(claimA.claimToken()).isEqualTo(tokenA);

        List<Connection> held = new ArrayList<>();
        UUID tokenB;
        try {
            // 2. 屏障借尽 A 池全部 2 条连接，核对 active == 2 && idle == 0
            HikariPoolMXBean poolMxA = replicaA.pool().getHikariPoolMXBean();
            while (held.size() < replicaA.pool().getMaximumPoolSize()) {
                held.add(replicaA.pool().getConnection());
            }
            assertThat(poolMxA.getActiveConnections()).isEqualTo(2);
            assertThat(poolMxA.getIdleConnections()).isZero();
            logLine("case2-pool-exhausted", "active=" + poolMxA.getActiveConnections()
                    + " idle=" + poolMxA.getIdleConnections()
                    + " tokenA=" + tokenA + " leaseUntil1=" + leaseUntil1
                    + " enteredAMs=" + relMs(replicaA.fixture().enteredNanos.get()));

            // 启动独立 B 副本（不共享 A 池）
            replicaB = startReplica(
                    replicaKeyB,
                    "issue13-slice3-pool-b",
                    3,
                    2000L,
                    Duration.ofSeconds(5),
                    Duration.ofSeconds(1),
                    Duration.ofMillis(200),
                    Duration.ofMillis(150),
                    Duration.ofSeconds(1));
            assertThat(replicaB.pool()).isNotSameAs(replicaA.pool());
            assertThat(replicaB.pool().getPoolName()).isNotEqualTo(replicaA.pool().getPoolName());

            // 3. 等待 A 续租触发 CONNECTION_ACQUISITION_FAILED，并持续饥饿直到独立连接采样 dbNow >= leaseUntil1
            DbCallEvent firstStarvation = replicaA.observer().awaitEvent(
                    e -> e.operation() == DbOperation.RENEW
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED,
                    EVENT_WAIT,
                    "等待 A 续租连续报 CONNECTION_ACQUISITION_FAILED");
            assertThat(firstStarvation.writeStarted()).isFalse();

            Instant expiredDbNow = awaitDbNowAtOrAfter(leaseUntil1, EVENT_WAIT);
            assertThat(poolMxA.getActiveConnections()).isEqualTo(2);
            assertThat(poolMxA.getIdleConnections()).isZero();
            int starvationCountAtExpiry = replicaA.observer().count(
                    e -> e.operation() == DbOperation.RENEW
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.CONNECTION_ACQUISITION_FAILED);
            logLine("case2-lease-expired-while-starved", "dbNow=" + expiredDbNow
                    + " leaseUntil1=" + leaseUntil1
                    + " active=" + poolMxA.getActiveConnections()
                    + " idle=" + poolMxA.getIdleConnections()
                    + " starvationRenewCount=" + starvationCountAtExpiry);

            // 4a. 恢复：B 独立池完成 RECOVER 提交
            DbCallEvent recoverEvent = replicaB.observer().awaitEvent(
                    e -> e.operation() == DbOperation.RECOVER
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.COMMITTED,
                    EVENT_WAIT,
                    "等待 B 完成过期恢复 RECOVER 提交");
            long recoverObservedNanos = replicaB.observer().observedNanos(recoverEvent);
            Instant recoverDbNow = recoverEvent.dbNowAfterLock();
            assertThat(recoverDbNow)
                    .as("恢复裁决 DB 时间必须 >= 原租约到期时间 leaseUntil1")
                    .isAfterOrEqualTo(leaseUntil1);

            // 4b. 退避：立即用独立连接读取 PENDING 状态与 execute_at（有 1s 退避窗口）
            TaskSnapshot afterRecover = readSnapshot(taskId);
            assertThat(afterRecover.status())
                    .as("恢复后任务必须回到 PENDING 并等待退避（initialBackoff=1s）")
                    .isEqualTo(STATUS_PENDING);
            assertThat(afterRecover.attempts()).isEqualTo(1);
            assertThat(afterRecover.claimToken()).isNull();
            assertThat(afterRecover.lastError()).isEqualTo("LEASE:expired");
            assertThat(afterRecover.executeAt())
                    .as("恢复后的 execute_at 必须晚于恢复 DB 时间")
                    .isAfter(recoverDbNow);
            long backoffMs = Duration.between(recoverDbNow, afterRecover.executeAt()).toMillis();
            assertThat(backoffMs).isGreaterThanOrEqualTo(900L);
            logLine("case2-recovered-with-backoff", "recoverDbNow=" + recoverDbNow
                    + " executeAt=" + afterRecover.executeAt()
                    + " backoffMs=" + backoffMs
                    + " attempts=" + afterRecover.attempts()
                    + " lastError=" + afterRecover.lastError()
                    + " recoverObservedMs=" + relMs(recoverObservedNanos));

            // 4c. 新领：退避到期后 B 领取（attempts=2, tokenB != tokenA, 同 executionId）并进入监听阻塞
            DbCallEvent claimB = replicaB.observer().awaitEvent(
                    e -> e.operation() == DbOperation.CLAIM
                            && taskId.equals(e.taskId())
                            && e.outcome() == DbOutcomeKind.COMMITTED,
                    EVENT_WAIT,
                    "等待退避到期后 B 完成新领 CLAIM 提交");
            long claimBObservedNanos = replicaB.observer().observedNanos(claimB);
            tokenB = claimB.claimToken();
            assertThat(tokenB).isNotNull().isNotEqualTo(tokenA);
            assertThat(claimB.dbNowAfterLock())
                    .as("新领裁决时间必须 >= 退避目标时间 execute_at")
                    .isAfterOrEqualTo(afterRecover.executeAt());

            DualReplicaTestHarness.awaitLatch(replicaB.fixture().entered, EVENT_WAIT, "等待 B 进入监听栅栏阻塞");
            long enteredBNanos = replicaB.fixture().enteredNanos.get();
            UUID executionIdB = replicaB.fixture().lastExecutionId.get();
            int attemptB = replicaB.fixture().lastAttempt.get();
            assertThat(executionIdB).isEqualTo(executionIdA);
            assertThat(attemptB).isEqualTo(2);
            assertThat(enteredBNanos).isGreaterThanOrEqualTo(recoverObservedNanos);
            assertThat(enteredBNanos).isGreaterThanOrEqualTo(claimBObservedNanos);

            TaskSnapshot afterClaimB = readSnapshot(taskId);
            assertThat(afterClaimB.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(afterClaimB.attempts()).isEqualTo(2);
            assertThat(afterClaimB.claimToken()).isEqualTo(tokenB);
            logLine("case2-reclaimed-by-b", "tokenA=" + tokenA + " tokenB=" + tokenB
                    + " executionIdA=" + executionIdA + " executionIdB=" + executionIdB
                    + " attempts=" + afterClaimB.attempts()
                    + " claimBDbNow=" + claimB.dbNowAfterLock()
                    + " claimBObservedMs=" + relMs(claimBObservedNanos)
                    + " enteredBMs=" + relMs(enteredBNanos));

            // 5. 释放 A 池屏障并立即放行 A 监听退出，等待迟到 COMPLETE_SUCCESS 命中 EXPLICIT_REFUSAL
            releaseConnections(held);
            replicaA.fixture().allowReturn.countDown();
        } finally {
            releaseConnections(held);
            replicaA.fixture().allowReturn.countDown();
        }

        DbCallEvent lateWriteA = replicaA.observer().awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS && taskId.equals(e.taskId()),
                EVENT_WAIT,
                "等待 A 退出监听后尝试迟到 COMPLETE_SUCCESS 回写");
        assertThat(lateWriteA.outcome())
                .as("A 的迟到 COMPLETE_SUCCESS 必须被 DB 明确拒绝，不得覆盖 B")
                .isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
        assertThat(lateWriteA.writeStarted()).isFalse();
        assertThat(lateWriteA.detail()).isEqualTo("ownership-lost");
        assertThat(lateWriteA.claimToken()).isEqualTo(tokenA);

        TaskSnapshot whileBHolds = readSnapshot(taskId);
        assertThat(whileBHolds.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(whileBHolds.attempts()).isEqualTo(2);
        assertThat(whileBHolds.claimToken()).isEqualTo(tokenB);
        logLine("case2-late-write-a-refused", "outcome=" + lateWriteA.outcome()
                + " writeStarted=" + lateWriteA.writeStarted()
                + " detail=" + lateWriteA.detail()
                + " exitedAMs=" + relMs(replicaA.fixture().exitedNanos.get())
                + " dbStatus=" + whileBHolds.status()
                + " dbAttempts=" + whileBHolds.attempts()
                + " dbToken=" + whileBHolds.claimToken());

        // 6. 放行 B 监听退出 → 最终 SUCCESS（attempts=2、finished_at 非空、active_key 释放）
        replicaB.fixture().allowReturn.countDown();
        replicaB.observer().awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 B 回写 COMPLETE_SUCCESS 提交");
        TaskSnapshot finalRow = readSnapshot(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_SUCCESS);
        assertThat(finalRow.attempts()).isEqualTo(2);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(finalRow.activeKeyPresent()).isFalse();
        assertThat(replicaA.fixture().entries.get()).isEqualTo(1);
        assertThat(replicaB.fixture().entries.get()).isEqualTo(1);
        logLine("case2-complete", "status=" + finalRow.status()
                + " attempts=" + finalRow.attempts()
                + " finishedAt=" + finalRow.finishedAt()
                + " activeKeyPresent=" + finalRow.activeKeyPresent()
                + " enteredAMs=" + relMs(replicaA.fixture().enteredNanos.get())
                + " exitedAMs=" + relMs(replicaA.fixture().exitedNanos.get())
                + " enteredBMs=" + relMs(replicaB.fixture().enteredNanos.get())
                + " exitedBMs=" + relMs(replicaB.fixture().exitedNanos.get()));
    }

    private ReplicaHandle startReplica(
            String fixtureKey,
            String poolName,
            int maxPoolSize,
            long connectionTimeoutMs,
            Duration leaseDuration,
            Duration renewInterval,
            Duration recoveryInterval,
            Duration scanInterval,
            Duration initialBackoff) {
        ReplicaFixture fixture = new ReplicaFixture();
        HikariConfig config = new HikariConfig();
        config.setPoolName(poolName);
        config.setJdbcUrl(jdbcUrl());
        config.setUsername(username());
        config.setPassword(password());
        config.setDriverClassName(driverClassName());
        config.setMaximumPoolSize(maxPoolSize);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(connectionTimeoutMs);
        HikariDataSource pool = new HikariDataSource(config);
        fixture.dataSource = pool;
        FIXTURES.put(fixtureKey, fixture);

        SpringApplication app = new SpringApplication(Slice3ReplicaApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext context = app.run(
                "--test.replica.key=" + fixtureKey,
                "--deferx.redis.enabled=false",
                "--deferx.cleanup.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms",
                "--deferx.worker.recovery-interval=" + recoveryInterval.toMillis() + "ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=" + leaseDuration.toMillis() + "ms",
                "--deferx.execution.renew-interval=" + renewInterval.toMillis() + "ms",
                "--deferx.execution.max-duration=60s",
                "--deferx.retry.initial-backoff=" + initialBackoff.toMillis() + "ms",
                "--deferx.retry.max-backoff=5s"
        );
        DeferXScheduler scheduler = context.getBean(DeferXScheduler.class);
        DeferXWorker worker = context.getBean(DeferXWorker.class);
        RecordingObserver observer = new RecordingObserver();
        worker.setDiagnosticObserver(observer);
        return new ReplicaHandle(pool, context, scheduler, worker, observer, fixture);
    }

    private static void releaseHandle(ReplicaHandle handle) {
        if (handle == null) {
            return;
        }
        handle.fixture().allowReturn.countDown();
        try {
            handle.context().close();
        } finally {
            handle.pool().close();
        }
    }

    private static void releaseConnections(List<Connection> held) {
        for (Connection conn : held) {
            try {
                conn.close();
            } catch (SQLException ignored) {
                // 收尾忽略已关闭连接
            }
        }
        held.clear();
    }

    private UUID schedulePastDueOrder(DeferXScheduler scheduler) {
        ScheduleResult result = scheduler.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private TaskSnapshot readSnapshot(UUID taskId) throws SQLException {
        try (Connection observer = openIndependentConnection()) {
            return readTaskSnapshot(observer, taskId);
        }
    }

    private Instant readCurrentDbNow() throws SQLException {
        try (Connection observer = openIndependentConnection()) {
            return readDbNow(observer);
        }
    }

    private Instant awaitDbNowAtOrAfter(Instant target, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant last = null;
        while (System.nanoTime() < deadline) {
            last = readCurrentDbNow();
            if (!last.isBefore(target)) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待 DB 时间达到 " + target + " 超时，last=" + last);
    }

    private DbNowAndSnapshot awaitOriginalExpiredWhileCurrentValid(
            UUID taskId, Instant originalLease, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant lastNow = null;
        TaskSnapshot lastSnap = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                lastNow = readDbNow(observer);
                lastSnap = readTaskSnapshot(observer, taskId);
            }
            if (lastSnap.leaseUntil() != null
                    && lastNow.isAfter(originalLease)
                    && lastNow.isBefore(lastSnap.leaseUntil())) {
                return new DbNowAndSnapshot(lastNow, lastSnap);
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待 dbNow 落在 (leaseUntil1, currentLeaseUntil) 超时，"
                + "lastNow=" + lastNow + " original=" + originalLease + " lastSnap=" + lastSnap);
    }

    private long relMs(long nanos) {
        return TimeUnit.NANOSECONDS.toMillis(nanos - testStartNanos);
    }

    private void logLine(String phase, String detail) {
        System.out.println("[Issue13-Slice3 " + dbLabel() + " " + phase + "] t="
                + relMs(System.nanoTime()) + "ms " + detail);
    }

    protected static void tick(Duration wait) {
        CountDownLatch latch = new CountDownLatch(1);
        try {
            latch.await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    protected record TaskSnapshot(
            short status,
            int attempts,
            UUID claimToken,
            Instant executeAt,
            Instant leaseUntil,
            String lastError,
            Instant finishedAt,
            boolean activeKeyPresent
    ) {
    }

    private record DbNowAndSnapshot(Instant dbNow, TaskSnapshot snapshot) {
    }

    private record ReplicaHandle(
            HikariDataSource pool,
            ConfigurableApplicationContext context,
            DeferXScheduler scheduler,
            DeferXWorker worker,
            RecordingObserver observer,
            ReplicaFixture fixture
    ) {
    }

    static final class ReplicaFixture {
        volatile DataSource dataSource;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch allowReturn = new CountDownLatch(1);
        final AtomicInteger entries = new AtomicInteger();
        final AtomicInteger lastAttempt = new AtomicInteger();
        final AtomicReference<UUID> lastExecutionId = new AtomicReference<>();
        final AtomicLong enteredNanos = new AtomicLong();
        final AtomicLong exitedNanos = new AtomicLong();
    }

    private record TimedDbEvent(DbCallEvent event, long observedNanos) {
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        private final List<TimedDbEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void onDbCall(DbCallEvent event) {
            events.add(new TimedDbEvent(event, System.nanoTime()));
        }

        int count(Predicate<DbCallEvent> predicate) {
            int n = 0;
            for (TimedDbEvent item : events) {
                if (predicate.test(item.event())) {
                    n++;
                }
            }
            return n;
        }

        long observedNanos(DbCallEvent target) {
            for (TimedDbEvent item : events) {
                if (item.event() == target) {
                    return item.observedNanos();
                }
            }
            return 0L;
        }

        DbCallEvent awaitEvent(Predicate<DbCallEvent> predicate, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (TimedDbEvent item : events) {
                    if (predicate.test(item.event())) {
                        return item.event();
                    }
                }
                tick(Duration.ofMillis(25));
            }
            throw new AssertionError(desc + " 超时（" + timeout + "），已观察事件="
                    + events.stream().map(TimedDbEvent::event).toList());
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    public static class OrderTimeoutListener {
        private final ReplicaFixture fixture;

        public OrderTimeoutListener(ReplicaFixture fixture) {
            this.fixture = fixture;
        }

        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event, DeferXContext context) {
            fixture.entries.incrementAndGet();
            fixture.lastExecutionId.set(context.executionId());
            fixture.lastAttempt.set(context.attempt());
            fixture.enteredNanos.compareAndSet(0L, System.nanoTime());
            fixture.entered.countDown();
            try {
                DualReplicaTestHarness.awaitLatch(fixture.allowReturn, EVENT_WAIT, "放行监听返回");
            } finally {
                fixture.exitedNanos.set(System.nanoTime());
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
    static class Slice3ReplicaApp {
        @Bean
        ReplicaFixture replicaFixture(@Value("${test.replica.key}") String key) {
            ReplicaFixture fixture = FIXTURES.get(key);
            if (fixture == null) {
                throw new IllegalStateException("未找到测试副本夹具: " + key);
            }
            return fixture;
        }

        @Bean
        DataSource dataSource(ReplicaFixture fixture) {
            return fixture.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderTimeoutListener orderTimeoutListener(ReplicaFixture fixture) {
            return new OrderTimeoutListener(fixture);
        }
    }
}
