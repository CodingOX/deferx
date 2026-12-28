package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WorkerDiagnosticObserver;
import io.github.codingox.deferx.probe.DualReplicaTestHarness;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.DefaultTransactionStatus;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * W-03 规格「附小对照：已开始的监听在关停窗口内完成或超时」双库容器抽象测试基类（纯 DB，加载权威 DDL）。
 *
 * <p>覆盖 ADR-0012 与 W-03 规格表中关于在途监听关停行为的三组核心对照：</p>
 * <ol>
 *   <li>关停窗口内完成：预算内继续续租、拒绝领取新任务、监听完成后正常写回 {@code SUCCESS}；</li>
 *   <li>关停窗口耗尽超时：停止发起新续租、不主动缩短租约或改回 {@code PENDING}，租约到期后由副本 B 恢复再领至 {@code SUCCESS}，旧 A 迟到退出不破坏终态；</li>
 *   <li>关停超时边沿的在途续租成功提交：副本 B 严格以 DB 最终 {@code lease_until} 为准，不在旧租约到期时提前恢复。</li>
 * </ol>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
@Tag("container")
@Timeout(90)
abstract class AbstractW03ShutdownInFlightListenerContainerTest {

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;

    private static final Duration POLL_TICK = Duration.ofMillis(40);
    private static final Duration ENTRY_WAIT = Duration.ofSeconds(15);
    private static final Duration RENEW_WAIT = Duration.ofSeconds(12);
    private static final Duration RECOVERY_WAIT = Duration.ofSeconds(15);
    private static final Duration FINISH_WAIT = Duration.ofSeconds(15);
    private static final Duration INITIAL_BACKOFF = Duration.ofMillis(800);

    private static final Object BOOTSTRAP_LOCK = new Object();
    private static ReplicaBootstrap activeBootstrap;

    protected abstract String label();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract DriverManagerDataSource newReplicaDataSource();

    protected abstract TaskRow readTask(Connection conn, UUID taskId) throws SQLException;

    protected abstract Instant readDbNow(Connection conn) throws SQLException;

    @BeforeEach
    void cleanTables() throws SQLException {
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    /**
     * 对照 1：已开始的监听在关停窗口内继续续租并正常完成写回 SUCCESS，且关停期间不再领取新任务。
     */
    @Test
    void shouldRenewAndCompleteInFlightListenerWithinShutdownWindow() throws Exception {
        long orderId = 50001L;
        long secondOrderId = 50002L;
        insertOrders(orderId, secondOrderId);

        ListenerControl controlA = new ListenerControl(true);
        ConfigurableApplicationContext replicaA = null;
        Thread stopping = null;
        try {
            replicaA = startReplica(
                    controlA,
                    new RenewCommitGate(),
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=150ms",
                    "--deferx.worker.recovery-interval=1s",
                    "--deferx.worker.shutdown-timeout=8s",
                    "--deferx.execution.lease-duration=2s",
                    "--deferx.execution.renew-interval=350ms",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.initial-backoff=800ms",
                    "--deferx.retry.max-backoff=8s"
            );
            DeferXScheduler schedulerA = replicaA.getBean(DeferXScheduler.class);
            DeferXWorker workerA = replicaA.getBean(DeferXWorker.class);

            UUID firstTaskId = schedulePastTask(schedulerA, orderId);
            DualReplicaTestHarness.awaitLatch(controlA.entered, ENTRY_WAIT, "副本 A 进入在途监听");

            TaskRow beforeStop = readTaskIndependent(firstTaskId);
            assertThat(beforeStop.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(beforeStop.attempts()).isEqualTo(1);
            assertThat(beforeStop.leaseUntil()).isNotNull();
            Instant leaseBeforeStop = beforeStop.leaseUntil();
            UUID tokenA = beforeStop.claimToken();

            // 触发优雅关停：在 8s 窗口内等待在途监听，同时确认关停期间不再领取新任务
            stopping = new Thread(workerA::stop, "w03-ctrl1-stop-a");
            stopping.start();
            awaitWorkerStopped(workerA, ENTRY_WAIT);
            assertThat(stopping.isAlive())
                    .as("在途监听尚未退出时，stop() 应在关停窗口内阻塞等待")
                    .isTrue();

            // 关停闸门关闭后投递第二条已到期任务，核验 A 不再新领
            UUID secondTaskId = schedulePastTask(schedulerA, secondOrderId);

            // 核验关停窗口内仍为在途监听持续续租（lease_until 在 stop 发起后被推进）
            TaskRow renewedDuringShutdown = awaitLeaseAdvanced(firstTaskId, leaseBeforeStop, RENEW_WAIT);
            assertThat(renewedDuringShutdown.claimToken())
                    .as("关停窗口内续租不得更换 claim_token")
                    .isEqualTo(tokenA);
            assertThat(renewedDuringShutdown.attempts())
                    .as("关停窗口内续租不得改 attempts")
                    .isEqualTo(1);

            // 放行在途监听，核验业务写入与 SUCCESS 回写均在窗口内完成，stop() 随即返回
            controlA.allowReturn.countDown();
            stopping.join(TimeUnit.SECONDS.toMillis(8));
            assertThat(stopping.isAlive())
                    .as("在途监听退出后，stop() 应立即正常返回")
                    .isFalse();

            TaskRow finished = readTaskIndependent(firstTaskId);
            assertThat(finished.status()).as("窗口内完成的任务应落终态 SUCCESS").isEqualTo(STATUS_SUCCESS);
            assertThat(finished.attempts()).isEqualTo(1);
            assertThat(finished.claimToken()).isNull();
            assertThat(finished.finishedAt()).isNotNull();
            assertThat(readOrderClosedCount(orderId))
                    .as("在途监听业务事务应提交成功")
                    .isEqualTo(1);

            TaskRow untouchedSecond = readTaskIndependent(secondTaskId);
            assertThat(untouchedSecond.status())
                    .as("关停期间新投递任务不得被正在关停的 A 领取")
                    .isEqualTo(STATUS_PENDING);
            assertThat(untouchedSecond.attempts()).isEqualTo(0);
            System.out.println("[" + label() + " 窗口内完成] renewed=" + renewedDuringShutdown + " finished=" + finished);
        } finally {
            controlA.allowReturn.countDown();
            if (stopping != null) {
                stopping.join(TimeUnit.SECONDS.toMillis(3));
            }
            if (replicaA != null) {
                replicaA.close();
            }
        }
    }

    /**
     * 对照 2：关停窗口耗尽后停止发起新续租、不主动缩短租约或改回 PENDING；
     * 租约实际到期后由副本 B 恢复退避并重新领取完成 SUCCESS；旧 A 迟到退出不得污染终态。
     */
    @Test
    void shouldStopRenewingAfterShutdownTimeoutAndLetReplicaBRecoverToSuccess() throws Exception {
        long orderId = 50011L;
        insertOrders(orderId);

        ListenerControl controlA = new ListenerControl(true);
        ListenerControl controlB = new ListenerControl(false);
        AtomicInteger renewCallCountA = new AtomicInteger();
        ConfigurableApplicationContext replicaA = null;
        ConfigurableApplicationContext replicaB = null;
        try {
            replicaA = startReplica(
                    controlA,
                    new RenewCommitGate(),
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=150ms",
                    "--deferx.worker.recovery-interval=500ms",
                    "--deferx.worker.shutdown-timeout=800ms",
                    "--deferx.execution.lease-duration=2600ms",
                    "--deferx.execution.renew-interval=350ms",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.initial-backoff=800ms",
                    "--deferx.retry.max-backoff=8s"
            );
            DeferXScheduler schedulerA = replicaA.getBean(DeferXScheduler.class);
            DeferXWorker workerA = replicaA.getBean(DeferXWorker.class);
            workerA.setDiagnosticObserver(new WorkerDiagnosticObserver() {
                @Override
                public void onDbCall(DbCallEvent event) {
                    if (event.operation() == DbOperation.RENEW) {
                        renewCallCountA.incrementAndGet();
                    }
                }
            });

            UUID taskId = schedulePastTask(schedulerA, orderId);
            DualReplicaTestHarness.awaitLatch(controlA.entered, ENTRY_WAIT, "副本 A 进入在途监听");

            // 同步等待关停窗口（800ms）耗尽返回；在途监听仍被栅栏阻塞
            workerA.stop();
            assertThat(workerA.isRunning()).isFalse();

            TaskRow atTimeout = readTaskIndependent(taskId);
            Instant dbNowAtTimeout = readDbNowIndependent();
            int renewsAtTimeout = renewCallCountA.get();
            assertThat(atTimeout.status())
                    .as("关停超时不得主动改回 PENDING")
                    .isEqualTo(STATUS_PROCESSING);
            assertThat(atTimeout.attempts()).isEqualTo(1);
            assertThat(atTimeout.claimToken()).isNotNull();
            assertThat(atTimeout.leaseUntil())
                    .as("关停超时不得主动缩短租约，此时租约仍应有效。dbNow=%s lease=%s",
                            dbNowAtTimeout, atTimeout.leaseUntil())
                    .isAfter(dbNowAtTimeout);
            UUID tokenA = atTimeout.claimToken();
            Instant leaseAtTimeout = atTimeout.leaseUntil();

            // 跨过至少一个 renew-interval(350ms) 的观察期，核验窗口耗尽后不再发起新续租
            tick(Duration.ofMillis(700));
            TaskRow afterQuietWindow = readTaskIndependent(taskId);
            assertThat(afterQuietWindow.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(afterQuietWindow.claimToken()).isEqualTo(tokenA);
            assertThat(afterQuietWindow.leaseUntil())
                    .as("关停窗口耗尽后不得再续租延长 lease_until")
                    .isEqualTo(leaseAtTimeout);
            assertThat(renewCallCountA.get())
                    .as("关停窗口耗尽后不得再发起新的 RENEW 调用")
                    .isEqualTo(renewsAtTimeout);

            // 启动独立连接的副本 B，等待真实租约到期 → 恢复退避 → 重新领取并完成 SUCCESS
            replicaB = startReplica(
                    controlB,
                    new RenewCommitGate(),
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=150ms",
                    "--deferx.worker.recovery-interval=250ms",
                    "--deferx.worker.shutdown-timeout=5s",
                    "--deferx.execution.lease-duration=3s",
                    "--deferx.execution.renew-interval=1s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.initial-backoff=800ms",
                    "--deferx.retry.max-backoff=8s"
            );

            RecoveredPending recovered = awaitRecoveredPending(taskId, tokenA, RECOVERY_WAIT);
            assertThat(recovered.observedAt())
                    .as("B 过期恢复观察时间不得早于 A 的实际租约到期时刻")
                    .isAfterOrEqualTo(leaseAtTimeout);
            assertThat(recovered.row().attempts())
                    .as("过期恢复不增加、不返还已消耗次数")
                    .isEqualTo(1);
            assertThat(recovered.row().executeAt())
                    .as("恢复后 execute_at 不得早于原租约加首轮退避")
                    .isAfterOrEqualTo(leaseAtTimeout.plus(INITIAL_BACKOFF));

            TaskRow finishedByB = awaitTaskSuccess(taskId, FINISH_WAIT);
            assertThat(finishedByB.attempts()).as("B 再领并成功后 attempts 应为 2").isEqualTo(2);
            assertThat(finishedByB.claimToken()).isNull();
            assertThat(finishedByB.finishedAt()).isNotNull();
            assertThat(controlB.entries.get()).isEqualTo(1);
            assertThat(readOrderClosedCount(orderId)).isEqualTo(1);
            Instant finishedAtByB = finishedByB.finishedAt();

            // 放行仍卡在旧 A 线程中的在途监听，验证旧 A 迟到退出与回写不得污染已完成的终态
            controlA.allowReturn.countDown();
            DualReplicaTestHarness.awaitLatch(controlA.exited, ENTRY_WAIT, "旧 A 迟到监听退出");
            tick(Duration.ofMillis(300));

            TaskRow afterLateAExit = readTaskIndependent(taskId);
            assertThat(afterLateAExit.status()).isEqualTo(STATUS_SUCCESS);
            assertThat(afterLateAExit.attempts()).isEqualTo(2);
            assertThat(afterLateAExit.finishedAt())
                    .as("旧 A 迟到退出不得覆盖 B 写入的 finished_at")
                    .isEqualTo(finishedAtByB);
            System.out.println("[" + label() + " 窗口超时接管] leaseAtTimeout=" + leaseAtTimeout
                    + " recovered=" + recovered.row() + " finishedByB=" + finishedByB);
        } finally {
            controlA.allowReturn.countDown();
            controlB.allowReturn.countDown();
            if (replicaB != null) {
                replicaB.close();
            }
            if (replicaA != null) {
                replicaA.close();
            }
        }
    }

    /**
     * 对照 3：关停窗口耗尽边沿已有在途续租事务在 stop() 返回后成功提交，
     * 副本 B 仍严格以 DB 最终提交后的 lease_until 为准，不在旧租约到期时提前恢复。
     */
    @Test
    void shouldHonorCommittedInFlightRenewLeaseOnReplicaBRecovery() throws Exception {
        long orderId = 50021L;
        insertOrders(orderId);

        ListenerControl controlA = new ListenerControl(true);
        ListenerControl controlB = new ListenerControl(false);
        RenewCommitGate renewGate = new RenewCommitGate();
        ConfigurableApplicationContext replicaA = null;
        ConfigurableApplicationContext replicaB = null;
        try {
            // renew-interval=1200ms 且 lease-duration=2600ms，确保首次续租提交后新租约比初始租约晚约 1.2s
            replicaA = startReplica(
                    controlA,
                    renewGate,
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=150ms",
                    "--deferx.worker.recovery-interval=5s",
                    "--deferx.worker.shutdown-timeout=400ms",
                    "--deferx.execution.lease-duration=2600ms",
                    "--deferx.execution.renew-interval=1200ms",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.initial-backoff=800ms",
                    "--deferx.retry.max-backoff=8s"
            );
            DeferXScheduler schedulerA = replicaA.getBean(DeferXScheduler.class);
            DeferXWorker workerA = replicaA.getBean(DeferXWorker.class);

            renewGate.armed.set(true);
            UUID taskId = schedulePastTask(schedulerA, orderId);
            DualReplicaTestHarness.awaitLatch(controlA.entered, ENTRY_WAIT, "副本 A 进入在途监听");

            TaskRow initialClaim = readTaskIndependent(taskId);
            UUID tokenA = initialClaim.claimToken();
            Instant leaseBeforeRenew = initialClaim.leaseUntil();
            assertThat(tokenA).isNotNull();
            assertThat(leaseBeforeRenew).isNotNull();

            // 捕获首笔在途续租事务：已执行锁后 UPDATE，卡在提交前
            DualReplicaTestHarness.awaitLatch(renewGate.ready, RENEW_WAIT, "在途续租事务抵达提交前栅栏");
            TaskRow uncommittedCheck = readTaskIndependent(taskId);
            assertThat(uncommittedCheck.leaseUntil())
                    .as("在途续租尚未提交时，独立连接应仍看到初始租约")
                    .isEqualTo(leaseBeforeRenew);

            // 关停窗口(400ms)在续租提交完成前耗尽返回
            workerA.stop();
            assertThat(workerA.isRunning()).isFalse();

            // 模拟网络/驱动层已发出的在途续租在 stop() 返回后仍成功提交落库
            renewGate.armed.set(false);
            renewGate.allow.countDown();
            DualReplicaTestHarness.awaitLatch(renewGate.committed, RENEW_WAIT, "在途续租提交落地");

            TaskRow afterInFlightRenew = readTaskIndependent(taskId);
            Instant leaseAfterRenew = afterInFlightRenew.leaseUntil();
            assertThat(afterInFlightRenew.status()).isEqualTo(STATUS_PROCESSING);
            assertThat(afterInFlightRenew.claimToken()).isEqualTo(tokenA);
            assertThat(leaseAfterRenew)
                    .as("在途续租提交后 DB 租约必须明显推进。before=%s after=%s",
                            leaseBeforeRenew, leaseAfterRenew)
                    .isAfter(leaseBeforeRenew.plusMillis(700));

            // 启动副本 B（高频恢复 200ms），验证其在旧租约已过但新租约未到期间绝不提前恢复
            replicaB = startReplica(
                    controlB,
                    new RenewCommitGate(),
                    "--deferx.worker.concurrency=1",
                    "--deferx.worker.scan-interval=150ms",
                    "--deferx.worker.recovery-interval=200ms",
                    "--deferx.worker.shutdown-timeout=5s",
                    "--deferx.execution.lease-duration=3s",
                    "--deferx.execution.renew-interval=1s",
                    "--deferx.execution.max-duration=30s",
                    "--deferx.retry.initial-backoff=800ms",
                    "--deferx.retry.max-backoff=8s"
            );

            // 等待 DB 时间跨过旧租约（且仍在续租后的新租约之前），确认任务尚未被 B 恢复
            boolean observedPastOldLease = false;
            long midDeadline = System.nanoTime() + Duration.ofSeconds(8).toNanos();
            while (System.nanoTime() < midDeadline) {
                Instant dbNow = readDbNowIndependent();
                if (!dbNow.isBefore(leaseBeforeRenew.plusMillis(200))
                        && dbNow.isBefore(leaseAfterRenew.minusMillis(200))) {
                    TaskRow midRow = readTaskIndependent(taskId);
                    assertThat(midRow.status())
                            .as("旧租约已过但新租约未到期时，B 不得提前恢复。dbNow=%s old=%s new=%s",
                                    dbNow, leaseBeforeRenew, leaseAfterRenew)
                            .isEqualTo(STATUS_PROCESSING);
                    assertThat(midRow.claimToken()).isEqualTo(tokenA);
                    assertThat(midRow.attempts()).isEqualTo(1);
                    observedPastOldLease = true;
                    break;
                }
                if (!dbNow.isBefore(leaseAfterRenew.minusMillis(200))) {
                    break;
                }
                tick(POLL_TICK);
            }
            assertThat(observedPastOldLease)
                    .as("应观测到旧租约已过期但新租约仍有效期间任务保持 PROCESSING 的反证窗口")
                    .isTrue();

            // 仅当 DB 时间真正跨过新租约 leaseAfterRenew 后，B 才完成恢复退避并重新领取至 SUCCESS
            RecoveredPending recovered = awaitRecoveredPending(taskId, tokenA, RECOVERY_WAIT);
            assertThat(recovered.observedAt())
                    .as("B 恢复时间必须不早于在途续租提交后的最终租约")
                    .isAfterOrEqualTo(leaseAfterRenew);
            assertThat(recovered.row().executeAt())
                    .as("恢复退避基准必须是最终租约加首轮退避")
                    .isAfterOrEqualTo(leaseAfterRenew.plus(INITIAL_BACKOFF));

            TaskRow finishedByB = awaitTaskSuccess(taskId, FINISH_WAIT);
            assertThat(finishedByB.attempts()).isEqualTo(2);
            assertThat(finishedByB.finishedAt()).isNotNull();
            assertThat(readOrderClosedCount(orderId)).isEqualTo(1);
            System.out.println("[" + label() + " 在途续租最终租约] oldLease=" + leaseBeforeRenew
                    + " newLease=" + leaseAfterRenew + " recovered=" + recovered.row());
        } finally {
            renewGate.armed.set(false);
            renewGate.allow.countDown();
            controlA.allowReturn.countDown();
            controlB.allowReturn.countDown();
            if (replicaB != null) {
                replicaB.close();
            }
            if (replicaA != null) {
                replicaA.close();
            }
        }
    }

    private void insertOrders(long... orderIds) throws SQLException {
        try (Connection conn = openIndependentConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            for (long orderId : orderIds) {
                ps.setLong(1, orderId);
                ps.executeUpdate();
            }
        }
    }

    private int readOrderClosedCount(long orderId) throws SQLException {
        try (Connection conn = openIndependentConnection();
             PreparedStatement ps = conn.prepareStatement(
                     "SELECT closed FROM demo_orders WHERE order_id = ?")) {
            ps.setLong(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                return rs.getInt(1);
            }
        }
    }

    private UUID schedulePastTask(DeferXScheduler scheduler, long orderId) {
        ScheduleResult created = scheduler.schedule(
                new OrderTimeoutEvent(orderId), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(created).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) created).taskId();
    }

    private TaskRow readTaskIndependent(UUID taskId) throws SQLException {
        try (Connection conn = openIndependentConnection()) {
            return readTask(conn, taskId);
        }
    }

    private Instant readDbNowIndependent() throws SQLException {
        try (Connection conn = openIndependentConnection()) {
            return readDbNow(conn);
        }
    }

    private TaskRow awaitLeaseAdvanced(UUID taskId, Instant baselineLease, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            last = readTaskIndependent(taskId);
            if (last.leaseUntil() != null && last.leaseUntil().isAfter(baselineLease)) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待关停窗口内续租推进 lease_until 超时 baseline=" + baselineLease + " last=" + last);
    }

    private RecoveredPending awaitRecoveredPending(UUID taskId, UUID originalToken, Duration timeout)
            throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        Instant lastNow = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
                lastNow = readDbNow(observer);
                if (last.status() == STATUS_PENDING
                        && last.attempts() == 1
                        && last.claimToken() == null) {
                    return new RecoveredPending(last, lastNow);
                }
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待过期恢复回 PENDING 超时（" + timeout
                + "） originalToken=" + originalToken + " last=" + last + " dbNow=" + lastNow);
    }

    private TaskRow awaitTaskSuccess(UUID taskId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            last = readTaskIndependent(taskId);
            if (last.status() == STATUS_SUCCESS) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待任务落终态 SUCCESS 超时（" + timeout + "） last=" + last);
    }

    private static void awaitWorkerStopped(DeferXWorker worker, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (worker.isRunning() && System.nanoTime() < deadline) {
            tick(POLL_TICK);
        }
        assertThat(worker.isRunning())
                .as("关停闸门应迅速关闭")
                .isFalse();
    }

    private static void tick(Duration wait) {
        CountDownLatch latch = new CountDownLatch(1);
        try {
            latch.await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    private ConfigurableApplicationContext startReplica(
            ListenerControl control,
            RenewCommitGate renewGate,
            String... extraArgs) {
        String[] args = new String[extraArgs.length + 2];
        args[0] = "--deferx.redis.enabled=false";
        args[1] = "--deferx.cleanup.enabled=false";
        System.arraycopy(extraArgs, 0, args, 2, extraArgs.length);
        synchronized (BOOTSTRAP_LOCK) {
            activeBootstrap = new ReplicaBootstrap(newReplicaDataSource(), control, renewGate);
            try {
                SpringApplication app = new SpringApplication(ReplicaApp.class);
                app.setWebApplicationType(WebApplicationType.NONE);
                return app.run(args);
            } finally {
                activeBootstrap = null;
            }
        }
    }

    protected record TaskRow(
            short status,
            int attempts,
            UUID claimToken,
            Instant executeAt,
            Instant claimedAt,
            Instant leaseUntil,
            Instant executionDeadline,
            Instant finishedAt) {
    }

    private record RecoveredPending(TaskRow row, Instant observedAt) {
    }

    private record ReplicaBootstrap(DataSource dataSource, ListenerControl control, RenewCommitGate renewGate) {
    }

    static final class ListenerControl {
        final boolean blockUntilAllowed;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch allowReturn = new CountDownLatch(1);
        final CountDownLatch exited = new CountDownLatch(1);
        final AtomicInteger entries = new AtomicInteger();

        ListenerControl(boolean blockUntilAllowed) {
            this.blockUntilAllowed = blockUntilAllowed;
        }
    }

    static final class RenewCommitGate {
        final AtomicBoolean armed = new AtomicBoolean();
        final CountDownLatch ready = new CountDownLatch(1);
        final CountDownLatch allow = new CountDownLatch(1);
        final CountDownLatch committed = new CountDownLatch(1);
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    public static class OrderCloseService {
        private final JdbcTemplate jdbcTemplate;
        private final ListenerControl control;

        public OrderCloseService(DataSource dataSource, ListenerControl control) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
            this.control = control;
        }

        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            control.entries.incrementAndGet();
            control.entered.countDown();
            try {
                if (control.blockUntilAllowed) {
                    DualReplicaTestHarness.awaitLatch(control.allowReturn, Duration.ofSeconds(30), "放行在途监听退出");
                }
                jdbcTemplate.update(
                        "UPDATE demo_orders SET closed = 1 WHERE order_id = ? AND closed = 0",
                        event.orderId());
            } finally {
                control.exited.countDown();
            }
        }
    }

    /**
     * 可选拦截 {@code deferx-worker-renew-*} 续租提交的事务管理器，用于稳定复现在途续租跨过 stop() 超时边沿提交。
     */
    static final class RenewGatedTransactionManager extends DataSourceTransactionManager {
        private final RenewCommitGate gate;

        RenewGatedTransactionManager(DataSource dataSource, RenewCommitGate gate) {
            super(dataSource);
            this.gate = gate;
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
            boolean intercepted = Thread.currentThread().getName().startsWith("deferx-worker-renew-")
                    && gate.armed.compareAndSet(true, false);
            if (!intercepted) {
                super.doCommit(status);
                return;
            }
            gate.ready.countDown();
            // 模拟网络/驱动层已发出的在途提交：即使 stop() 触发 shutdownNow() 中断线程，仍等待测试放行并完成真实提交
            boolean interrupted = false;
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (true) {
                long remainNanos = deadline - System.nanoTime();
                if (remainNanos <= 0L) {
                    throw new AssertionError("等待放行在途续租提交超时");
                }
                try {
                    if (gate.allow.await(remainNanos, TimeUnit.NANOSECONDS)) {
                        break;
                    }
                } catch (InterruptedException ex) {
                    interrupted = true;
                }
            }
            // 提交瞬间短暂清除中断标记避免 JDBC 驱动提前报错，提交后立即恢复中断状态
            boolean priorInterrupt = Thread.interrupted() || interrupted;
            try {
                super.doCommit(status);
                gate.committed.countDown();
            } finally {
                if (priorInterrupt) {
                    Thread.currentThread().interrupt();
                }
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
    static class ReplicaApp {
        private final ReplicaBootstrap bootstrap = activeBootstrap;

        @Bean
        DataSource dataSource() {
            return bootstrap.dataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new RenewGatedTransactionManager(ds, bootstrap.renewGate());
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds, bootstrap.control());
        }
    }
}
