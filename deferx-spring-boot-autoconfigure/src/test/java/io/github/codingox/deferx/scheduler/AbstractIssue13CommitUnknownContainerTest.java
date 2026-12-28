package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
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
 * 工单 #13 切片 2（AC 1 + AC 2）双库抽象容器测试：
 * 覆盖 Claim / Renew / Writeback 三个接缝的「已提交丢确认」与「未提交断连接」共 6 条分支，
 * 验证真实 DB 状态、按实际租约恢复、有界同轮回写重试且绝不重跑监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue13CommitUnknownContainerTest {

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final short STATUS_FAILED = 4;
    protected static final long ORDER_ID = 13201L;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(40);

    private HikariDataSource workerPool;
    private CommitFaultDataSource faultDataSource;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private RecordingObserver observerEvents;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract Instant readDbNow(Connection observer) throws SQLException;

    protected abstract TaskRow readTaskRow(Connection observer, UUID taskId) throws SQLException;

    protected abstract String dbLabel();

    @BeforeEach
    void resetState() throws SQLException {
        ListenerState.reset();
        observerEvents = new RecordingObserver();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
            stmt.execute("TRUNCATE TABLE demo_orders");
        }
    }

    @AfterEach
    void stopContext() {
        ListenerState.allowReturn.countDown();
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
     * 分支 1a：Claim COMMIT_UNKNOWN（实际已提交）→ DB 保持 PROCESSING/attempts=1、当轮监听 0 次、
     * 不回退 PENDING；等实际租约到期后经恢复、退避、新领（attempts=2、新 token）执行成功。
     */
    @Test
    void shouldRecoverAfterClaimCommitUnknownWhenActuallyCommitted() throws SQLException {
        startWorkerApp(
                Duration.ofMillis(1800),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofMillis(150),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.CLAIM, FaultMode.COMMITTED_ACK_LOST);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 CLAIM 已提交丢确认注入");
        DbCallEvent claimUnknown = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待 CLAIM COMMIT_UNKNOWN 诊断事件");
        assertThat(claimUnknown.writeStarted()).isTrue();
        UUID firstToken = claimUnknown.claimToken();
        assertThat(firstToken).isNotNull();

        TaskRow afterFault = readRow(taskId);
        assertThat(afterFault.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterFault.attempts()).isEqualTo(1);
        assertThat(afterFault.claimToken()).isEqualTo(firstToken);
        assertThat(afterFault.leaseUntil()).isNotNull();
        assertThat(ListenerState.entries.get()).as("Claim 提交未知不得进入当轮监听").isZero();

        // 租约到期前保持 PROCESSING，不得立即回退 PENDING
        tick(Duration.ofMillis(400));
        TaskRow beforeExpiry = readRow(taskId);
        assertThat(beforeExpiry.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(beforeExpiry.attempts()).isEqualTo(1);
        assertThat(ListenerState.entries.get()).isZero();

        // 等实际租约到期 → 恢复 → 退避 → 新领(attempts=2) → 执行成功
        DbCallEvent recoverEvent = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RECOVER
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待租约到期后 RECOVER 提交");
        assertThat(recoverEvent.dbNowAfterLock())
                .as("恢复必须发生在 DB 实际租约到期之后")
                .isAfterOrEqualTo(afterFault.leaseUntil());

        DbCallEvent secondClaim = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待恢复退避后第二次 CLAIM 提交");
        assertThat(secondClaim.claimToken()).isNotEqualTo(firstToken);

        TaskRow finalRow = awaitTaskStatus(taskId, STATUS_SUCCESS, EVENT_WAIT);
        assertThat(finalRow.attempts()).isEqualTo(2);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(ListenerState.entries.get()).isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN ClaimCommitted] db=" + dbLabel()
                + " firstToken=" + firstToken
                + " secondToken=" + secondClaim.claimToken()
                + " firstLeaseUntil=" + afterFault.leaseUntil()
                + " recoverDbNow=" + recoverEvent.dbNowAfterLock()
                + " finalAttempts=" + finalRow.attempts()
                + " listenerEntries=" + ListenerState.entries.get());
    }

    /**
     * 分支 1b：Claim COMMIT_UNKNOWN（实际未提交）→ DB 保持 PENDING/attempts=0、当轮监听 0 次、
     * 不立即重投，后续正常扫描领取成功（attempts=1）。
     */
    @Test
    void shouldRescanAfterClaimCommitUnknownWhenActuallyUncommitted() throws SQLException {
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(400),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.CLAIM, FaultMode.UNCOMMITTED_DROPPED);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 CLAIM 未提交断连接注入");
        DbCallEvent claimUnknown = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待 CLAIM COMMIT_UNKNOWN 诊断事件");
        assertThat(claimUnknown.writeStarted()).isTrue();

        TaskRow afterFault = readRow(taskId);
        assertThat(afterFault.status()).isEqualTo(STATUS_PENDING);
        assertThat(afterFault.attempts()).isZero();
        assertThat(afterFault.claimToken()).isNull();
        assertThat(ListenerState.entries.get()).as("Claim 提交未知不得进入当轮监听").isZero();

        // 故障后立即观察一小段（< scanInterval 400ms），确认未立即热重投
        tick(Duration.ofMillis(180));
        int claimCountSoon = observerEvents.count(
                e -> e.operation() == DbOperation.CLAIM && taskId.equals(e.taskId()));
        assertThat(claimCountSoon).as("Claim 未提交后不得在 scanInterval 内立即重投").isEqualTo(1);

        TaskRow finalRow = awaitTaskStatus(taskId, STATUS_SUCCESS, EVENT_WAIT);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(ListenerState.entries.get()).isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN ClaimUncommitted] db=" + dbLabel()
                + " afterFaultStatus=" + afterFault.status()
                + " afterFaultAttempts=" + afterFault.attempts()
                + " claimCountSoon=" + claimCountSoon
                + " finalAttempts=" + finalRow.attempts()
                + " listenerEntries=" + ListenerState.entries.get());
    }

    /**
     * 分支 2a：Renew COMMIT_UNKNOWN（实际已提交）→ 不判失败、不立即重投，
     * 以 DB 延长后的 {@code lease_until} 为准，不得在原租约到期时提前恢复。
     */
    @Test
    void shouldHonorExtendedDbLeaseOnRenewCommitUnknownWhenActuallyCommitted() throws SQLException {
        ListenerState.blockInside = true;
        // t=0 claim: initialLeaseUntil=2500ms, deadline=3800ms
        // t=1100 renew#1 commits: extendedLeaseUntil=3600ms (+1100ms), throws COMMIT_UNKNOWN
        // t=2200 renew#2 (若执行): 上限被 deadline=3800ms 封住
        startWorkerApp(
                Duration.ofMillis(2500),
                Duration.ofMillis(1100),
                Duration.ofMillis(3800),
                Duration.ofMillis(100),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.RENEW, FaultMode.COMMITTED_ACK_LOST);

        UUID taskId = schedulePastDueOrder();

        DbCallEvent claimCommitted = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 CLAIM 提交");
        TaskRow afterClaim = readRow(taskId);
        Instant initialLeaseUntil = afterClaim.leaseUntil();
        UUID initialToken = afterClaim.claimToken();
        assertThat(initialLeaseUntil).isNotNull();

        DualReplicaTestHarness.awaitLatch(ListenerState.entered, EVENT_WAIT, "等待进入监听并阻塞");
        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 RENEW 已提交丢确认注入");

        DbCallEvent renewUnknown = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RENEW
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待 RENEW COMMIT_UNKNOWN 诊断事件");
        assertThat(renewUnknown.writeStarted()).isTrue();

        TaskRow afterRenewFault = readRow(taskId);
        assertThat(afterRenewFault.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterRenewFault.attempts()).isEqualTo(1);
        assertThat(afterRenewFault.claimToken()).isEqualTo(initialToken);
        assertThat(afterRenewFault.leaseUntil())
                .as("已提交丢确认分支中 DB 实际租约必须已延长")
                .isAfter(initialLeaseUntil);

        // 等待 DB 时间越过原 initialLeaseUntil，确认延长租约期间绝未被提前恢复
        Instant dbNowPastInitial = awaitDbNowAtOrAfter(initialLeaseUntil.plusMillis(150), EVENT_WAIT);
        TaskRow duringExtendedLease = readRow(taskId);
        assertThat(dbNowPastInitial)
                .as("断言窗口需落在原租约已过期但新租约仍有效期间")
                .isBefore(duringExtendedLease.leaseUntil());
        assertThat(duringExtendedLease.status())
                .as("Renew 实际已提交时不得按原租约提前恢复")
                .isEqualTo(STATUS_PROCESSING);
        assertThat(duringExtendedLease.claimToken()).isEqualTo(initialToken);
        assertThat(observerEvents.count(
                e -> e.operation() == DbOperation.RECOVER
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED))
                .isZero();

        // 等待新租约实际过期后才发生恢复
        DbCallEvent recoverEvent = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RECOVER
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待延长后租约实际过期并恢复");
        assertThat(recoverEvent.dbNowAfterLock())
                .as("恢复必须发生在延长后的 DB 租约到期之后")
                .isAfterOrEqualTo(afterRenewFault.leaseUntil());

        ListenerState.allowReturn.countDown();
        System.out.println("[Issue13-Slice2 GREEN RenewCommitted] db=" + dbLabel()
                + " claimToken=" + claimCommitted.claimToken()
                + " initialLeaseUntil=" + initialLeaseUntil
                + " extendedLeaseUntil=" + afterRenewFault.leaseUntil()
                + " checkedAtDbNow=" + dbNowPastInitial
                + " recoverDbNow=" + recoverEvent.dbNowAfterLock());
    }

    /**
     * 分支 2b：Renew COMMIT_UNKNOWN（实际未提交）→ 不判失败、不立即重投，
     * 以原 DB {@code lease_until} 为准，不到期不恢复（不以客户端报错时间恢复）。
     */
    @Test
    void shouldHonorOriginalDbLeaseOnRenewCommitUnknownWhenActuallyUncommitted() throws SQLException {
        ListenerState.blockInside = true;
        // t=0 claim: initialLeaseUntil=2000ms
        // t=1200 renew#1 rollback + COMMIT_UNKNOWN; renew#2 在 t≈2400 (>2000ms) 之前不会触发
        startWorkerApp(
                Duration.ofMillis(2000),
                Duration.ofMillis(1200),
                Duration.ofSeconds(30),
                Duration.ofMillis(100),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.RENEW, FaultMode.UNCOMMITTED_DROPPED);

        UUID taskId = schedulePastDueOrder();

        observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.CLAIM
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待 CLAIM 提交");
        TaskRow afterClaim = readRow(taskId);
        Instant initialLeaseUntil = afterClaim.leaseUntil();
        UUID initialToken = afterClaim.claimToken();

        DualReplicaTestHarness.awaitLatch(ListenerState.entered, EVENT_WAIT, "等待进入监听并阻塞");
        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 RENEW 未提交断连接注入");

        DbCallEvent renewUnknown = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RENEW
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待 RENEW COMMIT_UNKNOWN 诊断事件");
        assertThat(renewUnknown.writeStarted()).isTrue();
        Instant dbNowAtFault;
        TaskRow afterRenewFault;
        try (Connection observer = openIndependentConnection()) {
            dbNowAtFault = readDbNow(observer);
            afterRenewFault = readTaskRow(observer, taskId);
        }
        assertThat(afterRenewFault.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(afterRenewFault.attempts()).isEqualTo(1);
        assertThat(afterRenewFault.claimToken()).isEqualTo(initialToken);
        assertThat(afterRenewFault.leaseUntil())
                .as("未提交断连接分支中 DB 实际租约必须维持原值")
                .isEqualTo(initialLeaseUntil);
        assertThat(dbNowAtFault)
                .as("客户端报错时原租约必须仍有效，才能验证不以客户端报错时间提前恢复")
                .isBefore(initialLeaseUntil);

        // 客户端报错后等待 250ms（覆盖多次 100ms 恢复扫描），若仍未到期必须保持 PROCESSING
        tick(Duration.ofMillis(250));
        try (Connection observer = openIndependentConnection()) {
            Instant dbNowAfterTick = readDbNow(observer);
            TaskRow rowAfterTick = readTaskRow(observer, taskId);
            if (dbNowAfterTick.isBefore(initialLeaseUntil)) {
                assertThat(rowAfterTick.status())
                        .as("原 DB 租约未到期时不得因客户端报错提前恢复")
                        .isEqualTo(STATUS_PROCESSING);
                assertThat(rowAfterTick.claimToken()).isEqualTo(initialToken);
            }
        }

        // 等到原 DB lease_until 到期才恢复
        DbCallEvent recoverEvent = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.RECOVER
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT,
                "等待原 DB 租约到期并恢复");
        assertThat(recoverEvent.dbNowAfterLock())
                .as("恢复裁决时间必须 >= 原 DB 租约到期时间")
                .isAfterOrEqualTo(initialLeaseUntil);

        ListenerState.allowReturn.countDown();
        System.out.println("[Issue13-Slice2 GREEN RenewUncommitted] db=" + dbLabel()
                + " dbNowAtFault=" + dbNowAtFault
                + " originalLeaseUntil=" + initialLeaseUntil
                + " recoverDbNow=" + recoverEvent.dbNowAfterLock()
                + " gapAfterFaultMs=" + Duration.between(dbNowAtFault, recoverEvent.dbNowAfterLock()).toMillis());
    }

    /**
     * 分支 3a：Writeback COMPLETE_SUCCESS COMMIT_UNKNOWN（实际已提交）→
     * 同轮有界重试命中 EXPLICIT_REFUSAL 立即停止，DB 保持 SUCCESS，监听调用次数 = 1。
     */
    @Test
    void shouldStopAfterExplicitRefusalOnCommittedWritebackSuccessWithoutRerunningListener() throws SQLException {
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_SUCCESS, FaultMode.COMMITTED_ACK_LOST);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_SUCCESS 已提交丢确认注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_SUCCESS COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryRefusal = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                Duration.ofSeconds(4),
                "等待同轮回写重试命中 EXPLICIT_REFUSAL");
        assertThat(retryRefusal.claimToken()).isEqualTo(claimToken);

        // 等待超过第二次重试退避（300ms），确认遇 EXPLICIT_REFUSAL 立即停止不再发第 3 次
        tick(Duration.ofMillis(500));
        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_SUCCESS);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackCommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " finalStatus=" + finalRow.status());
    }

    /**
     * 分支 3b（RED 基准用例）：Writeback COMPLETE_SUCCESS COMMIT_UNKNOWN（实际未提交）→
     * 在有界回写预算内以同一 claimToken 重试并最终写回 SUCCESS，监听调用次数 = 1。
     */
    @Test
    void shouldRetryUncommittedWritebackSuccessWithSameTokenWithoutRerunningListener() throws SQLException {
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_SUCCESS, FaultMode.UNCOMMITTED_DROPPED);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_SUCCESS 未提交断连接注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_SUCCESS COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryCommitted = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                Duration.ofSeconds(3),
                "等待同轮有界回写重试以同一 claimToken 提交 SUCCESS");
        assertThat(retryCommitted.claimToken()).isEqualTo(claimToken);

        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_SUCCESS && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_SUCCESS);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackUncommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " finalStatus=" + finalRow.status());
    }

    /**
     * 分支 4a：Writeback COMPLETE_RETRY_PENDING COMMIT_UNKNOWN（实际已提交）→
     * 同轮有界重试命中 EXPLICIT_REFUSAL 立即停止，DB 保持 PENDING/attempts=1 与脱敏 last_error，监听调用次数 = 1。
     */
    @Test
    void shouldStopAfterExplicitRefusalOnCommittedWritebackRetryPendingWithoutRerunningListener() throws SQLException {
        ListenerState.failureToThrow = new RuntimeException("transient-secret-123");
        // initialBackoff=3s 确保回写 PENDING 后不会在回写重试观察窗内被立即再次领取
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofSeconds(3));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_RETRY_PENDING, FaultMode.COMMITTED_ACK_LOST);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_RETRY_PENDING 已提交丢确认注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_RETRY_PENDING COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryRefusal = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                Duration.ofSeconds(4),
                "等待同轮回写重试命中 EXPLICIT_REFUSAL");
        assertThat(retryRefusal.claimToken()).isEqualTo(claimToken);

        // 等待超过第二次重试退避（300ms），确认遇 EXPLICIT_REFUSAL 立即停止不再发第 3 次
        tick(Duration.ofMillis(500));
        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_PENDING);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNull();
        assertThat(finalRow.lastError()).isEqualTo("LISTENER:RuntimeException");
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackRetryPendingCommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " lastError=" + finalRow.lastError());
    }

    /**
     * 分支 4b：Writeback COMPLETE_RETRY_PENDING COMMIT_UNKNOWN（实际未提交）→
     * 在有界回写预算内以同一 claimToken 重试并最终写回 PENDING，监听调用次数 = 1。
     */
    @Test
    void shouldRetryUncommittedWritebackRetryPendingWithSameTokenWithoutRerunningListener() throws SQLException {
        ListenerState.failureToThrow = new RuntimeException("transient-uncommitted-456");
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofSeconds(3));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_RETRY_PENDING, FaultMode.UNCOMMITTED_DROPPED);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_RETRY_PENDING 未提交断连接注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_RETRY_PENDING COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryCommitted = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                Duration.ofSeconds(3),
                "等待同轮有界回写重试以同一 claimToken 提交 PENDING");
        assertThat(retryCommitted.claimToken()).isEqualTo(claimToken);

        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_RETRY_PENDING && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_PENDING);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNull();
        assertThat(finalRow.lastError()).isEqualTo("LISTENER:RuntimeException");
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackRetryPendingUncommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " lastError=" + finalRow.lastError());
    }

    /**
     * 分支 5a：Writeback COMPLETE_TERMINAL_FAILED COMMIT_UNKNOWN（实际已提交）→
     * 同轮有界重试命中 EXPLICIT_REFUSAL 立即停止，DB 保持 FAILED/finished_at 与脱敏 last_error，监听调用次数 = 1。
     */
    @Test
    void shouldStopAfterExplicitRefusalOnCommittedWritebackTerminalFailedWithoutRerunningListener() throws SQLException {
        ListenerState.failureToThrow = new NonRetryableDeferXException("fatal-secret-789");
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_TERMINAL_FAILED, FaultMode.COMMITTED_ACK_LOST);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_TERMINAL_FAILED 已提交丢确认注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_TERMINAL_FAILED COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryRefusal = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                Duration.ofSeconds(4),
                "等待同轮回写重试命中 EXPLICIT_REFUSAL");
        assertThat(retryRefusal.claimToken()).isEqualTo(claimToken);

        tick(Duration.ofMillis(500));
        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_FAILED);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(finalRow.lastError()).isEqualTo("LISTENER:NonRetryableDeferXException");
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackTerminalFailedCommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " lastError=" + finalRow.lastError());
    }

    /**
     * 分支 5b：Writeback COMPLETE_TERMINAL_FAILED COMMIT_UNKNOWN（实际未提交）→
     * 在有界回写预算内以同一 claimToken 重试并最终写回 FAILED，监听调用次数 = 1。
     */
    @Test
    void shouldRetryUncommittedWritebackTerminalFailedWithSameTokenWithoutRerunningListener() throws SQLException {
        ListenerState.failureToThrow = new NonRetryableDeferXException("fatal-uncommitted-999");
        startWorkerApp(
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(30),
                Duration.ofSeconds(60),
                Duration.ofMillis(200),
                Duration.ofMillis(300));
        insertOrderRow();
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_TERMINAL_FAILED, FaultMode.UNCOMMITTED_DROPPED);

        UUID taskId = schedulePastDueOrder();

        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 COMPLETE_TERMINAL_FAILED 未提交断连接注入");
        DbCallEvent firstAttempt = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT,
                "等待首次 COMPLETE_TERMINAL_FAILED COMMIT_UNKNOWN");
        assertThat(firstAttempt.writeStarted()).isTrue();
        UUID claimToken = firstAttempt.claimToken();

        DbCallEvent retryCommitted = observerEvents.awaitEvent(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED
                        && taskId.equals(e.taskId())
                        && e.outcome() == DbOutcomeKind.COMMITTED,
                Duration.ofSeconds(3),
                "等待同轮有界回写重试以同一 claimToken 提交 FAILED");
        assertThat(retryCommitted.claimToken()).isEqualTo(claimToken);

        List<DbCallEvent> writebacks = observerEvents.list(
                e -> e.operation() == DbOperation.COMPLETE_TERMINAL_FAILED && taskId.equals(e.taskId()));
        assertThat(writebacks).hasSize(2);
        assertThat(writebacks.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(writebacks.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);

        TaskRow finalRow = readRow(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_FAILED);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isNull();
        assertThat(finalRow.finishedAt()).isNotNull();
        assertThat(finalRow.lastError()).isEqualTo("LISTENER:NonRetryableDeferXException");
        assertThat(ListenerState.entries.get()).as("同轮回写重试绝不得重跑监听").isEqualTo(1);

        System.out.println("[Issue13-Slice2 GREEN WritebackTerminalFailedUncommitted] db=" + dbLabel()
                + " claimToken=" + claimToken
                + " writebacks=" + writebacks.stream().map(DbCallEvent::outcome).toList()
                + " listenerEntries=" + ListenerState.entries.get()
                + " lastError=" + finalRow.lastError());
    }

    private void startWorkerApp(
            Duration leaseDuration,
            Duration renewInterval,
            Duration maxDuration,
            Duration recoveryInterval,
            Duration scanInterval,
            Duration initialBackoff) {
        HikariConfig config = new HikariConfig();
        config.setPoolName("issue13-slice2-pool");
        config.setJdbcUrl(jdbcUrl());
        config.setUsername(username());
        config.setPassword(password());
        config.setDriverClassName(driverClassName());
        config.setMaximumPoolSize(4);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(2000L);
        workerPool = new HikariDataSource(config);
        faultDataSource = new CommitFaultDataSource(workerPool);

        DbHolder.dataSource = faultDataSource;
        SpringApplication app = new SpringApplication(Issue13Slice2DemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms",
                "--deferx.worker.recovery-interval=" + recoveryInterval.toMillis() + "ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=" + leaseDuration.toMillis() + "ms",
                "--deferx.execution.renew-interval=" + renewInterval.toMillis() + "ms",
                "--deferx.execution.max-duration=" + maxDuration.toMillis() + "ms",
                "--deferx.retry.initial-backoff=" + initialBackoff.toMillis() + "ms",
                "--deferx.retry.max-backoff=5s"
        );
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(observerEvents);
    }

    private UUID schedulePastDueOrder() {
        ScheduleResult result = deferX.schedule(
                new OrderTimeoutEvent(ORDER_ID), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) result).taskId();
    }

    private void insertOrderRow() throws SQLException {
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insert = arrange.prepareStatement(
                     "INSERT INTO demo_orders (order_id, closed) VALUES (?, 0)")) {
            insert.setLong(1, ORDER_ID);
            insert.executeUpdate();
        }
    }

    private TaskRow readRow(UUID taskId) throws SQLException {
        try (Connection observer = openIndependentConnection()) {
            return readTaskRow(observer, taskId);
        }
    }

    private TaskRow awaitTaskStatus(UUID taskId, short expectedStatus, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            last = readRow(taskId);
            if (last.status() == expectedStatus) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待任务状态变为 " + expectedStatus + " 超时（" + timeout + "），last=" + last);
    }

    private Instant awaitDbNowAtOrAfter(Instant target, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        Instant last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readDbNow(observer);
            }
            if (!last.isBefore(target)) {
                return last;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待 DB 时间达到 " + target + " 超时，last=" + last);
    }

    protected static void tick(Duration wait) {
        CountDownLatch tick = new CountDownLatch(1);
        try {
            tick.await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("轮询等待被中断", ex);
        }
    }

    protected record TaskRow(
            short status,
            int attempts,
            UUID claimToken,
            Instant leaseUntil,
            Instant finishedAt,
            String lastError) {
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        private final List<DbCallEvent> events = new CopyOnWriteArrayList<>();

        @Override
        public void onDbCall(DbCallEvent event) {
            events.add(event);
        }

        int count(Predicate<DbCallEvent> predicate) {
            int n = 0;
            for (DbCallEvent e : events) {
                if (predicate.test(e)) {
                    n++;
                }
            }
            return n;
        }

        List<DbCallEvent> list(Predicate<DbCallEvent> predicate) {
            return events.stream().filter(predicate).toList();
        }

        DbCallEvent awaitEvent(Predicate<DbCallEvent> predicate, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (DbCallEvent e : events) {
                    if (predicate.test(e)) {
                        return e;
                    }
                }
                tick(Duration.ofMillis(25));
            }
            throw new AssertionError(desc + " 超时（" + timeout + "），已观察事件=" + events);
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerState {
        static final AtomicInteger entries = new AtomicInteger();
        static volatile boolean blockInside;
        static volatile RuntimeException failureToThrow;
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch allowReturn = new CountDownLatch(1);

        static void reset() {
            entries.set(0);
            blockInside = false;
            failureToThrow = null;
            entered = new CountDownLatch(1);
            allowReturn = new CountDownLatch(1);
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {
    }

    public static class OrderCloseService {
        private final JdbcTemplate jdbcTemplate;

        public OrderCloseService(DataSource dataSource) {
            this.jdbcTemplate = new JdbcTemplate(dataSource);
        }

        @DeferXListener
        @Transactional
        public void onTimeout(OrderTimeoutEvent event) {
            ListenerState.entries.incrementAndGet();
            RuntimeException failure = ListenerState.failureToThrow;
            if (failure != null) {
                ListenerState.entered.countDown();
                throw failure;
            }
            jdbcTemplate.update("UPDATE demo_orders SET closed = 1 WHERE order_id = ?", event.orderId());
            ListenerState.entered.countDown();
            if (ListenerState.blockInside) {
                DualReplicaTestHarness.awaitLatch(ListenerState.allowReturn, EVENT_WAIT, "放行监听返回");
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
    static class Issue13Slice2DemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        OrderCloseService orderCloseService(DataSource ds) {
            return new OrderCloseService(ds);
        }
    }
}
