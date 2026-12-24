package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ClaimStageEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.WritebackEvent;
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
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 1（AC 1）双库抽象容器测试：
 * 验证 C3 五阶段（发现、领取、交接、监听、回写）精准归因、Redis 漏索引兜底与来源区分、
 * 竞争与提交未知分类、交接跳过零值禁止、监听未退出无样本以及回写重试不重复计入监听。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
abstract class AbstractIssue14C3StagesContainerTest {

    protected static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";
    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration POLL_TICK = Duration.ofMillis(25);

    private HikariDataSource workerPool;
    private CommitFaultDataSource faultDataSource;
    private DelayingDataSource delayingDataSource;
    private ConfigurableApplicationContext context;
    private DeferXScheduler deferX;
    private DeferXWorker worker;
    private StageObserver observer;
    private LettuceConnectionFactory redisObserverFactory;
    private StringRedisTemplate redisObserver;

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract String redisHost();

    protected abstract int redisPort();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract Instant readDbNow(Connection conn) throws SQLException;

    protected abstract void insertRawTask(
            Connection conn, UUID taskId, String eventType, String payload, Instant executeAt, int maxAttempts)
            throws SQLException;

    protected abstract void forceMarkProcessing(Connection conn, UUID taskId, UUID otherToken) throws SQLException;

    protected abstract short readTaskStatus(Connection conn, UUID taskId) throws SQLException;

    protected abstract int readTaskAttempts(Connection conn, UUID taskId) throws SQLException;

    protected abstract String dbLabel();

    protected static GenericContainer<?> newRedisContainer() {
        return new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE)).withExposedPorts(6379);
    }

    @BeforeEach
    void resetState() throws SQLException {
        ListenerControl.reset();
        observer = new StageObserver();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
        RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(redisHost(), redisPort());
        redisObserverFactory = new LettuceConnectionFactory(cfg);
        redisObserverFactory.afterPropertiesSet();
        redisObserver = new StringRedisTemplate(redisObserverFactory);
        var conn = redisObserverFactory.getConnection();
        try {
            conn.serverCommands().flushDb();
        } finally {
            conn.close();
        }
    }

    @AfterEach
    void stopApp() {
        ListenerControl.allowExit.countDown();
        if (delayingDataSource != null) {
            delayingDataSource.clear();
        }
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
        if (redisObserverFactory != null) {
            redisObserverFactory.destroy();
            redisObserverFactory = null;
        }
        redisObserver = null;
        delayingDataSource = null;
        faultDataSource = null;
        deferX = null;
        worker = null;
    }

    /**
     * 场景 1：Redis 6.2.24 下验证漏索引由 DB_FALLBACK 拾回，并区分 REDIS_HEAD_DUE 与 REDIS_WAKE_OR_RECHECK。
     */
    @Test
    void shouldDistinguishRedisFallbackHeadDueAndWakeOrRecheckSources() throws SQLException {
        String prefix = "deferx:issue14:" + dbLabel() + ":" + UUID.randomUUID();
        String queueKey = prefix + ":queue";
        startApp(true, prefix, Duration.ofSeconds(10), Duration.ofSeconds(5));

        // 1a. 漏索引任务：走公开 API 创建后删除 Redis ZSET 成员，仅 DB 有行 -> DB_FALLBACK 拾回
        worker.stop();
        Instant past = Instant.parse("2020-01-01T00:00:00Z");
        UUID missingIndexId = scheduleOrder(1401L, past);
        Long removed = redisObserver.opsForZSet().remove(queueKey, missingIndexId.toString());
        assertThat(removed).isEqualTo(1L);
        assertThat(redisObserver.opsForZSet().score(queueKey, missingIndexId.toString())).isNull();
        worker.start();
        ClaimStageEvent fallbackClaim = observer.awaitClaim(
                c -> missingIndexId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待漏索引任务 DB_FALLBACK 领取");
        assertThat(fallbackClaim.discoverySource())
                .as("漏索引任务必须标记为 DB_FALLBACK")
                .isEqualTo(DiscoverySource.DB_FALLBACK);
        assertThat(fallbackClaim.discoveryToClaimWaitNanos()).isGreaterThanOrEqualTo(0L);
        assertThat(fallbackClaim.discoveredAtNanos()).isGreaterThan(0L);
        awaitStatus(missingIndexId, STATUS_SUCCESS);

        // 1b. REDIS_WAKE_OR_RECHECK：重启重置 nextDbFallbackNanos(10s) 并等到空查结束进入等待后再调度，
        // 避免任务恰好落入启动首轮空查后的 db-fallback 窗口被 DB 抢先拾回
        int discoveriesBefore1b = observer.discoveries.size();
        worker.stop();
        worker.start();
        long waitIdleDeadline = System.nanoTime() + EVENT_WAIT.toNanos();
        while (System.nanoTime() < waitIdleDeadline) {
            boolean emptyFallbackDone = observer.discoveries.size() > discoveriesBefore1b
                    && observer.discoveries.subList(discoveriesBefore1b, observer.discoveries.size()).stream()
                    .anyMatch(d -> d.discoverySource() == DiscoverySource.DB_FALLBACK && d.returnedCount() == 0);
            if (emptyFallbackDone) {
                break;
            }
            tick(POLL_TICK);
        }
        tick(Duration.ofMillis(40));
        UUID wakeId = scheduleOrder(1402L, past);
        ClaimStageEvent wakeClaim = observer.awaitClaim(
                c -> wakeId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待 Redis 唤醒任务领取");
        assertThat(wakeClaim.discoverySource())
                .as("通过 Redis 通知/重查拾回的任务必须标记 REDIS_WAKE_OR_RECHECK")
                .isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);
        awaitStatus(wakeId, STATUS_SUCCESS);

        // 1c. REDIS_HEAD_DUE：调度约 600ms 后到期任务，让 Worker 先对非空队头进入等待并自然到点醒来
        worker.stop();
        Instant dbNow;
        try (Connection conn = openIndependentConnection()) {
            dbNow = readDbNow(conn);
        }
        UUID headDueId = scheduleOrder(1403L, dbNow.plusMillis(500));
        assertThat(redisObserver.opsForZSet().score(queueKey, headDueId.toString())).isNotNull();
        worker.start();
        ClaimStageEvent headDueClaim = observer.awaitClaim(
                c -> headDueId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待 Redis 队头到期自然醒来领取");
        assertThat(headDueClaim.discoverySource())
                .as("非空 Redis 队头到期自然醒来的发现必须标记 REDIS_HEAD_DUE")
                .isEqualTo(DiscoverySource.REDIS_HEAD_DUE);
        awaitStatus(headDueId, STATUS_SUCCESS);

        var snap = worker.observabilitySnapshot();
        assertThat(snap.discoveryCounts().getOrDefault(DiscoverySource.DB_FALLBACK, 0L)).isGreaterThanOrEqualTo(1L);
        assertThat(snap.discoveryCounts().getOrDefault(DiscoverySource.REDIS_WAKE_OR_RECHECK, 0L))
                .isGreaterThanOrEqualTo(1L);
        assertThat(snap.discoveryCounts().getOrDefault(DiscoverySource.REDIS_HEAD_DUE, 0L)).isGreaterThanOrEqualTo(1L);

        System.out.println("[Issue14-Slice1 GREEN DiscoverySources] db=" + dbLabel()
                + " fallback=" + fallbackClaim.discoverySource()
                + " wake=" + wakeClaim.discoverySource()
                + " headDue=" + headDueClaim.discoverySource()
                + " counts=" + snap.discoveryCounts());
    }

    /**
     * 负例回归（P1-1）：当 Redis 队头到期时间大于 scanInterval 时，等待被周期兜底截断唤醒，
     * 期间发生的发现不得误标为 {@link DiscoverySource#REDIS_HEAD_DUE}。
     */
    @Test
    void shouldNotLabelTruncatedHeadWaitAsRedisHeadDue() throws SQLException {
        String prefix = "deferx:issue14:trunc:" + dbLabel() + ":" + UUID.randomUUID();
        String queueKey = prefix + ":queue";
        startApp(true, prefix, Duration.ofMillis(300), Duration.ofSeconds(5));
        worker.stop();
        Instant dbNow;
        try (Connection conn = openIndependentConnection()) {
            dbNow = readDbNow(conn);
        }
        UUID farId = scheduleOrder(1419L, dbNow.plusMillis(1400));
        assertThat(redisObserver.opsForZSet().score(queueKey, farId.toString())).isNotNull();
        worker.start();

        // 观察至少 2 轮周期兜底截断（> 650ms，仍早于 1400ms 队头到期）
        tick(Duration.ofMillis(700));
        assertThat(observer.discoveries)
                .as("队头尚未到期且等待被兜底周期截断时，绝不得产生 REDIS_HEAD_DUE")
                .noneMatch(d -> d.discoverySource() == DiscoverySource.REDIS_HEAD_DUE);
        assertThat(worker.observabilitySnapshot().discoveryCounts()
                .getOrDefault(DiscoverySource.REDIS_HEAD_DUE, 0L))
                .isZero();
        awaitStatus(farId, STATUS_SUCCESS);
    }

    /**
     * 场景 2：行锁等待 ~350ms 归 CLAIM，不归 HANDOFF 或 LISTENER。
     */
    @Test
    void shouldAttributeRowLockWaitToClaimOnly() throws SQLException {
        startApp(false, null, Duration.ofMillis(150), Duration.ofSeconds(10));
        worker.stop();
        UUID taskId = scheduleOrder(1404L, Instant.parse("2020-01-01T00:00:00Z"));

        try (Connection locker = openIndependentConnection()) {
            locker.setAutoCommit(false);
            try (PreparedStatement lockPs = locker.prepareStatement(
                    "SELECT id FROM deferx_task WHERE id = ? FOR UPDATE")) {
                bindUuidForLock(lockPs, taskId);
                try (var rs = lockPs.executeQuery()) {
                    assertThat(rs.next()).isTrue();
                }
                // 先持有行锁，再启动 Worker，确保首轮领取真实阻塞在主键行锁上
                worker.start();
                tick(Duration.ofMillis(420));
                locker.commit();
            }
        }

        ClaimStageEvent claim = observer.awaitClaim(
                c -> taskId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待行锁释放后 CLAIM 提交");
        HandoffEvent handoff = observer.awaitHandoff(
                h -> taskId.equals(h.taskId()) && h.outcome() == HandoffOutcome.ENTERED,
                EVENT_WAIT, "等待 HANDOFF ENTERED");
        ListenerEvent listener = observer.awaitListener(
                l -> taskId.equals(l.taskId()),
                EVENT_WAIT, "等待 LISTENER 完成");

        long claimMs = TimeUnit.NANOSECONDS.toMillis(claim.claimDurationNanos());
        long handoffMs = TimeUnit.NANOSECONDS.toMillis(handoff.durationNanos());
        long listenerMs = TimeUnit.NANOSECONDS.toMillis(listener.durationNanos());
        assertThat(claim.discoverySource()).isEqualTo(DiscoverySource.DB);
        assertThat(claimMs).as("行锁等待应计入 CLAIM").isGreaterThanOrEqualTo(220L);
        assertThat(claim.dueToClaimDbDelayMillis()).isNotNull().isPositive();
        assertThat(handoffMs).as("行锁等待不得计入 HANDOFF").isLessThan(200L);
        assertThat(listenerMs).as("行锁等待不得计入 LISTENER").isLessThan(200L);

        System.out.println("[Issue14-Slice1 GREEN LockWait] db=" + dbLabel()
                + " claimMs=" + claimMs + " handoffMs=" + handoffMs
                + " listenerMs=" + listenerMs + " dueToClaimDbDelayMs=" + claim.dueToClaimDbDelayMillis());
    }

    /**
     * 场景 3：onBeforeHandoff 注入等待 ~350ms 只归 HANDOFF，不归 CLAIM 或 LISTENER。
     */
    @Test
    void shouldAttributeInjectedBeforeHandoffWaitOnlyToHandoff() throws SQLException {
        startApp(false, null, Duration.ofMillis(150), Duration.ofSeconds(10));
        observer.beforeHandoffDelayMs.set(350L);

        UUID taskId = scheduleOrder(1405L, Instant.parse("2020-01-01T00:00:00Z"));
        ClaimStageEvent claim = observer.awaitClaim(
                c -> taskId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待 CLAIM");
        HandoffEvent handoff = observer.awaitHandoff(
                h -> taskId.equals(h.taskId()) && h.outcome() == HandoffOutcome.ENTERED,
                EVENT_WAIT, "等待 HANDOFF");
        ListenerEvent listener = observer.awaitListener(
                l -> taskId.equals(l.taskId()),
                EVENT_WAIT, "等待 LISTENER");

        long claimMs = TimeUnit.NANOSECONDS.toMillis(claim.claimDurationNanos());
        long handoffMs = TimeUnit.NANOSECONDS.toMillis(handoff.durationNanos());
        long listenerMs = TimeUnit.NANOSECONDS.toMillis(listener.durationNanos());
        assertThat(handoffMs).as("onBeforeHandoff 注入等待应计入 HANDOFF").isGreaterThanOrEqualTo(280L);
        assertThat(claimMs).as("交接等待不得计入 CLAIM").isLessThan(220L);
        assertThat(listenerMs).as("交接等待不得计入 LISTENER").isLessThan(220L);

        System.out.println("[Issue14-Slice1 GREEN HandoffWait] db=" + dbLabel()
                + " claimMs=" + claimMs + " handoffMs=" + handoffMs + " listenerMs=" + listenerMs);
    }

    /**
     * 场景 4：慢监听 ~350ms 与慢回写 ~350ms 分别归因。
     */
    @Test
    void shouldSeparateSlowListenerAndSlowWritebackDurations() throws SQLException {
        startApp(false, null, Duration.ofMillis(150), Duration.ofSeconds(10));
        ListenerControl.sleepInsideMs.set(350L);
        delayingDataSource.markSuccessDelayMs.set(350L);

        UUID taskId = scheduleOrder(1406L, Instant.parse("2020-01-01T00:00:00Z"));
        ClaimStageEvent claim = observer.awaitClaim(
                c -> taskId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMITTED,
                EVENT_WAIT, "等待 CLAIM");
        HandoffEvent handoff = observer.awaitHandoff(
                h -> taskId.equals(h.taskId()) && h.outcome() == HandoffOutcome.ENTERED,
                EVENT_WAIT, "等待 HANDOFF");
        ListenerEvent listener = observer.awaitListener(
                l -> taskId.equals(l.taskId()),
                EVENT_WAIT, "等待慢监听退出");
        WritebackEvent writeback = observer.awaitWriteback(
                w -> taskId.equals(w.taskId()) && w.operation() == DbOperation.COMPLETE_SUCCESS,
                EVENT_WAIT, "等待慢回写完成");

        long claimMs = TimeUnit.NANOSECONDS.toMillis(claim.claimDurationNanos());
        long handoffMs = TimeUnit.NANOSECONDS.toMillis(handoff.durationNanos());
        long listenerMs = TimeUnit.NANOSECONDS.toMillis(listener.durationNanos());
        long writebackMs = TimeUnit.NANOSECONDS.toMillis(writeback.durationNanos());
        assertThat(listener.outcome()).isEqualTo(ListenerOutcome.SUCCESS);
        assertThat(listenerMs).as("慢监听耗时应归 LISTENER").isGreaterThanOrEqualTo(280L);
        assertThat(writebackMs).as("慢回写耗时应归 WRITEBACK").isGreaterThanOrEqualTo(280L);
        assertThat(claimMs).isLessThan(220L);
        assertThat(handoffMs).isLessThan(220L);

        System.out.println("[Issue14-Slice1 GREEN SlowListenerAndWriteback] db=" + dbLabel()
                + " claimMs=" + claimMs + " handoffMs=" + handoffMs
                + " listenerMs=" + listenerMs + " writebackMs=" + writebackMs);
    }

    /**
     * 场景 5：竞争 EXPLICIT_REFUSAL 与 COMMIT_UNKNOWN 均不算成功。
     */
    @Test
    void shouldClassifyClaimContentionAndCommitUnknownWithoutCountingSuccess() throws SQLException {
        startApp(false, null, Duration.ofMillis(150), Duration.ofSeconds(10));

        // 5a. 竞争失权：发现后、领取前被其他实例抢先更新为 PROCESSING
        worker.stop();
        UUID contestedId = scheduleOrder(1407L, Instant.parse("2020-01-01T00:00:00Z"));
        delayingDataSource.onBeforeClaimLock.set(() -> {
            try (Connection other = openIndependentConnection()) {
                forceMarkProcessing(other, contestedId, UUID.randomUUID());
            } catch (SQLException ex) {
                throw new RuntimeException(ex);
            }
        });
        worker.start();
        ClaimStageEvent refused = observer.awaitClaim(
                c -> contestedId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.EXPLICIT_REFUSAL,
                EVENT_WAIT, "等待竞争 EXPLICIT_REFUSAL");
        assertThat(refused.outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
        delayingDataSource.onBeforeClaimLock.set(null);

        // 5b. 领取提交结果未知
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.CLAIM, FaultMode.COMMITTED_ACK_LOST);
        UUID unknownId = scheduleOrder(1408L, Instant.parse("2020-01-01T00:00:00Z"));
        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待 CLAIM COMMIT_UNKNOWN 注入");
        ClaimStageEvent unknown = observer.awaitClaim(
                c -> unknownId.equals(c.taskId()) && c.outcome() == DbOutcomeKind.COMMIT_UNKNOWN,
                EVENT_WAIT, "等待 CLAIM COMMIT_UNKNOWN");
        assertThat(unknown.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);

        // 确认两者均无监听与成功回写事件
        assertThat(observer.listeners).noneMatch(l -> contestedId.equals(l.taskId()) || unknownId.equals(l.taskId()));
        assertThat(observer.writebacks).noneMatch(w -> contestedId.equals(w.taskId()) || unknownId.equals(w.taskId()));
        var snap = worker.observabilitySnapshot();
        assertThat(snap.claimCounts().getOrDefault(
                new io.github.codingox.deferx.internal.worker.WorkerObservability.ClaimCounterKey(
                        "C3_ORDER_TIMEOUT", DiscoverySource.DB, DbOutcomeKind.EXPLICIT_REFUSAL), 0L))
                .isGreaterThanOrEqualTo(1L);
        assertThat(snap.claimCounts().getOrDefault(
                new io.github.codingox.deferx.internal.worker.WorkerObservability.ClaimCounterKey(
                        "C3_ORDER_TIMEOUT", DiscoverySource.DB, DbOutcomeKind.COMMIT_UNKNOWN), 0L))
                .isGreaterThanOrEqualTo(1L);
        assertThat(snap.successCounts()).isEmpty();
    }

    /**
     * 场景 6：解码失败/无路由/关停跳过记录 SKIPPED_* 且 durationNanos==null；监听阻塞中无完成样本。
     */
    @Test
    void shouldRecordSkippedHandoffsWithNullDurationAndNoListenerSampleWhileBlocked() throws SQLException {
        startApp(false, null, Duration.ofMillis(120), Duration.ofSeconds(10));
        Instant past = Instant.parse("2020-01-01T00:00:00Z");

        // 6a. 解码失败
        UUID decodeId = UUID.randomUUID();
        try (Connection conn = openIndependentConnection()) {
            insertRawTask(conn, decodeId, "C3_ORDER_TIMEOUT", "{not-json", past, 1);
        }
        HandoffEvent decodeSkipped = observer.awaitHandoff(
                h -> decodeId.equals(h.taskId()), EVENT_WAIT, "等待解码失败交接跳过");
        assertThat(decodeSkipped.outcome()).isEqualTo(HandoffOutcome.SKIPPED_DECODE_FAILED);
        assertThat(decodeSkipped.durationNanos()).isNull();

        // 6b. 无路由
        UUID routeId = UUID.randomUUID();
        try (Connection conn = openIndependentConnection()) {
            insertRawTask(conn, routeId, "NO_SUCH_C3_ROUTE", "{\"x\":1}", past, 1);
        }
        HandoffEvent routeSkipped = observer.awaitHandoff(
                h -> routeId.equals(h.taskId()), EVENT_WAIT, "等待无路由交接跳过");
        assertThat(routeSkipped.outcome()).isEqualTo(HandoffOutcome.SKIPPED_ROUTE_MISSING);
        assertThat(routeSkipped.durationNanos()).isNull();

        // 6c. 监听阻塞中无完成样本，放行后才产生 1 条
        ListenerControl.blockInside = true;
        UUID blockedId = scheduleOrder(1409L, past);
        DualReplicaTestHarness.awaitLatch(ListenerControl.entered, EVENT_WAIT, "等待监听进入阻塞");
        HandoffEvent entered = observer.awaitHandoff(
                h -> blockedId.equals(h.taskId()) && h.outcome() == HandoffOutcome.ENTERED,
                EVENT_WAIT, "等待 ENTERED 事件");
        assertThat(entered.durationNanos()).isNotNull().isGreaterThanOrEqualTo(0L);
        assertThat(observer.listeners).noneMatch(l -> blockedId.equals(l.taskId()));
        assertThat(worker.observabilitySnapshot().listenerDurationStats().count())
                .as("监听尚未退出时不得有完成样本")
                .isZero();
        ListenerControl.allowExit.countDown();
        observer.awaitListener(l -> blockedId.equals(l.taskId()), EVENT_WAIT, "等待阻塞监听退出");
        assertThat(worker.observabilitySnapshot().listenerDurationStats().count()).isEqualTo(1L);

        // 6d. 关停跳过：领取提交前停住，关停闸门关闭后放行提交
        CountDownLatch claimReady = new CountDownLatch(1);
        CountDownLatch allowClaimCommit = new CountDownLatch(1);
        delayingDataSource.claimCommitGate.set(new CommitGate(claimReady, allowClaimCommit));
        UUID shutdownId = scheduleOrder(1410L, past);
        DualReplicaTestHarness.awaitLatch(claimReady, EVENT_WAIT, "等待领取进入提交前闸门");
        Thread stopper = new Thread(() -> worker.stop(), "issue14-stopper");
        stopper.start();
        long stopDeadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (worker.isRunning() && System.nanoTime() < stopDeadline) {
            tick(Duration.ofMillis(15));
        }
        assertThat(worker.isRunning()).isFalse();
        allowClaimCommit.countDown();
        try {
            stopper.join(5000L);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
        HandoffEvent shutdownSkipped = observer.awaitHandoff(
                h -> shutdownId.equals(h.taskId()) && h.outcome() == HandoffOutcome.SKIPPED_SHUTDOWN,
                EVENT_WAIT, "等待 SKIPPED_SHUTDOWN 交接跳过");
        assertThat(shutdownSkipped.durationNanos()).isNull();
        assertThat(observer.listeners).noneMatch(l ->
                decodeId.equals(l.taskId()) || routeId.equals(l.taskId()) || shutdownId.equals(l.taskId()));
    }

    /**
     * 场景 7：成功回写重试 2 次 -> WritebackEvent 2 条且 ListenerEvent / 执行次数严格为 1。
     */
    @Test
    void shouldEmitTwoWritebacksAndSingleListenerOnWritebackRetry() throws SQLException {
        startApp(false, null, Duration.ofMillis(150), Duration.ofSeconds(10));
        ArmedFault fault = faultDataSource.armOneShot(FaultOp.COMPLETE_SUCCESS, FaultMode.UNCOMMITTED_DROPPED);
        UUID taskId = scheduleOrder(1411L, Instant.parse("2020-01-01T00:00:00Z"));
        DualReplicaTestHarness.awaitLatch(fault.injected(), EVENT_WAIT, "等待回写未提交故障注入");

        WritebackEvent second = observer.awaitWriteback(
                w -> taskId.equals(w.taskId())
                        && w.operation() == DbOperation.COMPLETE_SUCCESS
                        && w.attemptIndex() == 2,
                EVENT_WAIT, "等待第 2 次成功回写事件");
        assertThat(second.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        List<WritebackEvent> list = observer.writebacks.stream()
                .filter(w -> taskId.equals(w.taskId()) && w.operation() == DbOperation.COMPLETE_SUCCESS)
                .toList();
        assertThat(list).hasSize(2);
        assertThat(list.get(0).attemptIndex()).isEqualTo(1);
        assertThat(list.get(0).outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(list.get(1).attemptIndex()).isEqualTo(2);
        assertThat(list.get(1).outcome()).isEqualTo(DbOutcomeKind.COMMITTED);

        List<ListenerEvent> listenerList = observer.listeners.stream()
                .filter(l -> taskId.equals(l.taskId())).toList();
        assertThat(listenerList).hasSize(1);
        assertThat(ListenerControl.executions.get()).isEqualTo(1);
        awaitStatus(taskId, STATUS_SUCCESS);
    }

    private void startApp(boolean redisEnabled, String redisPrefix, Duration scanInterval, Duration leaseDuration) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName("issue14-slice1-pool");
        cfg.setJdbcUrl(jdbcUrl());
        cfg.setUsername(username());
        cfg.setPassword(password());
        cfg.setDriverClassName(driverClassName());
        cfg.setMaximumPoolSize(4);
        cfg.setMinimumIdle(1);
        cfg.setConnectionTimeout(2000L);
        workerPool = new HikariDataSource(cfg);
        delayingDataSource = new DelayingDataSource(workerPool);
        faultDataSource = new CommitFaultDataSource(delayingDataSource);
        DbHolder.dataSource = faultDataSource;

        SpringApplication app = new SpringApplication(
                redisEnabled ? Issue14RedisDemoApp.class : Issue14DbDemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        List<String> args = new java.util.ArrayList<>(List.of(
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=1",
                "--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms",
                "--deferx.worker.recovery-interval=200ms",
                "--deferx.worker.shutdown-timeout=3s",
                "--deferx.execution.lease-duration=" + leaseDuration.toMillis() + "ms",
                "--deferx.execution.renew-interval=5s",
                "--deferx.execution.max-duration=30s",
                "--deferx.retry.initial-backoff=500ms",
                "--deferx.retry.max-backoff=5s"
        ));
        if (redisEnabled) {
            args.add("--deferx.redis.enabled=true");
            args.add("--deferx.redis.prefix=" + redisPrefix);
            args.add("--spring.data.redis.host=" + redisHost());
            args.add("--spring.data.redis.port=" + redisPort());
        } else {
            args.add("--deferx.redis.enabled=false");
        }
        context = app.run(args.toArray(String[]::new));
        deferX = context.getBean(DeferXScheduler.class);
        worker = context.getBean(DeferXWorker.class);
        worker.setDiagnosticObserver(observer);
    }

    private UUID scheduleOrder(long orderId, Instant executeAt) {
        ScheduleResult res = deferX.schedule(new C3OrderEvent(orderId), executeAt);
        assertThat(res).isInstanceOf(ScheduleResult.Created.class);
        return ((ScheduleResult.Created) res).taskId();
    }

    private void awaitStatus(UUID taskId, short expected) throws SQLException {
        long deadline = System.nanoTime() + EVENT_WAIT.toNanos();
        short last = -1;
        while (System.nanoTime() < deadline) {
            try (Connection conn = openIndependentConnection()) {
                last = readTaskStatus(conn, taskId);
            }
            if (last == expected) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待任务状态 " + expected + " 超时，last=" + last);
    }

    protected abstract void bindUuidForLock(PreparedStatement ps, UUID id) throws SQLException;

    protected static void tick(Duration wait) {
        try {
            new CountDownLatch(1).await(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError(ex);
        }
    }

    record CommitGate(CountDownLatch reached, CountDownLatch release) {
    }

    static final class DelayingDataSource extends DelegatingDataSource {
        final AtomicLong markSuccessDelayMs = new AtomicLong();
        final AtomicReference<Runnable> onBeforeClaimLock = new AtomicReference<>();
        final AtomicReference<CommitGate> claimCommitGate = new AtomicReference<>();

        DelayingDataSource(DataSource target) {
            super(target);
        }

        void clear() {
            markSuccessDelayMs.set(0L);
            onBeforeClaimLock.set(null);
            CommitGate gate = claimCommitGate.getAndSet(null);
            if (gate != null) {
                gate.release().countDown();
            }
        }

        @Override
        public Connection getConnection() throws SQLException {
            return wrap(obtainTargetDataSource().getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return wrap(obtainTargetDataSource().getConnection(username, password));
        }

        private Connection wrap(Connection real) {
            AtomicBoolean isClaimTx = new AtomicBoolean(false);
            return (Connection) Proxy.newProxyInstance(
                    DelayingDataSource.class.getClassLoader(),
                    new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        String name = method.getName();
                        if ("prepareStatement".equals(name) && args != null && args.length > 0
                                && args[0] instanceof String sql) {
                            String norm = sql.toLowerCase(Locale.ROOT).replace("`", "").replaceAll("\\s+", " ");
                            if (norm.contains("for update") && norm.contains("from deferx_task")) {
                                Runnable hook = onBeforeClaimLock.getAndSet(null);
                                if (hook != null) {
                                    hook.run();
                                }
                            }
                            if (norm.contains("update deferx_task set status = 1, attempts = ?")) {
                                isClaimTx.set(true);
                            }
                            if (norm.contains("update deferx_task set status = 2, finished_at = ?")) {
                                long delay = markSuccessDelayMs.get();
                                if (delay > 0L) {
                                    tick(Duration.ofMillis(delay));
                                }
                            }
                        }
                        if ("commit".equals(name) && isClaimTx.getAndSet(false)) {
                            CommitGate gate = claimCommitGate.getAndSet(null);
                            if (gate != null) {
                                gate.reached().countDown();
                                DualReplicaTestHarness.awaitLatch(gate.release(), EVENT_WAIT, "放行领取提交");
                            }
                        }
                        if ("rollback".equals(name) || "close".equals(name)) {
                            isClaimTx.set(false);
                        }
                        try {
                            return method.invoke(real, args);
                        } catch (InvocationTargetException ex) {
                            throw ex.getTargetException();
                        }
                    });
        }
    }

    static final class StageObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        final List<DiscoveryEvent> discoveries = new CopyOnWriteArrayList<>();
        final List<ClaimStageEvent> claims = new CopyOnWriteArrayList<>();
        final List<HandoffEvent> handoffs = new CopyOnWriteArrayList<>();
        final List<ListenerEvent> listeners = new CopyOnWriteArrayList<>();
        final List<WritebackEvent> writebacks = new CopyOnWriteArrayList<>();
        final AtomicLong beforeHandoffDelayMs = new AtomicLong();

        @Override
        public void onDiscovery(DiscoveryEvent event) {
            discoveries.add(event);
        }

        @Override
        public void onBeforeHandoff(UUID taskId, UUID claimToken, String eventType) {
            long delay = beforeHandoffDelayMs.getAndSet(0L);
            if (delay > 0L) {
                tick(Duration.ofMillis(delay));
            }
        }

        @Override
        public void onClaimStage(ClaimStageEvent event) {
            claims.add(event);
        }

        @Override
        public void onHandoff(HandoffEvent event) {
            handoffs.add(event);
        }

        @Override
        public void onListener(ListenerEvent event) {
            listeners.add(event);
        }

        @Override
        public void onWriteback(WritebackEvent event) {
            writebacks.add(event);
        }

        ClaimStageEvent awaitClaim(Predicate<ClaimStageEvent> p, Duration timeout, String desc) {
            return awaitItem(claims, p, timeout, desc);
        }

        HandoffEvent awaitHandoff(Predicate<HandoffEvent> p, Duration timeout, String desc) {
            return awaitItem(handoffs, p, timeout, desc);
        }

        ListenerEvent awaitListener(Predicate<ListenerEvent> p, Duration timeout, String desc) {
            return awaitItem(listeners, p, timeout, desc);
        }

        WritebackEvent awaitWriteback(Predicate<WritebackEvent> p, Duration timeout, String desc) {
            return awaitItem(writebacks, p, timeout, desc);
        }

        private static <T> T awaitItem(List<T> items, Predicate<T> p, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (T item : items) {
                    if (p.test(item)) {
                        return item;
                    }
                }
                tick(POLL_TICK);
            }
            throw new AssertionError(desc + " 超时，已观察=" + items);
        }
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerControl {
        static final AtomicInteger executions = new AtomicInteger();
        static final AtomicLong sleepInsideMs = new AtomicLong();
        static volatile boolean blockInside;
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch allowExit = new CountDownLatch(1);

        static void reset() {
            executions.set(0);
            sleepInsideMs.set(0L);
            blockInside = false;
            entered = new CountDownLatch(1);
            allowExit = new CountDownLatch(1);
        }
    }

    @DeferXType("C3_ORDER_TIMEOUT")
    record C3OrderEvent(@DeferXKey long orderId) {
    }

    public static class C3OrderListener {
        @DeferXListener
        public void onTimeout(C3OrderEvent event) {
            ListenerControl.executions.incrementAndGet();
            ListenerControl.entered.countDown();
            long sleepMs = ListenerControl.sleepInsideMs.get();
            if (sleepMs > 0L) {
                tick(Duration.ofMillis(sleepMs));
            }
            if (ListenerControl.blockInside) {
                DualReplicaTestHarness.awaitLatch(ListenerControl.allowExit, EVENT_WAIT, "等待放行监听退出");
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
    static class Issue14DbDemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        C3OrderListener c3OrderListener() {
            return new C3OrderListener();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class Issue14RedisDemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        C3OrderListener c3OrderListener() {
            return new C3OrderListener();
        }
    }
}
