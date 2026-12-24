package io.github.codingox.deferx.scheduler;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbCallEvent;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoveryEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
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
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #13 切片 4（AC 3）双库抽象容器测试：多副本集中到期争抢与主键行锁等待受控对照。
 *
 * <p>纯 DB 与 Redis 6.2.24 离线兜底两种模式均使用两个独立 Spring 上下文和独立 {@link HikariDataSource}
 * 连接池，各 {@code concurrency=4}（总槽 8），预置 20 条互不去重（无 {@code business_key}）到期任务。
 * 通过 {@link BeanPostProcessor} 在 {@code SmartLifecycle.start()} 前注入诊断观察者，并用单次
 * {@link CyclicBarrier} 同步放行两副本首轮发现，避免只由单边抢完。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(120)
abstract class AbstractIssue13ThunderingHerdContainerTest {

    protected static final short STATUS_PENDING = 0;
    protected static final short STATUS_PROCESSING = 1;
    protected static final short STATUS_SUCCESS = 2;
    protected static final int INTERNAL_CANDIDATE_LIMIT = 32;
    protected static final int REPLICA_CONCURRENCY = 4;
    protected static final int TOTAL_TASKS = 20;
    protected static final Duration EVENT_WAIT = Duration.ofSeconds(15);
    protected static final Duration COMPLETION_WAIT = Duration.ofSeconds(30);
    protected static final Duration POLL_TICK = Duration.ofMillis(35);
    // MySQL 5.7 INFORMATION_SCHEMA.INNODB_LOCK_WAITS / INNODB_TRX 内部缓存约 100ms；
    // 轮询间隔小于 100ms 会反复重置缓存时间戳导致持续命中旧快照，因此锁等待探针单独使用 150ms 间隔。
    protected static final Duration LOCK_WAIT_POLL_TICK = Duration.ofMillis(150);
    protected static final String REDIS_62_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";
    protected static final int REDIS_OFFLINE_PORT = 6380;

    private static final Map<String, ReplicaFixture> FIXTURES = new ConcurrentHashMap<>();

    private long testStartNanos;
    private String keySuffix;
    private final List<ReplicaHandle> startedReplicas = new ArrayList<>();
    private final List<String> registeredKeys = new ArrayList<>();

    protected abstract String jdbcUrl();

    protected abstract String username();

    protected abstract String password();

    protected abstract String driverClassName();

    protected abstract Connection openIndependentConnection() throws SQLException;

    protected abstract Instant readDbNow(Connection observer) throws SQLException;

    protected abstract int countTasksByStatus(Connection observer, short status) throws SQLException;

    protected abstract List<TaskSnapshot> readAllTaskSnapshots(Connection observer) throws SQLException;

    protected abstract TaskSnapshot readTaskSnapshot(Connection observer, UUID taskId) throws SQLException;

    protected abstract long readSessionId(Connection conn) throws SQLException;

    protected abstract Instant lockRowForUpdate(Connection holder, UUID taskId) throws SQLException;

    protected abstract LockWaitSnapshot readLockWaitBlockedBy(Connection observer, long holderSessionId)
            throws SQLException;

    protected abstract void markClaimedByHolder(
            Connection holder, UUID taskId, UUID token, Instant dbNow, Instant leaseUntil, Instant deadline)
            throws SQLException;

    protected abstract String readEffectiveLockWaitTimeoutLabel(Connection observer) throws SQLException;

    protected abstract String dbLabel();

    @BeforeEach
    void resetState() throws SQLException {
        testStartNanos = System.nanoTime();
        keySuffix = UUID.randomUUID().toString().substring(0, 8);
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @AfterEach
    void tearDown() {
        for (int i = startedReplicas.size() - 1; i >= 0; i--) {
            releaseHandle(startedReplicas.get(i));
        }
        startedReplicas.clear();
        for (String key : registeredKeys) {
            FIXTURES.remove(key);
        }
        registeredKeys.clear();
    }

    /**
     * 集中到期争抢（纯 DB）：2 独立副本（总槽 8）同步放行首轮发现，争抢 20 条互不去重到期任务。
     */
    @Test
    void shouldCoordinateThunderingHerdOnPureDb() throws Exception {
        Set<UUID> seededIds = seedDueTasks(TOTAL_TASKS);
        CyclicBarrier firstDiscoverBarrier = new CyclicBarrier(2);

        ReplicaHandle replicaA = startReplica(
                "herd-db-a-" + keySuffix, "issue13-s4-db-a", false, null, 0, null,
                "db", firstDiscoverBarrier, REPLICA_CONCURRENCY, Duration.ofMillis(200));
        ReplicaHandle replicaB = startReplica(
                "herd-db-b-" + keySuffix, "issue13-s4-db-b", false, null, 0, null,
                "db", firstDiscoverBarrier, REPLICA_CONCURRENCY, Duration.ofMillis(200));

        verifyThunderingHerd("pure-db", "db", seededIds, replicaA, replicaB, false);
    }

    /**
     * 集中到期争抢（Redis 6.2.24 离线兜底）：启动前 {@code SHUTDOWN SAVE} 使 6380 离线，
     * 核验 {@code redisPopCount == 0} 且 {@code dbFallbackScanCount > 0}。
     */
    @Test
    @Timeout(180)
    void shouldCoordinateThunderingHerdWithRedisOfflineFallback() throws Exception {
        try (GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse(REDIS_62_IMAGE))
                .withExposedPorts(6379, REDIS_OFFLINE_PORT)
                .withCommand("sh", "-c",
                        "redis-server --port " + REDIS_OFFLINE_PORT
                                + " --daemonize yes --dbfilename issue13-slice4.rdb"
                                + " && exec redis-server --port 6379")
                .waitingFor(Wait.forListeningPort())) {
            redis.start();
            var infoResult = redis.execInContainer("redis-cli", "--raw", "-p",
                    String.valueOf(REDIS_OFFLINE_PORT), "INFO", "server");
            assertThat(infoResult.getExitCode()).as(infoResult.getStderr()).isZero();
            String infoStdout = infoResult.getStdout();
            assertThat(infoStdout)
                    .as("必须使用真实 Redis 6.2.x 镜像，当前 INFO server=%s", infoStdout)
                    .contains("redis_version:6.2.");
            String redisVersionLine = infoStdout.lines()
                    .filter(l -> l.startsWith("redis_version:"))
                    .findFirst()
                    .orElse("unknown");
            var shutdownResult = redis.execInContainer("redis-cli", "--raw", "-p",
                    String.valueOf(REDIS_OFFLINE_PORT), "SHUTDOWN", "SAVE");
            assertThat(shutdownResult.getExitCode()).as(shutdownResult.getStderr()).isZero();
            var pingAfterShutdown = redis.execInContainer("redis-cli", "--raw", "-p",
                    String.valueOf(REDIS_OFFLINE_PORT), "PING");
            assertThat(pingAfterShutdown.getExitCode())
                    .as("Redis 离线端点 6380 在 SHUTDOWN SAVE 后必须不可连接")
                    .isNotZero();
            logLine("redis-offline-ready", redisVersionLine
                    + " image=" + REDIS_62_IMAGE
                    + " endpoint=" + redis.getHost() + ":" + redis.getMappedPort(REDIS_OFFLINE_PORT)
                    + " pingExitAfterShutdown=" + pingAfterShutdown.getExitCode());

            Set<UUID> seededIds = seedDueTasks(TOTAL_TASKS);
            String prefix = "deferx:issue13:s4:" + keySuffix;
            CyclicBarrier firstDiscoverBarrier = new CyclicBarrier(2);

            ReplicaHandle replicaA = startReplica(
                    "herd-redis-off-a-" + keySuffix, "issue13-s4-roff-a",
                    true, redis.getHost(), redis.getMappedPort(REDIS_OFFLINE_PORT), prefix,
                    "db-fallback", firstDiscoverBarrier, REPLICA_CONCURRENCY, Duration.ofMillis(200));
            ReplicaHandle replicaB = startReplica(
                    "herd-redis-off-b-" + keySuffix, "issue13-s4-roff-b",
                    true, redis.getHost(), redis.getMappedPort(REDIS_OFFLINE_PORT), prefix,
                    "db-fallback", firstDiscoverBarrier, REPLICA_CONCURRENCY, Duration.ofMillis(200));

            verifyThunderingHerd("redis-6.2-offline-fallback", "db-fallback", seededIds, replicaA, replicaB, true);
        }
    }

    /**
     * 主键行锁等待受控对照（纯 DB）：独立连接 A 持目标行 {@code FOR UPDATE}，
     * 通过真实 DB 视图观测到副本 B 的 {@code CLAIM} 在等锁，A 提交改为 {@code PROCESSING} 后
     * B 拿到锁并由 DB 明确裁决为 {@code EXPLICIT_REFUSAL}（非超时、非双重领取）。
     */
    @Test
    void shouldDistinguishPrimaryKeyRowLockWaitFromLostRaceOnPureDb() throws Exception {
        Set<UUID> seededIds = seedDueTasks(1);
        UUID taskId = seededIds.iterator().next();

        String dbLockTimeoutLabel;
        try (Connection observer = openIndependentConnection()) {
            dbLockTimeoutLabel = readEffectiveLockWaitTimeoutLabel(observer);
        }

        UUID tokenA = UUID.randomUUID();
        LockWaitSnapshot observedWait;
        long holdMillis;
        ReplicaHandle replicaB;

        try (Connection holderA = openIndependentConnection()) {
            holderA.setAutoCommit(false);
            long holderSessionId = readSessionId(holderA);
            Instant lockedDbNow = lockRowForUpdate(holderA, taskId);
            long holdStartNanos = System.nanoTime();
            try {
                // 启动副本 B（worker 自动开始发现并向该主键发起 CLAIM FOR UPDATE）
                replicaB = startReplica(
                        "pk-lock-b-" + keySuffix, "issue13-s4-pklock-b", false, null, 0, null,
                        null, null, 1, Duration.ofMillis(200));

                observedWait = awaitLockWaitBlockedBy(holderSessionId, Duration.ofSeconds(10));
                Instant updateDbNow = readDbNow(holderA);
                Instant leaseUntil = updateDbNow.plusSeconds(10);
                Instant deadline = updateDbNow.plusSeconds(30);
                markClaimedByHolder(holderA, taskId, tokenA, updateDbNow, leaseUntil, deadline);
                holderA.commit();
                holdMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - holdStartNanos);
                logLine("pk-lock-holder-committed", "taskId=" + taskId
                        + " tokenA=" + tokenA
                        + " holderSessionId=" + holderSessionId
                        + " lockedDbNow=" + lockedDbNow
                        + " updateDbNow=" + updateDbNow
                        + " holdMillis=" + holdMillis
                        + " dbLockWaitTimeout=" + dbLockTimeoutLabel
                        + " waitSnapshot=" + observedWait);
            } catch (Throwable ex) {
                holderA.rollback();
                throw ex;
            }
            awaitNoLockWaitBlockedBy(holderSessionId, EVENT_WAIT);
        }

        assertThat(observedWait).isNotNull();
        assertThat(holdMillis)
                .as("持锁时长必须远低于默认锁等待时限（5s），避免超时冒充明确失权")
                .isLessThan(4_500L);

        DbCallEvent claimB = replicaB.observer().awaitDbEvent(
                e -> e.operation() == DbOperation.CLAIM && taskId.equals(e.taskId()),
                EVENT_WAIT,
                "等待副本 B 在释放主键行锁后完成 CLAIM 裁决");
        assertThat(claimB.outcome())
                .as("拿到行锁后由 DB 明确裁决为 EXPLICIT_REFUSAL，而不是超时或 SQL 报错")
                .isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
        assertThat(claimB.detail()).isEqualTo("status-not-pending");
        assertThat(claimB.writeStarted()).isFalse();
        assertThat(claimB.taskExecuteAt()).isNotNull();
        assertThat(claimB.dbNowAfterLock()).isNotNull();

        TaskSnapshot finalRow = readSnapshot(taskId);
        assertThat(finalRow.status()).isEqualTo(STATUS_PROCESSING);
        assertThat(finalRow.attempts()).isEqualTo(1);
        assertThat(finalRow.claimToken()).isEqualTo(tokenA);
        assertThat(replicaB.fixture().entries.get())
                .as("失去竞争的副本 B 监听入口次数必须为 0")
                .isZero();

        logLine("pk-lock-claim-b-refused", "taskId=" + taskId
                + " outcome=" + claimB.outcome()
                + " detail=" + claimB.detail()
                + " writeStarted=" + claimB.writeStarted()
                + " durationMs=" + TimeUnit.NANOSECONDS.toMillis(claimB.durationNanos())
                + " taskExecuteAt=" + claimB.taskExecuteAt()
                + " dbNowAfterLock=" + claimB.dbNowAfterLock()
                + " effectiveTimeouts=" + claimB.effectiveTimeouts()
                + " dbStatus=" + finalRow.status()
                + " dbAttempts=" + finalRow.attempts()
                + " dbToken=" + finalRow.claimToken()
                + " entriesB=" + replicaB.fixture().entries.get());
    }

    private void verifyThunderingHerd(
            String mode,
            String expectedSource,
            Set<UUID> seededIds,
            ReplicaHandle replicaA,
            ReplicaHandle replicaB,
            boolean redisOfflineMode) throws SQLException {
        // 1. 等待独立连接观察到全部 20 条终态 SUCCESS
        awaitAllSucceeded(COMPLETION_WAIT);
        // 2. 等待两侧观察者收齐 20 条 COMMITTED CLAIM 事件
        awaitCombinedClaimCommitted(replicaA.observer(), replicaB.observer(), TOTAL_TASKS, EVENT_WAIT);

        // 3. 逐条核验 DB 终态：status=SUCCESS, attempts=1, finished_at != null, active_key == null
        List<TaskSnapshot> rows;
        try (Connection observer = openIndependentConnection()) {
            rows = readAllTaskSnapshots(observer);
        }
        assertThat(rows).hasSize(TOTAL_TASKS);
        for (TaskSnapshot row : rows) {
            assertThat(row.status()).as("[%s] 任务 %s 最终状态应为 SUCCESS", mode, row.id()).isEqualTo(STATUS_SUCCESS);
            assertThat(row.attempts()).as("[%s] 任务 %s attempts 应为 1", mode, row.id()).isEqualTo(1);
            assertThat(row.claimToken()).isNull();
            assertThat(row.finishedAt()).isNotNull();
            assertThat(row.activeKeyPresent()).isFalse();
        }

        // 4. 总监听入口次数严格等于 20，且每个任务 ID 仅执行一次（零双重领取/零重复执行）
        int entriesA = replicaA.fixture().entries.get();
        int entriesB = replicaB.fixture().entries.get();
        assertThat(entriesA + entriesB)
                .as("[%s] 两副本总监听入口次数必须严格等于 %d (A=%d, B=%d)", mode, TOTAL_TASKS, entriesA, entriesB)
                .isEqualTo(TOTAL_TASKS);
        Set<UUID> executedIds = new HashSet<>(replicaA.fixture().executedIds);
        executedIds.addAll(replicaB.fixture().executedIds);
        assertThat(executedIds).isEqualTo(seededIds);
        assertThat(Collections.disjoint(replicaA.fixture().executedIds, replicaB.fixture().executedIds))
                .as("[%s] 两副本执行的任务集合必须互斥（零双重执行）。A=%d B=%d",
                        mode, replicaA.fixture().executedIds.size(), replicaB.fixture().executedIds.size())
                .isTrue();

        // 5. Redis 离线兜底模式核验真实发现来源
        if (redisOfflineMode) {
            assertThat(replicaA.worker().redisPopCount()).isZero();
            assertThat(replicaB.worker().redisPopCount()).isZero();
            assertThat(replicaA.worker().dbFallbackScanCount()).isGreaterThan(0);
            assertThat(replicaB.worker().dbFallbackScanCount()).isGreaterThan(0);
        }

        // 6. 逐轮候选上限校验
        List<DiscoveryEvent> discoveriesA = replicaA.observer().discoveries();
        List<DiscoveryEvent> discoveriesB = replicaB.observer().discoveries();
        assertCandidateBounds(mode + "/A", discoveriesA);
        assertCandidateBounds(mode + "/B", discoveriesB);

        // 7. 首轮候选 ID 列表与重叠数（验证未随机打散）
        DiscoveryEvent firstA = discoveriesA.stream()
                .filter(d -> d.returnedCount() > 0 && expectedSource.equals(d.source()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("[" + mode + "] 副本 A 未观察到非空 " + expectedSource + " 发现"));
        DiscoveryEvent firstB = discoveriesB.stream()
                .filter(d -> d.returnedCount() > 0 && expectedSource.equals(d.source()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("[" + mode + "] 副本 B 未观察到非空 " + expectedSource + " 发现"));
        Set<UUID> overlap = new HashSet<>(firstA.candidateIds());
        overlap.retainAll(firstB.candidateIds());
        assertThat(overlap.size())
                .as("[%s] 同步放行首轮发现后两副本候选必须有重叠（未随机打散）。firstA=%s firstB=%s",
                        mode, firstA.candidateIds(), firstB.candidateIds())
                .isPositive();

        // 8. 竞争结果分类统计
        List<DbCallEvent> allClaims = new ArrayList<>();
        allClaims.addAll(replicaA.observer().dbEvents(e -> e.operation() == DbOperation.CLAIM));
        allClaims.addAll(replicaB.observer().dbEvents(e -> e.operation() == DbOperation.CLAIM));

        long committedClaims = countOutcome(allClaims, DbOutcomeKind.COMMITTED);
        long refusedClaims = countOutcome(allClaims, DbOutcomeKind.EXPLICIT_REFUSAL);
        long lockOrSqlFailed = countOutcome(allClaims, DbOutcomeKind.DB_LOCK_OR_SQL_FAILED);
        long connFailed = countOutcome(allClaims, DbOutcomeKind.CONNECTION_ACQUISITION_FAILED);
        long commitUnknown = countOutcome(allClaims, DbOutcomeKind.COMMIT_UNKNOWN);

        assertThat(committedClaims)
                .as("[%s] 两副本合计 CLAIM COMMITTED 必须等于 %d", mode, TOTAL_TASKS)
                .isEqualTo(TOTAL_TASKS);

        // 9. 到期至领取延迟样本（纯 DB 时钟：Duration.between(taskExecuteAt, dbNowAfterLock)）
        List<Long> latenciesMs = new ArrayList<>();
        for (DbCallEvent event : allClaims) {
            if (event.outcome() == DbOutcomeKind.COMMITTED) {
                assertThat(event.taskExecuteAt()).isNotNull();
                assertThat(event.dbNowAfterLock()).isNotNull();
                latenciesMs.add(Duration.between(event.taskExecuteAt(), event.dbNowAfterLock()).toMillis());
            }
        }
        Collections.sort(latenciesMs);
        long minLatencyMs = latenciesMs.get(0);
        long maxLatencyMs = latenciesMs.get(latenciesMs.size() - 1);
        long medianLatencyMs = latenciesMs.size() % 2 == 1
                ? latenciesMs.get(latenciesMs.size() / 2)
                : (latenciesMs.get(latenciesMs.size() / 2 - 1) + latenciesMs.get(latenciesMs.size() / 2)) / 2;

        logLine("summary", "mode=" + mode
                + " source=" + expectedSource
                + " firstRoundA=" + firstA.candidateIds()
                + " firstRoundB=" + firstB.candidateIds()
                + " firstRoundOverlap=" + overlap.size()
                + " discoveryRoundsA=" + discoveriesA.size()
                + " discoveryRoundsB=" + discoveriesB.size()
                + " entriesA=" + entriesA
                + " entriesB=" + entriesB
                + " claimCommitted=" + committedClaims
                + " claimExplicitRefusal=" + refusedClaims
                + " claimLockOrSqlFailed=" + lockOrSqlFailed
                + " claimConnFailed=" + connFailed
                + " claimCommitUnknown=" + commitUnknown
                + " redisPopA=" + replicaA.worker().redisPopCount()
                + " redisPopB=" + replicaB.worker().redisPopCount()
                + " dbFallbackScanA=" + replicaA.worker().dbFallbackScanCount()
                + " dbFallbackScanB=" + replicaB.worker().dbFallbackScanCount()
                + " dueToClaimLatencyMs(min/median/max)=" + minLatencyMs + "/" + medianLatencyMs + "/" + maxLatencyMs
                + " [仅本机容器样本观察，不推为生产性能结论]");
    }

    private static void assertCandidateBounds(String label, List<DiscoveryEvent> events) {
        assertThat(events).as("[%s] 至少应有一轮发现事件", label).isNotEmpty();
        for (DiscoveryEvent d : events) {
            int maxAllowed = Math.min(d.availableSlotsBeforeReserve(), INTERNAL_CANDIDATE_LIMIT);
            assertThat(d.returnedCount())
                    .as("[%s] returnedCount <= candidateRequestLimit: %s", label, d)
                    .isLessThanOrEqualTo(d.candidateRequestLimit());
            assertThat(d.candidateRequestLimit())
                    .as("[%s] candidateRequestLimit <= reservedSlots: %s", label, d)
                    .isLessThanOrEqualTo(d.reservedSlots());
            assertThat(d.reservedSlots())
                    .as("[%s] reservedSlots <= min(availableSlotsBeforeReserve, 32): %s", label, d)
                    .isLessThanOrEqualTo(maxAllowed);
        }
    }

    private static long countOutcome(List<DbCallEvent> events, DbOutcomeKind outcome) {
        return events.stream().filter(e -> e.outcome() == outcome).count();
    }

    private Set<UUID> seedDueTasks(int count) throws SQLException {
        Instant dueAt;
        try (Connection observer = openIndependentConnection()) {
            dueAt = readDbNow(observer).minusMillis(50);
        }
        HikariConfig config = new HikariConfig();
        config.setPoolName("issue13-s4-producer");
        config.setJdbcUrl(jdbcUrl());
        config.setUsername(username());
        config.setPassword(password());
        config.setDriverClassName(driverClassName());
        config.setMaximumPoolSize(2);
        config.setMinimumIdle(1);
        Set<UUID> ids = new HashSet<>();
        try (HikariDataSource pool = new HikariDataSource(config)) {
            String producerKey = "producer-" + keySuffix + "-" + UUID.randomUUID().toString().substring(0, 6);
            ReplicaFixture fixture = new ReplicaFixture(new RecordingObserver(null, null), null, 0);
            fixture.dataSource = pool;
            FIXTURES.put(producerKey, fixture);
            try {
                SpringApplication app = new SpringApplication(PureDbReplicaApp.class);
                app.setWebApplicationType(WebApplicationType.NONE);
                try (ConfigurableApplicationContext ctx = app.run(
                        "--test.replica.key=" + producerKey,
                        "--deferx.redis.enabled=false",
                        "--deferx.worker.enabled=false",
                        "--deferx.cleanup.enabled=false")) {
                    DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
                    for (int i = 0; i < count; i++) {
                        ScheduleResult result = scheduler.schedule(new HerdTaskEvent(i + 1), dueAt);
                        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
                        ids.add(((ScheduleResult.Created) result).taskId());
                    }
                }
            } finally {
                FIXTURES.remove(producerKey);
            }
        }
        try (Connection observer = openIndependentConnection()) {
            assertThat(countTasksByStatus(observer, STATUS_PENDING))
                    .as("启动副本前必须确认全部 %d 条到期任务已提交且为 PENDING", count)
                    .isEqualTo(count);
        }
        logLine("seeded", "count=" + count + " dueAt=" + dueAt);
        return ids;
    }

    private ReplicaHandle startReplica(
            String fixtureKey,
            String poolName,
            boolean redisEnabled,
            String redisHost,
            int redisPort,
            String redisPrefix,
            String barrierSource,
            CyclicBarrier firstDiscoverBarrier,
            int concurrency,
            Duration scanInterval) {
        RecordingObserver observer = new RecordingObserver(barrierSource, firstDiscoverBarrier);
        ReplicaFixture fixture = new ReplicaFixture(observer, redisHost, redisPort);
        HikariConfig config = new HikariConfig();
        config.setPoolName(poolName);
        config.setJdbcUrl(jdbcUrl());
        config.setUsername(username());
        config.setPassword(password());
        config.setDriverClassName(driverClassName());
        config.setMaximumPoolSize(Math.max(4, concurrency * 2));
        config.setMinimumIdle(1);
        config.setConnectionTimeout(2000L);
        HikariDataSource pool = new HikariDataSource(config);
        fixture.dataSource = pool;
        FIXTURES.put(fixtureKey, fixture);
        registeredKeys.add(fixtureKey);

        List<String> args = new ArrayList<>();
        args.add("--test.replica.key=" + fixtureKey);
        args.add("--deferx.cleanup.enabled=false");
        args.add("--deferx.worker.enabled=true");
        args.add("--deferx.worker.concurrency=" + concurrency);
        args.add("--deferx.worker.scan-interval=" + scanInterval.toMillis() + "ms");
        args.add("--deferx.worker.recovery-interval=60s");
        args.add("--deferx.worker.shutdown-timeout=3s");
        args.add("--deferx.execution.lease-duration=10s");
        args.add("--deferx.execution.renew-interval=2s");
        args.add("--deferx.execution.max-duration=30s");
        if (redisEnabled) {
            args.add("--deferx.redis.enabled=true");
            args.add("--deferx.redis.prefix=" + redisPrefix);
        } else {
            args.add("--deferx.redis.enabled=false");
        }

        Class<?> appClass = redisEnabled ? RedisReplicaApp.class : PureDbReplicaApp.class;
        SpringApplication app = new SpringApplication(appClass);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext context = app.run(args.toArray(String[]::new));
        DeferXWorker worker = context.getBean(DeferXWorker.class);
        ReplicaHandle handle = new ReplicaHandle(pool, context, worker, observer, fixture);
        startedReplicas.add(handle);
        return handle;
    }

    private static void releaseHandle(ReplicaHandle handle) {
        if (handle == null) {
            return;
        }
        try {
            handle.context().close();
        } finally {
            handle.pool().close();
        }
    }

    private void awaitAllSucceeded(Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int lastSuccess = 0;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                lastSuccess = countTasksByStatus(observer, STATUS_SUCCESS);
            }
            if (lastSuccess >= TOTAL_TASKS) {
                return;
            }
            tick(POLL_TICK);
        }
        throw new AssertionError("等待全部 " + TOTAL_TASKS + " 条任务完成超时，lastSuccess=" + lastSuccess);
    }

    private static void awaitCombinedClaimCommitted(
            RecordingObserver a, RecordingObserver b, int expected, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            long total = a.dbEvents(e -> e.operation() == DbOperation.CLAIM && e.outcome() == DbOutcomeKind.COMMITTED).size()
                    + b.dbEvents(e -> e.operation() == DbOperation.CLAIM && e.outcome() == DbOutcomeKind.COMMITTED).size();
            if (total >= expected) {
                return;
            }
            tick(Duration.ofMillis(20));
        }
        throw new AssertionError("等待两副本合计 CLAIM COMMITTED 达到 " + expected + " 超时");
    }

    private TaskSnapshot readSnapshot(UUID taskId) throws SQLException {
        try (Connection observer = openIndependentConnection()) {
            return readTaskSnapshot(observer, taskId);
        }
    }

    private LockWaitSnapshot awaitLockWaitBlockedBy(long holderSessionId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LockWaitSnapshot last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readLockWaitBlockedBy(observer, holderSessionId);
            }
            if (last != null) {
                return last;
            }
            tick(LOCK_WAIT_POLL_TICK);
        }
        throw new AssertionError("未观察到被连接 " + holderSessionId + " 阻塞的真实 CLAIM 行锁等待（"
                + timeout + "），last=" + last);
    }

    private void awaitNoLockWaitBlockedBy(long holderSessionId, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        LockWaitSnapshot last = null;
        while (System.nanoTime() < deadline) {
            LockWaitSnapshot wait;
            try (Connection observer = openIndependentConnection()) {
                wait = readLockWaitBlockedBy(observer, holderSessionId);
            }
            if (wait == null) {
                return;
            }
            last = wait;
            tick(LOCK_WAIT_POLL_TICK);
        }
        throw new AssertionError("释放锁后仍观察到锁等待，holderSessionId=" + holderSessionId + ", last=" + last);
    }

    private void logLine(String phase, String detail) {
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - testStartNanos);
        System.out.println("[Issue13-Slice4 " + dbLabel() + " " + phase + "] t=" + elapsedMs + "ms " + detail);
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
            UUID id,
            short status,
            int attempts,
            UUID claimToken,
            Instant executeAt,
            Instant leaseUntil,
            Instant finishedAt,
            boolean activeKeyPresent
    ) {
    }

    protected record LockWaitSnapshot(
            long waitingSessionId,
            String waitingStateOrEvent,
            String waitingQuery
    ) {
    }

    private record ReplicaHandle(
            HikariDataSource pool,
            ConfigurableApplicationContext context,
            DeferXWorker worker,
            RecordingObserver observer,
            ReplicaFixture fixture
    ) {
    }

    static final class ReplicaFixture {
        volatile DataSource dataSource;
        final RecordingObserver observer;
        final String redisHost;
        final int redisPort;
        final AtomicInteger entries = new AtomicInteger();
        final Set<UUID> executedIds = ConcurrentHashMap.newKeySet();

        ReplicaFixture(RecordingObserver observer, String redisHost, int redisPort) {
            this.observer = observer;
            this.redisHost = redisHost;
            this.redisPort = redisPort;
        }
    }

    static final class RecordingObserver implements WorkerDiagnostics.WorkerDiagnosticObserver {
        private final String barrierSource;
        private final CyclicBarrier firstDiscoverBarrier;
        private final AtomicBoolean barrierTripped = new AtomicBoolean();
        private final List<DiscoveryEvent> discoveryEvents = new CopyOnWriteArrayList<>();
        private final List<DbCallEvent> dbCallEvents = new CopyOnWriteArrayList<>();

        RecordingObserver(String barrierSource, CyclicBarrier firstDiscoverBarrier) {
            this.barrierSource = barrierSource;
            this.firstDiscoverBarrier = firstDiscoverBarrier;
        }

        @Override
        public void onBeforeDiscover(String source, int reserved) {
            if (firstDiscoverBarrier != null
                    && barrierSource != null
                    && barrierSource.equals(source)
                    && barrierTripped.compareAndSet(false, true)) {
                try {
                    firstDiscoverBarrier.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("等待首轮发现同步屏障被中断", ex);
                } catch (BrokenBarrierException | TimeoutException ex) {
                    throw new AssertionError("等待首轮发现同步屏障失败: source=" + source, ex);
                }
            }
        }

        @Override
        public void onDiscovery(DiscoveryEvent event) {
            discoveryEvents.add(event);
        }

        @Override
        public void onDbCall(DbCallEvent event) {
            dbCallEvents.add(event);
        }

        List<DiscoveryEvent> discoveries() {
            return List.copyOf(discoveryEvents);
        }

        List<DbCallEvent> dbEvents(Predicate<DbCallEvent> predicate) {
            return dbCallEvents.stream().filter(predicate).toList();
        }

        DbCallEvent awaitDbEvent(Predicate<DbCallEvent> predicate, Duration timeout, String desc) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (DbCallEvent event : dbCallEvents) {
                    if (predicate.test(event)) {
                        return event;
                    }
                }
                tick(Duration.ofMillis(20));
            }
            throw new AssertionError(desc + " 超时（" + timeout + "），已观察事件=" + dbCallEvents);
        }
    }

    @DeferXType("HERD_TASK")
    record HerdTaskEvent(int seq) {
    }

    public static class HerdTaskListener {
        private final ReplicaFixture fixture;

        public HerdTaskListener(ReplicaFixture fixture) {
            this.fixture = fixture;
        }

        @DeferXListener
        public void onHerdTask(HerdTaskEvent event, DeferXContext context) {
            fixture.entries.incrementAndGet();
            fixture.executedIds.add(context.executionId());
        }
    }

    static final class WorkerObserverInjector implements BeanPostProcessor {
        private final ReplicaFixture fixture;

        WorkerObserverInjector(ReplicaFixture fixture) {
            this.fixture = fixture;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
            if (bean instanceof DeferXWorker worker) {
                worker.setDiagnosticObserver(fixture.observer);
            }
            return bean;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class PureDbReplicaApp {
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
        HerdTaskListener herdTaskListener(ReplicaFixture fixture) {
            return new HerdTaskListener(fixture);
        }

        @Bean
        static WorkerObserverInjector workerObserverInjector(ReplicaFixture fixture) {
            return new WorkerObserverInjector(fixture);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class RedisReplicaApp {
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
        RedisConnectionFactory redisConnectionFactory(ReplicaFixture fixture) {
            RedisStandaloneConfiguration cfg = new RedisStandaloneConfiguration(fixture.redisHost, fixture.redisPort);
            LettuceConnectionFactory factory = new LettuceConnectionFactory(cfg);
            factory.afterPropertiesSet();
            return factory;
        }

        @Bean
        HerdTaskListener herdTaskListener(ReplicaFixture fixture) {
            return new HerdTaskListener(fixture);
        }

        @Bean
        static WorkerObserverInjector workerObserverInjector(ReplicaFixture fixture) {
            return new WorkerObserverInjector(fixture);
        }
    }
}
