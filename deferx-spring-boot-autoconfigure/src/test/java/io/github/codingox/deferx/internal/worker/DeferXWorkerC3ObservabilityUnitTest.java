package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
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
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.lang.reflect.RecordComponent;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 工单 #14 切片 1 L1 单元测试：
 * 覆盖发现来源（含 {@code UNKNOWN}）、交接跳过 {@code durationNanos==null}、
 * 监听未退出无样本、低基数维度不含高基数字段以及兼容 #13 构造重载。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXWorkerC3ObservabilityUnitTest {

    private static final String NOW_LITERAL = "2026-12-24T00:00:00.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";
    private static final String FUTURE_LITERAL = "2026-12-24T00:00:30.000000";

    @Test
    void shouldKeepLowCardinalityKeysFreeOfHighCardinalityFields() {
        Set<String> forbidden = Set.of(
                "taskid", "businesskey", "claimtoken", "lasterror", "message", "payload", "remark", "exception");
        List<Class<?>> keyTypes = List.of(
                WorkerObservability.ClaimCounterKey.class,
                WorkerObservability.HandoffCounterKey.class,
                WorkerObservability.ListenerCounterKey.class,
                WorkerObservability.WritebackCounterKey.class,
                WorkerObservability.TerminalFailureCounterKey.class
        );
        for (Class<?> keyType : keyTypes) {
            List<String> componentNames = Arrays.stream(keyType.getRecordComponents())
                    .map(RecordComponent::getName)
                    .map(n -> n.toLowerCase(Locale.ROOT))
                    .toList();
            assertThat(componentNames)
                    .as("低基数计数键 %s 不得包含高基数字段", keyType.getSimpleName())
                    .noneMatch(forbidden::contains);
        }

        // 兼容 #13 6 参 DiscoveryEvent 构造，默认 UNKNOWN 与 null（不用 0L 作哨兵）
        DiscoveryEvent legacy = new DiscoveryEvent("db", 4, 2, 2, 0, List.of());
        assertThat(legacy.source()).isEqualTo("db");
        assertThat(legacy.discoverySource()).isEqualTo(DiscoverySource.UNKNOWN);
        assertThat(legacy.discoveredAtNanos()).isNull();
    }

    @Test
    void shouldRecordDiscoverySourceIncludingUnknownAndNullDurationOnSkippedHandoff() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        List<DiscoveryEvent> discoveries = new CopyOnWriteArrayList<>();
        List<ClaimStageEvent> claims = new CopyOnWriteArrayList<>();
        List<HandoffEvent> handoffs = new CopyOnWriteArrayList<>();
        List<ListenerEvent> listeners = new CopyOnWriteArrayList<>();
        List<WritebackEvent> writebacks = new CopyOnWriteArrayList<>();

        DataSource ds = newStubMySqlDataSource(taskId, "UNKNOWN_ROUTE_EVENT", "{\"v\":1}", (short) 1, token);
        DeferXProperties props = newProperties();
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onDiscovery(DiscoveryEvent event) {
                discoveries.add(event);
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
        });

        // 1. 直接反射调用 7 参 ClaimedTask 构造（兼容既有反射单测），验证未知来源归类 UNKNOWN 且无路由跳过耗时为 null
        Class<?> claimedType = claimedTaskType();
        Constructor<?> legacyCtor = claimedType.getDeclaredConstructor(
                UUID.class, UUID.class, String.class, String.class, String.class, int.class, int.class);
        legacyCtor.setAccessible(true);
        Object legacyClaimed = legacyCtor.newInstance(
                taskId, token, "UNKNOWN_ROUTE_EVENT", "{\"v\":1}", null, 1, 5);
        Method executeClaimed = DeferXWorker.class.getDeclaredMethod("executeClaimed", claimedType);
        executeClaimed.setAccessible(true);
        executeClaimed.invoke(worker, legacyClaimed);

        assertThat(handoffs).singleElement().satisfies(h -> {
            assertThat(h.outcome()).isEqualTo(HandoffOutcome.SKIPPED_ROUTE_MISSING);
            assertThat(h.discoverySource()).isEqualTo(DiscoverySource.UNKNOWN);
            assertThat(h.durationNanos()).isNull();
        });
        assertThat(listeners).isEmpty();
        assertThat(writebacks).singleElement().satisfies(w -> {
            assertThat(w.operation()).isEqualTo(DbOperation.COMPLETE_RETRY_PENDING);
            assertThat(w.attemptIndex()).isEqualTo(1);
            assertThat(w.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        });

        WorkerObservability.Snapshot snap = worker.observabilitySnapshot();
        assertThat(snap.handoffCounts().get(
                new WorkerObservability.HandoffCounterKey("UNKNOWN_ROUTE_EVENT", HandoffOutcome.SKIPPED_ROUTE_MISSING)))
                .isEqualTo(1L);
        assertThat(snap.listenerDurationStats().count()).isZero();
        assertThat(snap.writebackCounts().get(
                new WorkerObservability.WritebackCounterKey(
                        "UNKNOWN_ROUTE_EVENT", DbOperation.COMPLETE_RETRY_PENDING, DbOutcomeKind.COMMITTED)))
                .isEqualTo(1L);

        // 2. 通过 1 参 claim(UUID) 兼容重载验证未采样发现时刻时 discoveredAtNanos 与 discoveryToClaimWaitNanos 均为 null
        Method claimOneArg = DeferXWorker.class.getDeclaredMethod("claim", UUID.class);
        claimOneArg.setAccessible(true);
        claimOneArg.invoke(worker, taskId);
        assertThat(claims).singleElement().satisfies(c -> {
            assertThat(c.discoverySource()).isEqualTo(DiscoverySource.UNKNOWN);
            assertThat(c.discoveredAtNanos()).isNull();
            assertThat(c.discoveryToClaimWaitNanos()).isNull();
        });

        // 3. 通过 WorkerObservability 验证 UNKNOWN 发现来源可独立计数
        WorkerObservability obs = new WorkerObservability();
        obs.recordDiscovery(DiscoverySource.UNKNOWN);
        obs.recordDiscovery(null);
        assertThat(obs.snapshot().discoveryCounts().get(DiscoverySource.UNKNOWN)).isEqualTo(2L);
    }

    @Test
    void shouldNotLabelTruncatedHeadWaitAsRedisHeadDue() throws Exception {
        DataSource ds = newStubMySqlDataSource(UUID.randomUUID(), "ORDER_TIMEOUT", "{\"v\":1}", (short) 0, null);
        DeferXProperties props = newProperties();
        props.getWorker().setScanInterval(Duration.ofMillis(80));
        DeferXRedisIndex farFutureHeadRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }

            @Override
            public Long headEpochMillis() {
                // 队头远在 5s 后，超过 scanInterval(80ms)，等待将被兜底扫描周期截断
                return System.currentTimeMillis() + 5_000L;
            }
        };
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), props, new DeferXEventCodec(), farFutureHeadRedis);

        Field runningField = DeferXWorker.class.getDeclaredField("running");
        runningField.setAccessible(true);
        runningField.setBoolean(worker, true);
        Field nextFallbackField = DeferXWorker.class.getDeclaredField("nextDbFallbackNanos");
        nextFallbackField.setAccessible(true);
        nextFallbackField.setLong(worker, System.nanoTime() + Duration.ofMillis(80).toNanos());

        Method waitForNextHead = DeferXWorker.class.getDeclaredMethod("waitForNextHead", int.class);
        waitForNextHead.setAccessible(true);
        Object plan = waitForNextHead.invoke(worker, 0);
        Method headDueBounded = plan.getClass().getDeclaredMethod("headDueBounded");
        headDueBounded.setAccessible(true);
        assertThat((boolean) headDueBounded.invoke(plan))
                .as("headDue > scanInterval 被截断时 headDueBounded 必须为 false")
                .isFalse();

        Method awaitIdle = DeferXWorker.class.getDeclaredMethod("awaitIdle", plan.getClass(), long.class);
        awaitIdle.setAccessible(true);
        awaitIdle.invoke(worker, plan, 0L);

        Field pendingField = DeferXWorker.class.getDeclaredField("pendingRedisDiscoverySource");
        pendingField.setAccessible(true);
        assertThat(pendingField.get(worker))
                .as("被兜底周期截断醒来后绝不得误标为 REDIS_HEAD_DUE")
                .isEqualTo(DiscoverySource.UNKNOWN);
    }

    @Test
    void shouldClearStaleRedisHeadDueOnFallbackHitAndNotifyBeforeFallbackRedisPop() throws Exception {
        UUID dueId = UUID.randomUUID();
        List<String> beforeDiscoverSources = new CopyOnWriteArrayList<>();
        AtomicBoolean returnDueFromDb = new AtomicBoolean(true);
        DataSource ds = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> (Connection) Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[]{Connection.class},
                            (cp, cm, ca) -> switch (cm.getName()) {
                                case "createStatement" -> newStatementProxy();
                                case "prepareStatement" -> (PreparedStatement) Proxy.newProxyInstance(
                                        PreparedStatement.class.getClassLoader(),
                                        new Class<?>[]{PreparedStatement.class},
                                        (pp, pm, pa) -> switch (pm.getName()) {
                                            case "executeQuery" -> returnDueFromDb.get()
                                                    ? singleDueIdResultSet(dueId)
                                                    : emptyResultSet();
                                            case "close" -> null;
                                            case "isClosed" -> false;
                                            default -> defaultReturn(pm.getReturnType());
                                        });
                                case "getAutoCommit" -> true;
                                case "isClosed" -> false;
                                case "close", "commit", "rollback", "setAutoCommit" -> null;
                                default -> defaultReturn(cm.getReturnType());
                            });
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        DeferXRedisIndex noopRedis = new DeferXRedisIndex() {
            @Override
            public void enqueue(UUID taskId, long executeAtEpochMillis) {
            }

            @Override
            public List<UUID> popDue(long cutoffEpochMillis, int batch) {
                return List.of();
            }

            @Override
            public void remove(UUID taskId) {
            }
        };
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), newProperties(), new DeferXEventCodec(), noopRedis);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeDiscover(String source, int reserved) {
                beforeDiscoverSources.add(source);
            }
        });

        Field pendingField = DeferXWorker.class.getDeclaredField("pendingRedisDiscoverySource");
        pendingField.setAccessible(true);
        Field nextFallbackField = DeferXWorker.class.getDeclaredField("nextDbFallbackNanos");
        nextFallbackField.setAccessible(true);
        Method discoverDue = DeferXWorker.class.getDeclaredMethod("discoverDue", int.class, int.class);
        discoverDue.setAccessible(true);

        // 1. 周期 db-fallback 命中非空 -> 清除陈旧 REDIS_HEAD_DUE 为 UNKNOWN
        pendingField.set(worker, DiscoverySource.REDIS_HEAD_DUE);
        nextFallbackField.setLong(worker, System.nanoTime() - 1L);
        discoverDue.invoke(worker, 1, 1);
        assertThat(pendingField.get(worker))
                .as("周期 db-fallback 命中非空必须清除陈旧 REDIS_HEAD_DUE")
                .isEqualTo(DiscoverySource.UNKNOWN);

        // 2. 周期 db-fallback 命中非空 -> 保留并发写入的 REDIS_WAKE_OR_RECHECK
        pendingField.set(worker, DiscoverySource.REDIS_WAKE_OR_RECHECK);
        nextFallbackField.setLong(worker, System.nanoTime() - 1L);
        discoverDue.invoke(worker, 1, 1);
        assertThat(pendingField.get(worker))
                .as("周期 db-fallback 命中非空必须保留并发 REDIS_WAKE_OR_RECHECK")
                .isEqualTo(DiscoverySource.REDIS_WAKE_OR_RECHECK);

        // 3. 周期 db-fallback 查空转入 popFromRedis 前补调 onBeforeDiscover("redis", reserved)
        beforeDiscoverSources.clear();
        returnDueFromDb.set(false);
        nextFallbackField.setLong(worker, System.nanoTime() - 1L);
        discoverDue.invoke(worker, 1, 1);
        assertThat(beforeDiscoverSources).containsExactly("db-fallback", "redis");
    }

    private static ResultSet singleDueIdResultSet(UUID id) {
        AtomicBoolean moved = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> moved.compareAndSet(false, true);
                    case "getBytes" -> uuidToBytes(id);
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    @Test
    void shouldAggregateListenerOnlyAfterExitAndIgnoreNullDurationOnSkippedHandoff() {
        WorkerObservability obs = new WorkerObservability();
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();

        obs.recordHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_DECODE_FAILED, null));
        obs.recordHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_OWNERSHIP_LOST, null));
        obs.recordHandoff(new HandoffEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, HandoffOutcome.SKIPPED_SHUTDOWN, null));

        // 模拟领取阶段事件（无监听退出事件）
        obs.recordClaim(new ClaimStageEvent(
                taskId, token, "ORDER_TIMEOUT", DiscoverySource.DB, 100L, 20L,
                DbOutcomeKind.COMMITTED, 500L, Instant.parse("2026-12-24T00:00:00Z"),
                Instant.parse("2026-12-24T00:00:01Z"), 1000L, null));

        WorkerObservability.Snapshot beforeExit = obs.snapshot();
        assertThat(beforeExit.claimCounts().get(
                new WorkerObservability.ClaimCounterKey(
                        "ORDER_TIMEOUT", DiscoverySource.DB, DbOutcomeKind.COMMITTED)))
                .isEqualTo(1L);
        assertThat(beforeExit.listenerDurationStats().count())
                .as("监听尚未退出时不得生成任何完成样本")
                .isZero();
        assertThat(beforeExit.listenerCounts()).isEmpty();

        // 监听实际退出后才累计
        obs.recordListener(new ListenerEvent(
                taskId, token, "ORDER_TIMEOUT", 1, 3, ListenerOutcome.SUCCESS, 12_000_000L));
        obs.recordListener(new ListenerEvent(
                taskId, token, "ORDER_TIMEOUT", 2, 3, ListenerOutcome.EXCEPTION, 28_000_000L));

        WorkerObservability.Snapshot afterExit = obs.snapshot();
        assertThat(afterExit.listenerDurationStats().count()).isEqualTo(2L);
        assertThat(afterExit.listenerDurationStats().minNanos()).isEqualTo(12_000_000L);
        assertThat(afterExit.listenerDurationStats().maxNanos()).isEqualTo(28_000_000L);
        assertThat(afterExit.listenerDurationStats().totalNanos()).isEqualTo(40_000_000L);
    }

    @Test
    void shouldIsolateObserverAndObservabilityExceptionsOnNewCallbacks() throws Exception {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        DataSource ds = newStubMySqlDataSource(taskId, "UNKNOWN_EVENT", "{\"v\":1}", (short) 1, token);
        DeferXWorker worker = new DeferXWorker(
                newResources(ds), new DeferXEventRegistry(), newProperties(), new DeferXEventCodec(), null);
        worker.setDiagnosticObserver(new WorkerDiagnostics.WorkerDiagnosticObserver() {
            @Override
            public void onBeforeHandoff(UUID id, UUID tok, String type) {
                throw new RuntimeException("onBeforeHandoff boom");
            }

            @Override
            public void onClaimStage(ClaimStageEvent event) {
                throw new RuntimeException("onClaimStage boom");
            }

            @Override
            public void onHandoff(HandoffEvent event) {
                throw new RuntimeException("onHandoff boom");
            }

            @Override
            public void onWriteback(WritebackEvent event) {
                throw new RuntimeException("onWriteback boom");
            }
        });

        Class<?> claimedType = claimedTaskType();
        Constructor<?> legacyCtor = claimedType.getDeclaredConstructor(
                UUID.class, UUID.class, String.class, String.class, String.class, int.class, int.class);
        legacyCtor.setAccessible(true);
        Object claimed = legacyCtor.newInstance(taskId, token, "UNKNOWN_EVENT", "{\"v\":1}", null, 1, 5);
        Method executeClaimed = DeferXWorker.class.getDeclaredMethod("executeClaimed", claimedType);
        executeClaimed.setAccessible(true);
        executeClaimed.invoke(worker, claimed);

        // 回调抛异常绝不阻止低基数聚合与槽位安全退出
        assertThat(worker.observabilitySnapshot().handoffCounts().get(
                new WorkerObservability.HandoffCounterKey("UNKNOWN_EVENT", HandoffOutcome.SKIPPED_ROUTE_MISSING)))
                .isEqualTo(1L);
        Field inFlight = DeferXWorker.class.getDeclaredField("inFlight");
        inFlight.setAccessible(true);
        assertThat((java.util.Map<?, ?>) inFlight.get(worker)).isEmpty();
    }

    private static Class<?> claimedTaskType() {
        for (Class<?> nested : DeferXWorker.class.getDeclaredClasses()) {
            if ("ClaimedTask".equals(nested.getSimpleName())) {
                return nested;
            }
        }
        throw new IllegalStateException("找不到 ClaimedTask");
    }

    private static DeferXProperties newProperties() {
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setEnabled(true);
        props.getWorker().setConcurrency(1);
        props.getWorker().setScanInterval(Duration.ofSeconds(1));
        props.getWorker().setRecoveryInterval(Duration.ofSeconds(1));
        props.getWorker().setShutdownTimeout(Duration.ofSeconds(1));
        props.getExecution().setLeaseDuration(Duration.ofSeconds(5));
        props.getExecution().setRenewInterval(Duration.ofSeconds(2));
        props.getExecution().setMaxDuration(Duration.ofSeconds(10));
        return props;
    }

    private static DeferXJdbcResources newResources(DataSource ds) {
        PlatformTransactionManager tm = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
        return new DeferXJdbcResources("stubDs", ds, ds, "stubTm", tm, DeferXDatabaseDialect.MYSQL);
    }

    private static DataSource newStubMySqlDataSource(
            UUID taskId, String eventType, String payload, short status, UUID claimToken) {
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy();
                    case "prepareStatement" -> newPreparedStatementProxy(
                            String.valueOf(a[0]), taskId, eventType, payload, status, claimToken);
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Statement newStatementProxy() {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        if (sql.contains("UTC_TIMESTAMP")) {
                            yield singleNowResultSet();
                        }
                        yield emptyResultSet();
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static PreparedStatement newPreparedStatementProxy(
            String sql, UUID taskId, String eventType, String payload, short status, UUID claimToken) {
        String upper = sql.toUpperCase(Locale.ROOT);
        AtomicBoolean returned = new AtomicBoolean(false);
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        if (upper.contains("FOR UPDATE")) {
                            yield lockedRowResultSet(taskId, eventType, payload, status, claimToken, returned);
                        }
                        yield emptyResultSet();
                    }
                    case "executeUpdate" -> 1;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet singleNowResultSet() {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> !moved[0] && (moved[0] = true);
                    case "getString" -> NOW_LITERAL;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet lockedRowResultSet(
            UUID taskId, String eventType, String payload, short status, UUID claimToken, AtomicBoolean returned) {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> returned.compareAndSet(false, true);
                    case "getBytes" -> switch (String.valueOf(a[0])) {
                        case "id" -> uuidToBytes(taskId);
                        case "event_type" -> eventType.getBytes(StandardCharsets.UTF_8);
                        case "claim_token" -> claimToken == null ? null : uuidToBytes(claimToken);
                        default -> null;
                    };
                    case "getString" -> switch (String.valueOf(a[0])) {
                        case "payload" -> payload;
                        case "scheduled_at" -> PAST_LITERAL;
                        case "execute_at" -> PAST_LITERAL;
                        case "lease_until" -> FUTURE_LITERAL;
                        default -> null;
                    };
                    case "getShort" -> status;
                    case "getInt" -> "attempts".equals(String.valueOf(a[0])) ? 1 : 5;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == short.class) return (short) 0;
        if (type == byte.class) return (byte) 0;
        if (type == double.class) return 0.0d;
        if (type == float.class) return 0.0f;
        if (type == char.class) return '\0';
        return null;
    }
}
