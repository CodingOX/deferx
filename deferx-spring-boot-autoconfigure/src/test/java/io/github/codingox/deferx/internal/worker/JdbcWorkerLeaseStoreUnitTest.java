package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXDbTimeouts;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ClaimedRow;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.ReadIdsResult;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RetryWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.StoreTxResult;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.SuccessWrite;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.TerminalFailureWrite;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link JdbcWorkerLeaseStore} 与 JDBC 事务分类定向单测：
 * 验证真实事务异常四分类、只读查询失败诊断、锁后 DB 时间裁决、超时解析与隔离。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class JdbcWorkerLeaseStoreUnitTest {

    private static final String NOW_LITERAL = "2026-12-28T00:00:10.000000";
    private static final String PAST_LITERAL = "2020-01-01T00:00:00.000000";
    private static final String FUTURE_LITERAL = "2026-12-28T00:00:40.000000";

    @Test
    void shouldParsePostgresTimeoutDurationsToMillis() {
        assertThat(DeferXDbTimeouts.parsePgDurationMillis(null)).isZero();
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("")).isZero();
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("0")).isZero();
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("off")).isZero();
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("5s")).isEqualTo(5_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("5000ms")).isEqualTo(5_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("1min")).isEqualTo(60_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("2h")).isEqualTo(7_200_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("1d")).isEqualTo(86_400_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("500us")).isEqualTo(1L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("2500")).isEqualTo(2_500L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("5 s")).isEqualTo(5_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("1min 30s")).isEqualTo(90_000L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("1h 2min 500ms")).isEqualTo(3_720_500L);
        assertThat(DeferXDbTimeouts.parsePgDurationMillis("1min 500us")).isEqualTo(60_001L);
        assertThatThrownBy(() -> DeferXDbTimeouts.parsePgDurationMillis("1x"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DeferXDbTimeouts.parsePgDurationMillis("1min abc"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void shouldIsolateQueryDbNowTimeoutBetweenUserAndWorkerPaths() {
        List<Integer> capturedTimeouts = new CopyOnWriteArrayList<>();
        Statement stmt = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "setQueryTimeout" -> {
                        capturedTimeouts.add((Integer) a[0]);
                        yield null;
                    }
                    case "executeQuery" -> singleNowResultSet(NOW_LITERAL);
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> stmt;
                    case "getAutoCommit" -> true;
                    case "isClosed" -> false;
                    case "close", "commit", "rollback", "setAutoCommit" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
        DataSource ds = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "toString" -> "TimeoutCheckStubDs";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        DeferXTaskRepository repo = new DeferXTaskRepository(newResources(ds));

        repo.queryDbNow();
        assertThat(capturedTimeouts)
                .as("用户/清理路径 queryDbNow 不得调用 stmt.setQueryTimeout")
                .isEmpty();

        repo.queryWorkerDbNow();
        assertThat(capturedTimeouts)
                .as("Worker 路径 queryWorkerDbNow 必须调用 stmt.setQueryTimeout(10)")
                .containsExactly(10);
    }

    @Test
    void shouldClassifyReadOnlyCommitUnknownIllegalTxStateAndLazyConnectionFailure() {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();

        // 1. 只读 EXPLICIT_REFUSAL + commit 抛 TransactionSystemException -> COMMIT_UNKNOWN & writeStarted=false
        DataSource emptyDs = newStubMySqlDataSource(List::of, () -> null, () -> true, NOW_LITERAL);
        JdbcWorkerLeaseStore readOnlyUnknownStore = newStore(emptyDs, commitFailingTxManager(() -> {
            throw new TransactionSystemException("readonly commit ack lost");
        }));
        StoreTxResult<ClaimedRow> readOnlyRes = readOnlyUnknownStore.claim(
                taskId, token, Duration.ofSeconds(30), Duration.ofMinutes(5));
        assertThat(readOnlyRes.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(readOnlyRes.dbCall().writeStarted()).isFalse();
        assertThat(readOnlyRes.committedAtNanos()).isNull();

        // 2. getTransaction 抛 IllegalTransactionStateException -> DB_LOCK_OR_SQL_FAILED & writeStarted=false
        PlatformTransactionManager illegalStateTm = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                throw new IllegalTransactionStateException("simulated invalid tx state");
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
        StoreTxResult<ClaimedRow> illegalRes = newStore(emptyDs, illegalStateTm)
                .claim(taskId, token, Duration.ofSeconds(30), Duration.ofMinutes(5));
        assertThat(illegalRes.outcome()).isEqualTo(DbOutcomeKind.DB_LOCK_OR_SQL_FAILED);
        assertThat(illegalRes.dbCall().writeStarted()).isFalse();

        // 3. IN_TRANSACTION 写前抛 CannotGetJdbcConnectionException -> CONNECTION_ACQUISITION_FAILED & writeStarted=false
        DataSource directConnFailDs = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> throw new CannotGetJdbcConnectionException("lazy pool exhausted");
                    case "toString" -> "LazyFailDs";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        StoreTxResult<ClaimedRow> lazyFailRes = newStore(directConnFailDs, commitFailingTxManager(() -> {}))
                .claim(taskId, token, Duration.ofSeconds(30), Duration.ofMinutes(5));
        assertThat(lazyFailRes.outcome()).isEqualTo(DbOutcomeKind.CONNECTION_ACQUISITION_FAILED);
        assertThat(lazyFailRes.dbCall().writeStarted()).isFalse();
    }

    @Test
    void shouldClassifyCommitUnknownAndUnexpectedRollbackDistinctly() {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        DataSource ds = newStubMySqlDataSource(
                () -> List.of(taskId),
                () -> new StubTaskRow(taskId, "TEST_UNIT", "{\"value\":\"ok\"}", (short) 0,
                        PAST_LITERAL, 0, 5, null, FUTURE_LITERAL),
                () -> true,
                NOW_LITERAL
        );

        StoreTxResult<ClaimedRow> unknownRes = newStore(ds, commitFailingTxManager(() -> {
            throw new TransactionSystemException("simulated commit packet loss");
        })).claim(taskId, token, Duration.ofSeconds(30), Duration.ofMinutes(5));
        assertThat(unknownRes.dbCall().operation()).isEqualTo(DbOperation.CLAIM);
        assertThat(unknownRes.outcome()).isEqualTo(DbOutcomeKind.COMMIT_UNKNOWN);
        assertThat(unknownRes.dbCall().writeStarted()).isTrue();
        assertThat(unknownRes.committedAtNanos()).isNull();

        StoreTxResult<ClaimedRow> rollbackRes = newStore(ds, commitFailingTxManager(() -> {
            throw new UnexpectedRollbackException("simulated rollback on commit");
        })).claim(taskId, token, Duration.ofSeconds(30), Duration.ofMinutes(5));
        assertThat(rollbackRes.dbCall().operation()).isEqualTo(DbOperation.CLAIM);
        assertThat(rollbackRes.outcome()).isEqualTo(DbOutcomeKind.DB_LOCK_OR_SQL_FAILED);
        assertThat(rollbackRes.dbCall().writeStarted()).isTrue();
    }

    @Test
    void shouldComputeRetryExecuteAtFromPostLockDbNowAndRecordCommittedAtNanos() {
        UUID taskId = UUID.randomUUID();
        UUID token = UUID.randomUUID();
        DataSource ds = newStubMySqlDataSource(
                List::of,
                () -> new StubTaskRow(taskId, "TEST_UNIT", "{\"value\":\"ok\"}", (short) 1,
                        PAST_LITERAL, 1, 5, token, FUTURE_LITERAL),
                () -> true,
                NOW_LITERAL
        );
        JdbcWorkerLeaseStore store = newStore(ds, commitFailingTxManager(() -> {}));

        StoreTxResult<RetryWrite> result = store.scheduleRetry(
                taskId, token, Duration.ofSeconds(10), "LISTENER:Boom");

        assertThat(result.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(result.committedAtNanos()).isNotNull();
        assertThat(result.dbCall().dbNowAfterLock()).isEqualTo(Instant.parse("2026-12-28T00:00:10Z"));
        assertThat(result.value()).isNotNull();
        assertThat(result.value().executeAt())
                .as("重试 executeAt 必须基于锁后重采的 dbNow + backoff 计算")
                .isEqualTo(Instant.parse("2026-12-28T00:00:20Z"));
    }

    @Test
    void shouldEnforcePostLockOwnershipAndStrictLeaseExpiryAcrossAllFourWriteOperations() {
        UUID taskId = UUID.randomUUID();
        UUID currentToken = UUID.randomUUID();
        UUID staleToken = UUID.randomUUID();

        // 1. 行不存在：四条写路径全部拒绝且不得触发写更新
        JdbcWorkerLeaseStore missingStore = newStore(
                newStubMySqlDataSource(List::of, () -> null, () -> true, NOW_LITERAL),
                commitFailingTxManager(() -> {}));
        assertRefusedWithoutWrite(missingStore.renewLease(taskId, currentToken, Duration.ofSeconds(10)), "row-missing");
        assertRefusedWithoutWrite(missingStore.completeSuccess(taskId, currentToken), "row-missing");
        assertRefusedWithoutWrite(missingStore.scheduleRetry(taskId, currentToken, Duration.ofSeconds(5), "LISTENER:E"), "row-missing");
        assertRefusedWithoutWrite(missingStore.markTerminalFailed(taskId, currentToken, "LISTENER:E"), "row-missing");

        // 2. 状态非 PROCESSING：renew 细分 status-not-processing，其余三条保持 ownership-lost
        JdbcWorkerLeaseStore nonProcessingStore = newStore(
                newStubMySqlDataSource(List::of,
                        () -> new StubTaskRow(taskId, "TEST_UNIT", "{}", DeferXTaskRepository.STATUS_PENDING,
                                PAST_LITERAL, 1, 3, currentToken, FUTURE_LITERAL),
                        () -> true, NOW_LITERAL),
                commitFailingTxManager(() -> {}));
        assertRefusedWithoutWrite(nonProcessingStore.renewLease(taskId, currentToken, Duration.ofSeconds(10)), "status-not-processing");
        assertRefusedWithoutWrite(nonProcessingStore.completeSuccess(taskId, currentToken), "ownership-lost");
        assertRefusedWithoutWrite(nonProcessingStore.scheduleRetry(taskId, currentToken, Duration.ofSeconds(5), "LISTENER:E"), "ownership-lost");
        assertRefusedWithoutWrite(nonProcessingStore.markTerminalFailed(taskId, currentToken, "LISTENER:E"), "ownership-lost");

        // 3. 领取标识失配（旧 token）：renew 细分 token-mismatch，其余三条保持 ownership-lost
        JdbcWorkerLeaseStore staleTokenStore = newStore(
                newStubMySqlDataSource(List::of,
                        () -> new StubTaskRow(taskId, "TEST_UNIT", "{}", DeferXTaskRepository.STATUS_PROCESSING,
                                PAST_LITERAL, 1, 3, currentToken, FUTURE_LITERAL),
                        () -> true, NOW_LITERAL),
                commitFailingTxManager(() -> {}));
        assertRefusedWithoutWrite(staleTokenStore.renewLease(taskId, staleToken, Duration.ofSeconds(10)), "token-mismatch");
        assertRefusedWithoutWrite(staleTokenStore.completeSuccess(taskId, staleToken), "ownership-lost");
        assertRefusedWithoutWrite(staleTokenStore.scheduleRetry(taskId, staleToken, Duration.ofSeconds(5), "LISTENER:E"), "ownership-lost");
        assertRefusedWithoutWrite(staleTokenStore.markTerminalFailed(taskId, staleToken, "LISTENER:E"), "ownership-lost");

        // 4. 租约等于 DB 当前时间（lease_until == dbNow，ADR-0012 严格大于才有效，等于即到期）
        JdbcWorkerLeaseStore equalExpiryStore = newStore(
                newStubMySqlDataSource(List::of,
                        () -> new StubTaskRow(taskId, "TEST_UNIT", "{}", DeferXTaskRepository.STATUS_PROCESSING,
                                PAST_LITERAL, 1, 3, currentToken, NOW_LITERAL),
                        () -> true, NOW_LITERAL),
                commitFailingTxManager(() -> {}));
        assertRefusedWithoutWrite(equalExpiryStore.renewLease(taskId, currentToken, Duration.ofSeconds(10)), "lease-expired");
        assertRefusedWithoutWrite(equalExpiryStore.completeSuccess(taskId, currentToken), "ownership-lost");
        assertRefusedWithoutWrite(equalExpiryStore.scheduleRetry(taskId, currentToken, Duration.ofSeconds(5), "LISTENER:E"), "ownership-lost");
        assertRefusedWithoutWrite(equalExpiryStore.markTerminalFailed(taskId, currentToken, "LISTENER:E"), "ownership-lost");

        // 5. 有效租约（lease_until > dbNow）：四条写路径均可正常提交并记录锁后 dbNow
        JdbcWorkerLeaseStore validStore = newStore(
                newStubMySqlDataSource(List::of,
                        () -> new StubTaskRow(taskId, "TEST_UNIT", "{}", DeferXTaskRepository.STATUS_PROCESSING,
                                PAST_LITERAL, 1, 3, currentToken, FUTURE_LITERAL),
                        () -> true, NOW_LITERAL),
                commitFailingTxManager(() -> {}));
        StoreTxResult<Boolean> renewOk = validStore.renewLease(taskId, currentToken, Duration.ofSeconds(10));
        assertThat(renewOk.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(renewOk.value()).isTrue();
        StoreTxResult<SuccessWrite> successOk = validStore.completeSuccess(taskId, currentToken);
        assertThat(successOk.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(successOk.value().finishedAt()).isEqualTo(Instant.parse("2026-12-28T00:00:10Z"));
        StoreTxResult<RetryWrite> retryOk = validStore.scheduleRetry(taskId, currentToken, Duration.ofSeconds(5), "LISTENER:E");
        assertThat(retryOk.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(retryOk.value().executeAt()).isEqualTo(Instant.parse("2026-12-28T00:00:15Z"));
        StoreTxResult<TerminalFailureWrite> failedOk = validStore.markTerminalFailed(taskId, currentToken, "LISTENER:E");
        assertThat(failedOk.outcome()).isEqualTo(DbOutcomeKind.COMMITTED);
        assertThat(failedOk.value().finishedAt()).isEqualTo(Instant.parse("2026-12-28T00:00:10Z"));
    }

    private static void assertRefusedWithoutWrite(StoreTxResult<?> result, String expectedDetail) {
        assertThat(result.outcome()).isEqualTo(DbOutcomeKind.EXPLICIT_REFUSAL);
        assertThat(result.detail()).isEqualTo(expectedDetail);
        assertThat(result.dbCall().writeStarted()).isFalse();
    }

    @Test
    void shouldReturnDiagnosticFactAndOriginalExceptionOnReadOnlyQueryFailure() {
        DataSource connFailDs = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> throw new CannotGetJdbcConnectionException("pool exhausted");
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        JdbcWorkerLeaseStore store = newStore(connFailDs, commitFailingTxManager(() -> {}));

        ReadIdsResult dueResult = store.listDueTaskIds(10);
        assertThat(dueResult.dbCall().operation()).isEqualTo(DbOperation.DISCOVER_DUE);
        assertThat(dueResult.dbCall().outcome()).isEqualTo(DbOutcomeKind.CONNECTION_ACQUISITION_FAILED);
        assertThat(dueResult.failure()).isInstanceOf(CannotGetJdbcConnectionException.class);
        assertThat(dueResult.ids()).isEmpty();
    }

    @Test
    void shouldOnlyReturnFailedRowsInFindTerminalFailedById() {
        List<String> capturedSql = new CopyOnWriteArrayList<>();
        DataSource ds = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> (Connection) Proxy.newProxyInstance(
                            Connection.class.getClassLoader(),
                            new Class<?>[]{Connection.class},
                            (cp, cm, ca) -> switch (cm.getName()) {
                                case "prepareStatement" -> {
                                    capturedSql.add(String.valueOf(ca[0]));
                                    yield (PreparedStatement) Proxy.newProxyInstance(
                                            PreparedStatement.class.getClassLoader(),
                                            new Class<?>[]{PreparedStatement.class},
                                            (pp, pm, pa) -> switch (pm.getName()) {
                                                case "executeQuery" -> emptyResultSet();
                                                case "close" -> null;
                                                case "isClosed" -> false;
                                                default -> defaultReturn(pm.getReturnType());
                                            });
                                }
                                case "getAutoCommit" -> true;
                                case "isClosed" -> false;
                                case "close", "commit", "rollback", "setAutoCommit" -> null;
                                default -> defaultReturn(cm.getReturnType());
                            });
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
        DeferXTaskRepository repo = new DeferXTaskRepository(
                new DeferXJdbcResources("stubDs", ds, ds, "stubTm",
                        commitFailingTxManager(() -> {}), DeferXDatabaseDialect.MYSQL));

        for (short nonFailedStatus : new short[]{0, 1, 2, 3}) {
            assertThat(repo.findTerminalFailedById(UUID.randomUUID()))
                    .as("status=%s 的任务不得被 findTerminalFailedById 返回", nonFailedStatus)
                    .isEmpty();
        }
        assertThat(capturedSql).allSatisfy(sql -> {
            assertThat(sql).contains("`status` = 4");
            assertThat(sql).doesNotContain("payload").doesNotContain("business_key").doesNotContain("remark");
        });
    }

    private static JdbcWorkerLeaseStore newStore(DataSource ds, PlatformTransactionManager tm) {
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stubDs", ds, ds, "stubTm", tm, DeferXDatabaseDialect.MYSQL);
        return new JdbcWorkerLeaseStore(resources, new DeferXTaskRepository(resources));
    }

    private static DeferXJdbcResources newResources(DataSource ds) {
        return new DeferXJdbcResources(
                "stubDs", ds, ds, "stubTm", new DataSourceTransactionManager(ds), DeferXDatabaseDialect.MYSQL);
    }

    private static PlatformTransactionManager commitFailingTxManager(Runnable commitAction) {
        return new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
                commitAction.run();
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
    }

    @FunctionalInterface
    private interface SqlSupplier<T> {
        T get() throws SQLException;
    }

    private record StubTaskRow(
            UUID id,
            String eventType,
            String payload,
            short status,
            String executeAt,
            int attempts,
            int maxAttempts,
            UUID claimToken,
            String leaseUntil) {
    }

    private static DataSource newStubMySqlDataSource(
            SqlSupplier<List<UUID>> dueIds,
            SqlSupplier<StubTaskRow> lockedRow,
            SqlSupplier<Boolean> updateSuccess,
            String nowLiteral) {
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "createStatement" -> newStatementProxy(nowLiteral);
                    case "prepareStatement" -> newPreparedStatementProxy(String.valueOf(a[0]), dueIds, lockedRow, updateSuccess);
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
                    case "toString" -> "JdbcLeaseStoreStubDs";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static Statement newStatementProxy(String nowLiteral) {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        yield sql.contains("INNODB_LOCK_WAIT_TIMEOUT")
                                ? singleLongResultSet(50L)
                                : singleNowResultSet(nowLiteral);
                    }
                    case "execute" -> false;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static PreparedStatement newPreparedStatementProxy(
            String sql,
            SqlSupplier<List<UUID>> dueIds,
            SqlSupplier<StubTaskRow> lockedRow,
            SqlSupplier<Boolean> updateSuccess) {
        String upper = sql.toUpperCase(Locale.ROOT);
        return (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        if (upper.contains("FOR UPDATE")) {
                            StubTaskRow row = lockedRow.get();
                            yield row == null ? emptyResultSet() : lockedRowResultSet(row);
                        }
                        yield dueIdsResultSet(dueIds.get());
                    }
                    case "executeUpdate" -> updateSuccess.get() ? 1 : 0;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet singleNowResultSet(String nowLiteral) {
        AtomicBoolean moved = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> moved.compareAndSet(false, true);
                    case "getString" -> nowLiteral;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet singleLongResultSet(long value) {
        AtomicBoolean moved = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> moved.compareAndSet(false, true);
                    case "getLong" -> value;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet dueIdsResultSet(List<UUID> ids) {
        int[] index = {-1};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> ++index[0] < ids.size();
                    case "getBytes" -> uuidToBytes(ids.get(index[0]));
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet lockedRowResultSet(StubTaskRow row) {
        AtomicBoolean moved = new AtomicBoolean(false);
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> moved.compareAndSet(false, true);
                    case "getBytes" -> switch (String.valueOf(a[0])) {
                        case "id" -> uuidToBytes(row.id());
                        case "event_type" -> row.eventType().getBytes(StandardCharsets.UTF_8);
                        case "claim_token" -> row.claimToken() == null ? null : uuidToBytes(row.claimToken());
                        default -> null;
                    };
                    case "getString" -> switch (String.valueOf(a[0])) {
                        case "payload" -> row.payload();
                        case "business_key" -> null;
                        case "scheduled_at", "execute_at" -> row.executeAt();
                        case "lease_until", "execution_deadline" -> row.leaseUntil();
                        default -> null;
                    };
                    case "getShort" -> row.status();
                    case "getInt" -> "attempts".equals(a[0]) ? row.attempts() : row.maxAttempts();
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                });
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive() || type == void.class) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == short.class) {
            return (short) 0;
        }
        return 0;
    }
}
