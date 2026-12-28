package io.github.codingox.deferx.internal.jdbc;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.DeferXSnapshot;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * {@code deferx_task} 双库持久化唯一访问入口（创建、到期候选、领取、续租、过期恢复、失败重试与成功回写、终态回写与清理）。
 *
 * <p>通过 {@link DataSourceUtils} 获取与释放连接，确保自动加入当前 Spring 同数据源本地事务；
 * 数据库方言差异（UUID/Instant 读写绑定、DB 时间查询、会话/事务超时控制、活跃唯一键冲突处理与具名方言 SQL）
 * 统一委托给包私有 {@link DeferXTaskDialect}。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXTaskRepository {

    public static final short STATUS_PENDING = 0;
    public static final short STATUS_PROCESSING = 1;
    public static final short STATUS_SUCCESS = 2;
    public static final short STATUS_CANCELLED = 3;
    public static final short STATUS_FAILED = 4;

    private final DataSource dataSource;
    private final DeferXDbTimeouts dbTimeouts;
    private final DeferXTaskDialect taskDialect;
    private final TransactionTemplate cleanupTxTemplate;

    public DeferXTaskRepository(DeferXJdbcResources resources) {
        this(resources, DeferXDbTimeouts.defaults());
    }

    public DeferXTaskRepository(DeferXJdbcResources resources, DeferXDbTimeouts dbTimeouts) {
        // 统一使用事务管理器绑定的 DataSource 引用，确保与 TransactionSynchronizationManager 资源键一致
        this.dataSource = resources.transactionDataSource();
        this.dbTimeouts = dbTimeouts != null ? dbTimeouts : DeferXDbTimeouts.defaults();
        this.taskDialect = DeferXTaskDialect.forDialect(resources.dialect(), this.dbTimeouts.sqlTimeoutMillis());
        PlatformTransactionManager txManager = resources.transactionManager();
        if (txManager != null) {
            TransactionTemplate cleanupTx = new TransactionTemplate(txManager);
            cleanupTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            cleanupTx.setTimeout(this.dbTimeouts.txTimeoutSeconds());
            this.cleanupTxTemplate = cleanupTx;
        } else {
            this.cleanupTxTemplate = null;
        }
    }

    public DeferXDbTimeouts dbTimeouts() {
        return dbTimeouts;
    }

    /**
     * 非锁定查询（发现到期/过期候选）的只读时限快照。
     */
    public DeferXDbTimeouts.DbTimeoutSnapshot readOnlyQueryTimeoutSnapshot() {
        DeferXDbTimeouts.ConnectionTimeoutInfo connInfo = DeferXDbTimeouts.inspectConnectionTimeout(dataSource);
        return new DeferXDbTimeouts.DbTimeoutSnapshot(
                connInfo.timeoutMillis(),
                connInfo.source(),
                -1L,
                "not-applicable(non-locking-read)",
                dbTimeouts.sqlTimeoutMillis(),
                taskDialect.readOnlySqlTimeoutSource()
        );
    }

    /**
     * 在当前 Worker 短事务绑定连接上应用双库有限锁等待与 SQL 超时。
     *
     * <p>PostgreSQL 使用事务级 {@code set_config(..., true)}，随事务结束自动失效；
     * MySQL 仅当当前会话值未设置或比目标更宽松时收紧 {@code innodb_lock_wait_timeout}，
     * 并在 {@link TxTimeoutScope#close()} 中（回滚之前）恢复原会话值。</p>
     */
    public TxTimeoutScope applyWorkerTxTimeouts() {
        DeferXDbTimeouts.ConnectionTimeoutInfo connInfo = DeferXDbTimeouts.inspectConnectionTimeout(dataSource);
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            return taskDialect.applyWorkerTxTimeouts(
                    dataSource, conn, dbTimeouts, connInfo, this::applyWorkerQueryTimeout);
        } catch (SQLException ex) {
            DataSourceUtils.releaseConnection(conn, dataSource);
            throw new IllegalStateException("设置 Worker 事务数据库时限失败: " + ex.getMessage(), ex);
        } catch (RuntimeException ex) {
            DataSourceUtils.releaseConnection(conn, dataSource);
            throw ex;
        }
    }

    private void applyWorkerQueryTimeout(Statement stmt) throws SQLException {
        stmt.setQueryTimeout(dbTimeouts.sqlTimeoutSeconds());
        DataSourceUtils.applyTransactionTimeout(stmt, dataSource);
    }

    /**
     * 用户调度路径仅继承当前 Spring 事务剩余超时（外层 {@code @Transactional(timeout=...)} 或自开有限事务），
     * 不覆盖接入方更紧的限制；无活动事务超时时保持静默。
     */
    private void applyTransactionTimeout(Statement stmt) throws SQLException {
        DataSourceUtils.applyTransactionTimeout(stmt, dataSource);
    }

    /**
     * 事务级数据库时限作用域；MySQL 场景在释放连接前恢复被临时收紧的会话级锁等待超时。
     */
    public static final class TxTimeoutScope implements AutoCloseable {

        private final DataSource dataSource;
        private final Connection connection;
        private final Runnable onCloseQuietly;
        private final DeferXDbTimeouts.DbTimeoutSnapshot snapshot;
        private boolean closed;

        TxTimeoutScope(
                DataSource dataSource,
                Connection connection,
                Runnable onCloseQuietly,
                DeferXDbTimeouts.DbTimeoutSnapshot snapshot) {
            this.dataSource = dataSource;
            this.connection = connection;
            this.onCloseQuietly = onCloseQuietly;
            this.snapshot = snapshot;
        }

        public DeferXDbTimeouts.DbTimeoutSnapshot snapshot() {
            return snapshot;
        }

        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            try {
                if (onCloseQuietly != null) {
                    onCloseQuietly.run();
                }
            } finally {
                DataSourceUtils.releaseConnection(connection, dataSource);
            }
        }
    }

    /**
     * 在当前连接上采样数据库 UTC 毫秒时间（用户路径与清理路径复用，不施加 Worker 查询时限）。
     */
    public Instant queryDbNow() {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            return taskDialect.queryDbNow(conn, this::applyTransactionTimeout);
        } catch (SQLException ex) {
            throw new IllegalStateException("查询数据库 UTC 当前时间失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 在当前连接上采样数据库 UTC 毫秒时间，并施加 Worker 有限查询时限。
     */
    public Instant queryWorkerDbNow() {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            return taskDialect.queryDbNow(conn, this::applyWorkerQueryTimeout);
        } catch (SQLException ex) {
            throw new IllegalStateException("查询数据库 UTC 当前时间失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 插入一条新建的 PENDING 任务行。
     *
     * @return {@code true} 表示写入成功；{@code false} 表示有业务标识且明确命中活跃唯一约束冲突（不抛出异常以保护外层事务）
     */
    public boolean insertPendingTask(
            UUID taskId,
            String eventTypeName,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) {
        if ((businessKey == null) != (activeKey == null)) {
            throw new IllegalArgumentException("businessKey 与 activeKey 必须同时为空或同时非空");
        }
        byte[] eventTypeBytes = eventTypeName.getBytes(StandardCharsets.UTF_8);
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            return taskDialect.insertPendingTask(
                    conn, taskId, eventTypeBytes, businessKey, activeKey,
                    payload, remark, scheduledAt, maxAttempts, dbNow, this::applyTransactionTimeout);
        } catch (SQLException ex) {
            throw new IllegalStateException("写入 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 内部只读最终失败定位查询（不影响公开 {@code DeferXScheduler.find()}；仅查 status=4 且不选 payload/business_key/remark）。
     */
    public Optional<FailedTaskDiagnostic> findTerminalFailedById(UUID taskId) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.findTerminalFailedByIdSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    byte[] eventTypeBytes = rs.getBytes("event_type");
                    String eventType = eventTypeBytes == null
                            ? null : new String(eventTypeBytes, StandardCharsets.UTF_8);
                    return Optional.of(new FailedTaskDiagnostic(
                            taskDialect.readUuid(rs, "id"),
                            eventType,
                            rs.getInt("attempts"),
                            rs.getInt("max_attempts"),
                            taskDialect.readInstant(rs, "finished_at"),
                            rs.getString("last_error")));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询最终失败任务诊断信息失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 按任务 ID 查询活跃快照（仅 PENDING / PROCESSING）。
     */
    public Optional<DeferXSnapshot> findActiveSnapshotById(UUID taskId) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.findActiveByIdSql())) {
                applyTransactionTimeout(ps);
                taskDialect.bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readActiveSnapshot(rs));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询活跃任务快照失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 按事件类型与活跃键查询当前活跃快照（仅 PENDING / PROCESSING）。
     */
    public Optional<DeferXSnapshot> findActiveSnapshotByActiveKey(String eventTypeName, byte[] activeKey) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.findActiveByKeySql())) {
                applyTransactionTimeout(ps);
                ps.setBytes(1, eventTypeName.getBytes(StandardCharsets.UTF_8));
                ps.setBytes(2, activeKey);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readActiveSnapshot(rs));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("按业务标识查询活跃任务快照失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 按事件类型与活跃键定位当前活跃任务 ID（PENDING / PROCESSING），不锁定。
     */
    public Optional<UUID> findActiveIdByActiveKey(String eventTypeName, byte[] activeKey) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.findActiveIdByKeySql())) {
                applyTransactionTimeout(ps);
                ps.setBytes(1, eventTypeName.getBytes(StandardCharsets.UTF_8));
                ps.setBytes(2, activeKey);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(taskDialect.readUuid(rs, 1));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("按业务标识定位活跃任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 非锁定按主键读取任务当前状态与执行时间，供 Redis 索引对账使用，避免持有 DB 行锁等待 Redis 网络 IO。
     */
    public Optional<MutationRow> findMutationRowById(UUID taskId) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.findMutationByIdSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readMutationRow(rs));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询 deferx_task 变更行失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 按主键锁定任务行，供改期/取消在条件更新前读取当前状态。
     */
    public Optional<MutationRow> lockMutationRowById(UUID taskId) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.lockMutationByIdSql())) {
                applyTransactionTimeout(ps);
                taskDialect.bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readMutationRow(rs));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("锁定 deferx_task 变更行失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 将仍为 PENDING 的指定任务取消为终态，释放 active_key 并写入 finished_at。
     */
    public boolean cancelPendingById(UUID taskId, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.cancelPendingSql())) {
                applyTransactionTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                taskDialect.bindInstant(ps, 2, dbNow);
                taskDialect.bindUuid(ps, 3, taskId);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("取消 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 将仍为 PENDING 的任务改期。首次等待同步写 {@code scheduled_at} 与 {@code execute_at}；
     * 退避等待只改 {@code execute_at}。
     */
    public boolean reschedulePendingById(UUID taskId, Instant alignedAt, boolean firstWait, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            String sql = firstWait
                    ? taskDialect.rescheduleFirstWaitSql()
                    : taskDialect.rescheduleBackoffSql();
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                int idx = 1;
                if (firstWait) {
                    taskDialect.bindInstant(ps, idx++, alignedAt);
                }
                taskDialect.bindInstant(ps, idx++, alignedAt);
                taskDialect.bindInstant(ps, idx++, dbNow);
                taskDialect.bindUuid(ps, idx, taskId);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("改期 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 非锁定查询已到期的 PENDING 任务 ID，按 {@code execute_at, id} 排序并限制条数。
     * 在同一连接内完成 DB 采样与候选查询，避免非事务扫描重复借还连接。
     */
    public List<UUID> listDueTaskIds(int limit) {
        if (limit <= 0) {
            return List.of();
        }
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            Instant dbNow = taskDialect.queryDbNow(conn, this::applyWorkerQueryTimeout);
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.listDueSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                ps.setInt(2, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(taskDialect.readUuid(rs, 1));
                    }
                    return ids;
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询到期待执行任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 按主键锁定任务行（须在 Spring 事务内调用，以便 FOR UPDATE 持续到提交）。
     */
    public Optional<LockedTaskRow> lockByIdForUpdate(UUID taskId) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.lockByIdForUpdateSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readLockedRow(rs));
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("锁定 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 将已锁定的 PENDING 行更新为 PROCESSING，写入本轮领取字段。
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markClaimed(
            UUID taskId,
            int newAttempts,
            UUID claimToken,
            Instant dbNow,
            Instant leaseUntil,
            Instant executionDeadline) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markClaimedSql())) {
                applyWorkerQueryTimeout(ps);
                ps.setInt(1, newAttempts);
                taskDialect.bindUuid(ps, 2, claimToken);
                taskDialect.bindInstant(ps, 3, dbNow);
                taskDialect.bindInstant(ps, 4, leaseUntil);
                taskDialect.bindInstant(ps, 5, executionDeadline);
                taskDialect.bindInstant(ps, 6, dbNow);
                taskDialect.bindUuid(ps, 7, taskId);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("领取 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 在仍持有本轮 token 的 PROCESSING 行上写入 SUCCESS，并释放活跃键与领取字段。
     */
    public boolean markSuccess(UUID taskId, UUID claimToken, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markSuccessSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                taskDialect.bindInstant(ps, 2, dbNow);
                taskDialect.bindUuid(ps, 3, taskId);
                taskDialect.bindUuid(ps, 4, claimToken);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("回写 deferx_task 成功终态失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 在仍持有本轮 token 的 PROCESSING 行上延长租约。调用方必须已完成锁后 DB 时间裁决。
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markLeaseRenewed(UUID taskId, UUID claimToken, Instant leaseUntil, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markLeaseRenewedSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, leaseUntil);
                taskDialect.bindInstant(ps, 2, dbNow);
                taskDialect.bindUuid(ps, 3, taskId);
                taskDialect.bindUuid(ps, 4, claimToken);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("续租 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 非锁定列出租约已过期的 PROCESSING 任务 ID。锁后 DB 时间裁决仍由调用方完成。
     */
    public List<UUID> listExpiredProcessingIds(int limit) {
        if (limit <= 0) {
            return List.of();
        }
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            Instant dbNow = taskDialect.queryDbNow(conn, this::applyWorkerQueryTimeout);
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.listExpiredProcessingSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                ps.setInt(2, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(taskDialect.readUuid(rs, 1));
                    }
                    return ids;
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询过期租约任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 将锁后已确认过期的 PROCESSING 行带回 PENDING，不改 attempts，写入脱敏 last_error。
     *
     * <p>WHERE 同时要求 token 未变且 {@code lease_until <= dbNow}，避免旧快照覆盖已续租行。
     * {@code last_error} 须已脱敏并限长；无路由恢复写入 {@code ROUTE:missing}。</p>
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markExpiredRecoveredPending(
            UUID taskId, UUID claimToken, Instant executeAt, String lastError, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markExpiredPendingSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, executeAt);
                if (lastError == null) {
                    ps.setNull(2, Types.VARCHAR);
                } else {
                    ps.setString(2, lastError);
                }
                taskDialect.bindInstant(ps, 3, dbNow);
                taskDialect.bindUuid(ps, 4, taskId);
                taskDialect.bindUuid(ps, 5, claimToken);
                taskDialect.bindInstant(ps, 6, dbNow);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("过期恢复 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 在仍持有本轮 token 的 PROCESSING 行上回写 PENDING 重试，不改 attempts，写入脱敏 last_error。
     *
     * <p>调用方必须已完成锁后 DB 时间裁决（租约仍有效）。{@code last_error} 须已脱敏并限长。</p>
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markRetryPending(
            UUID taskId, UUID claimToken, Instant executeAt, String lastError, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markRetryPendingSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, executeAt);
                ps.setString(2, lastError);
                taskDialect.bindInstant(ps, 3, dbNow);
                taskDialect.bindUuid(ps, 4, taskId);
                taskDialect.bindUuid(ps, 5, claimToken);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("失败重试回写 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 监听失败且额度已耗尽时，将仍持有本轮 token 的 PROCESSING 行写入 FAILED。
     *
     * <p>不要求租约已过期（区别于 {@link #markExpiredFailed}）。{@code last_error} 须已脱敏并限长。
     * 不改 attempts。</p>
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markTerminalFailed(UUID taskId, UUID claimToken, String lastError, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markTerminalFailedSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                ps.setString(2, lastError);
                taskDialect.bindInstant(ps, 3, dbNow);
                taskDialect.bindUuid(ps, 4, taskId);
                taskDialect.bindUuid(ps, 5, claimToken);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("最终失败回写 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 额度耗尽时将锁后已确认过期的 PROCESSING 行写入 FAILED。
     *
     * <p>释放活跃键并写入脱敏 {@code last_error}；不改 attempts。
     * 要求租约已过期（区别于 {@link #markTerminalFailed}）。</p>
     *
     * @return {@code true} 表示更新到 1 行
     */
    public boolean markExpiredFailed(UUID taskId, UUID claimToken, String lastError, Instant dbNow) {
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.markExpiredFailedSql())) {
                applyWorkerQueryTimeout(ps);
                taskDialect.bindInstant(ps, 1, dbNow);
                ps.setString(2, lastError);
                taskDialect.bindInstant(ps, 3, dbNow);
                taskDialect.bindUuid(ps, 4, taskId);
                taskDialect.bindUuid(ps, 5, claimToken);
                taskDialect.bindInstant(ps, 6, dbNow);
                return ps.executeUpdate() == 1;
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("过期失败回写 deferx_task 失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 非锁定列出指定终态且 {@code finished_at < cutoff} 的任务 ID，供清理分批删除。
     *
     * <p>等于 cutoff 的行不会入选；活跃行 {@code finished_at} 为空，比较结果为未知，不会命中。</p>
     */
    public List<UUID> listFinishedIds(short status, Instant cutoff, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            try (PreparedStatement ps = conn.prepareStatement(taskDialect.listFinishedSql())) {
                applyWorkerQueryTimeout(ps);
                ps.setShort(1, status);
                taskDialect.bindInstant(ps, 2, cutoff);
                ps.setInt(3, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(taskDialect.readUuid(rs, 1));
                    }
                    return ids;
                }
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("查询过期终态任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    /**
     * 在独立有界短事务与双库方言锁等待时限内删除过期终态任务；若无事务管理器（仅桩单测）则退化为单语句有限查询超时删除。
     */
    public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        if (cleanupTxTemplate == null) {
            return deleteFinished(ids, status, cutoff);
        }
        Integer deleted = cleanupTxTemplate.execute(txStatus -> {
            try (TxTimeoutScope ignored = applyWorkerTxTimeouts()) {
                return deleteFinished(ids, status, cutoff);
            }
        });
        return deleted != null ? deleted : 0;
    }

    /**
     * 删除复核：仅当仍是同一终态且 {@code finished_at < cutoff} 才删除，并发下可影响 0 行。
     */
    public int deleteFinished(List<UUID> ids, short status, Instant cutoff) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        Connection conn = DataSourceUtils.getConnection(dataSource);
        try {
            String sql = taskDialect.buildDeleteFinishedSql(ids.size());
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                int index = 1;
                for (UUID id : ids) {
                    taskDialect.bindUuid(ps, index++, id);
                }
                ps.setShort(index++, status);
                taskDialect.bindInstant(ps, index, cutoff);
                return ps.executeUpdate();
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("删除过期终态任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    private MutationRow readMutationRow(ResultSet rs) throws SQLException {
        return new MutationRow(
                taskDialect.readUuid(rs, "id"),
                rs.getShort("status"),
                taskDialect.readInstant(rs, "scheduled_at"),
                taskDialect.readInstant(rs, "execute_at"),
                rs.getInt("attempts")
        );
    }

    private DeferXSnapshot readActiveSnapshot(ResultSet rs) throws SQLException {
        short status = rs.getShort("status");
        ActiveTaskStatus activeStatus = switch (status) {
            case STATUS_PENDING -> ActiveTaskStatus.PENDING;
            case STATUS_PROCESSING -> ActiveTaskStatus.PROCESSING;
            default -> throw new IllegalStateException("活跃快照查询返回了非活跃状态: " + status);
        };
        return new DeferXSnapshot(
                taskDialect.readUuid(rs, "id"),
                activeStatus,
                taskDialect.readInstant(rs, "scheduled_at"),
                taskDialect.readInstant(rs, "execute_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getString("remark")
        );
    }

    private LockedTaskRow readLockedRow(ResultSet rs) throws SQLException {
        byte[] eventTypeBytes = rs.getBytes("event_type");
        String eventType = eventTypeBytes == null ? null : new String(eventTypeBytes, StandardCharsets.UTF_8);
        return new LockedTaskRow(
                taskDialect.readUuid(rs, "id"),
                eventType,
                rs.getString("payload"),
                rs.getString("business_key"),
                rs.getShort("status"),
                taskDialect.readInstant(rs, "scheduled_at"),
                taskDialect.readInstant(rs, "execute_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                taskDialect.readUuid(rs, "claim_token"),
                taskDialect.readInstant(rs, "lease_until"),
                taskDialect.readInstant(rs, "execution_deadline")
        );
    }

    /**
     * 改期/取消短事务中锁定后的任务行。
     */
    public record MutationRow(
            UUID id,
            short status,
            Instant scheduledAt,
            Instant executeAt,
            int attempts
    ) {
    }

    /**
     * 内部只读最终失败诊断快照（不含 payload / business_key / remark）。
     */
    public record FailedTaskDiagnostic(
            UUID taskId,
            String eventType,
            int attempts,
            int maxAttempts,
            Instant finishedAt,
            String lastError
    ) {
    }

    /**
     * 领取/回写短事务中锁定后的任务行。
     */
    public record LockedTaskRow(
            UUID id,
            String eventType,
            String payload,
            String businessKey,
            short status,
            Instant scheduledAt,
            Instant executeAt,
            int attempts,
            int maxAttempts,
            UUID claimToken,
            Instant leaseUntil,
            Instant executionDeadline
    ) {
    }
}
