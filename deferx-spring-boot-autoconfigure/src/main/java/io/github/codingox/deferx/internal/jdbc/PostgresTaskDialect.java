package io.github.codingox.deferx.internal.jdbc;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;

/**
 * PostgreSQL 15+ 方言实现（包私有，无状态单例）。
 *
 * <p>关键约束：
 * <ul>
 *     <li>UUID 与 {@code TIMESTAMPTZ} 直接使用 JDBC 原生 {@link UUID} 与 {@link OffsetDateTime} 读写；</li>
 *     <li>数据库当前时间采用 {@code date_trunc('milliseconds', clock_timestamp())}；</li>
 *     <li>Worker 短事务通过事务级 {@code set_config(..., true)} 收紧 {@code lock_timeout} 与
 *     {@code statement_timeout}，随事务结束自动失效，无需手工恢复会话变量；</li>
 *     <li>有业务标识插入定向走 {@code ON CONFLICT (event_type, active_key) DO NOTHING}，
 *     防止活跃唯一冲突触发 {@code 25P02} 中止外层事务，同时保留主键冲突/锁超时/死锁原样传播。</li>
 * </ul>
 * </p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class PostgresTaskDialect implements DeferXTaskDialect {

    static final PostgresTaskDialect INSTANCE = new PostgresTaskDialect();

    private static final String NOW_SQL =
            "SELECT date_trunc('milliseconds', clock_timestamp())";

    // 无业务标识插入绝不走活跃键冲突分支，维持普通 INSERT
    private static final String INSERT_KEYLESS_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    // 有业务标识插入仅针对 (event_type, active_key) 定向 ON CONFLICT DO NOTHING，
    // 避免活跃唯一冲突触发 PG 25P02 中止外层事务，同时保留主键冲突/锁超时/死锁原样传播
    private static final String INSERT_KEYED_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            ON CONFLICT (event_type, active_key) DO NOTHING
            """;

    private static final String LIST_DUE_SQL = """
            SELECT id FROM deferx_task
            WHERE status = 0 AND execute_at <= ?
            ORDER BY execute_at, id
            LIMIT ?
            """;

    private static final String LOCK_BY_ID_SQL = """
            SELECT id, event_type, payload, business_key, status, attempts, max_attempts, claim_token,
                   scheduled_at, execute_at, lease_until, execution_deadline
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String MARK_CLAIMED_SQL = """
            UPDATE deferx_task SET
                status = 1, attempts = ?, claim_token = ?,
                claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String MARK_SUCCESS_SQL = """
            UPDATE deferx_task SET
                status = 2, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    // 续租只延长 lease_until，不改 token / attempts；WHERE 仅校验本轮 token，租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MARK_LEASE_RENEWED_SQL = """
            UPDATE deferx_task SET
                lease_until = ?, updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    private static final String LIST_EXPIRED_PROCESSING_SQL = """
            SELECT id FROM deferx_task
            WHERE status = 1 AND lease_until IS NOT NULL AND lease_until <= ?
            ORDER BY lease_until, id
            LIMIT ?
            """;

    // 过期恢复回 PENDING：不改 attempts；token 未变且租约已过期才落盘，避免旧快照覆盖已续租行
    private static final String MARK_EXPIRED_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 过期且额度耗尽：写 FAILED + 脱敏 last_error，释放活跃键；要求租约已过期
    private static final String MARK_EXPIRED_FAILED_SQL = """
            UPDATE deferx_task SET
                status = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 普通失败回 PENDING：不改 attempts / active_key；租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MARK_RETRY_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    // C2 监听失败耗尽额度：写 FAILED + 脱敏 last_error，释放活跃键；不要求租约已过期
    private static final String MARK_TERMINAL_FAILED_SQL = """
            UPDATE deferx_task SET
                status = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    private static final String LIST_FINISHED_SQL = """
            SELECT id FROM deferx_task
            WHERE status = ? AND finished_at IS NOT NULL AND finished_at < ?
            ORDER BY finished_at, id
            LIMIT ?
            """;

    private static final String FIND_TERMINAL_FAILED_BY_ID_SQL = """
            SELECT id, event_type, attempts, max_attempts, finished_at, last_error
            FROM deferx_task
            WHERE id = ? AND status = 4
            """;

    private static final String FIND_ACTIVE_BY_ID_SQL = """
            SELECT id, status, attempts, max_attempts, remark, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ? AND status IN (0, 1)
            """;

    private static final String FIND_ACTIVE_BY_KEY_SQL = """
            SELECT id, status, attempts, max_attempts, remark, scheduled_at, execute_at
            FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND status IN (0, 1)
            """;

    private static final String FIND_ACTIVE_ID_BY_KEY_SQL = """
            SELECT id FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND status IN (0, 1)
            """;

    private static final String FIND_MUTATION_BY_ID_SQL = """
            SELECT id, status, attempts, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ?
            """;

    private static final String LOCK_MUTATION_BY_ID_SQL = """
            SELECT id, status, attempts, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String CANCEL_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 3, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String RESCHEDULE_FIRST_WAIT_SQL = """
            UPDATE deferx_task SET
                scheduled_at = ?, execute_at = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String RESCHEDULE_BACKOFF_SQL = """
            UPDATE deferx_task SET
                execute_at = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private PostgresTaskDialect() {
    }

    @Override
    public void bindUuid(PreparedStatement ps, int index, UUID uuid) throws SQLException {
        if (uuid == null) {
            ps.setNull(index, Types.OTHER);
        } else {
            ps.setObject(index, uuid);
        }
    }

    @Override
    public void bindInstant(PreparedStatement ps, int index, Instant instant) throws SQLException {
        if (instant == null) {
            ps.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            ps.setObject(index, OffsetDateTime.ofInstant(instant, ZoneOffset.UTC));
        }
    }

    @Override
    public UUID readUuid(ResultSet rs, int index) throws SQLException {
        return rs.getObject(index, UUID.class);
    }

    @Override
    public UUID readUuid(ResultSet rs, String column) throws SQLException {
        return rs.getObject(column, UUID.class);
    }

    @Override
    public Instant readInstant(ResultSet rs, String column) throws SQLException {
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    @Override
    public Instant queryDbNow(Connection conn, StatementConfigurator timeoutConfigurator) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            timeoutConfigurator.configure(stmt);
            try (ResultSet rs = stmt.executeQuery(NOW_SQL)) {
                if (!rs.next()) {
                    throw new IllegalStateException("查询数据库 UTC 当前时间未返回结果");
                }
                return rs.getObject(1, OffsetDateTime.class).toInstant();
            }
        }
    }

    @Override
    public String readOnlySqlTimeoutSource() {
        return "jdbc.queryTimeout";
    }

    @Override
    public DeferXTaskRepository.TxTimeoutScope applyWorkerTxTimeouts(
            DataSource dataSource,
            Connection conn,
            DeferXDbTimeouts dbTimeouts,
            DeferXDbTimeouts.ConnectionTimeoutInfo connInfo,
            StatementConfigurator timeoutConfigurator) throws SQLException {
        long lockMs = dbTimeouts.lockWaitTimeoutMillis();
        long sqlMs = dbTimeouts.sqlTimeoutMillis();
        String sql = "SELECT set_config('lock_timeout', "
                + "LEAST(NULLIF((SELECT setting::bigint FROM pg_settings WHERE name = 'lock_timeout'), 0), "
                + lockMs + ")::text || 'ms', true), "
                + "set_config('statement_timeout', "
                + "LEAST(NULLIF((SELECT setting::bigint FROM pg_settings WHERE name = 'statement_timeout'), 0), "
                + sqlMs + ")::text || 'ms', true)";
        long effectiveLockMs = lockMs;
        String lockSource = "worker.default(lock_wait)";
        long effectiveSqlMs = sqlMs;
        String sqlSource = "worker.default(sql_timeout)";
        try (Statement stmt = conn.createStatement()) {
            timeoutConfigurator.configure(stmt);
            try (ResultSet rs = stmt.executeQuery(sql)) {
                if (rs.next()) {
                    String appliedLock = rs.getString(1);
                    String appliedSql = rs.getString(2);
                    effectiveLockMs = DeferXDbTimeouts.parsePgDurationMillis(appliedLock);
                    lockSource = "pg.set_config(lock_timeout,local)";
                    effectiveSqlMs = DeferXDbTimeouts.parsePgDurationMillis(appliedSql);
                    sqlSource = "pg.set_config(statement_timeout,local)";
                }
            }
        }
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = new DeferXDbTimeouts.DbTimeoutSnapshot(
                connInfo.timeoutMillis(),
                connInfo.source(),
                effectiveLockMs,
                lockSource,
                effectiveSqlMs,
                sqlSource
        );
        return new DeferXTaskRepository.TxTimeoutScope(dataSource, conn, null, snapshot);
    }

    @Override
    public boolean insertPendingTask(
            Connection conn,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow,
            StatementConfigurator timeoutConfigurator) throws SQLException {
        String sql = activeKey != null ? INSERT_KEYED_SQL : INSERT_KEYLESS_SQL;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            timeoutConfigurator.configure(ps);
            bindInsertParameters(
                    ps, taskId, eventTypeBytes, businessKey, activeKey,
                    payload, remark, scheduledAt, maxAttempts, dbNow);
            return ps.executeUpdate() == 1;
        }
    }

    @Override
    public String findTerminalFailedByIdSql() {
        return FIND_TERMINAL_FAILED_BY_ID_SQL;
    }

    @Override
    public String findActiveByIdSql() {
        return FIND_ACTIVE_BY_ID_SQL;
    }

    @Override
    public String findActiveByKeySql() {
        return FIND_ACTIVE_BY_KEY_SQL;
    }

    @Override
    public String findActiveIdByKeySql() {
        return FIND_ACTIVE_ID_BY_KEY_SQL;
    }

    @Override
    public String findMutationByIdSql() {
        return FIND_MUTATION_BY_ID_SQL;
    }

    @Override
    public String lockMutationByIdSql() {
        return LOCK_MUTATION_BY_ID_SQL;
    }

    @Override
    public String cancelPendingSql() {
        return CANCEL_PENDING_SQL;
    }

    @Override
    public String rescheduleFirstWaitSql() {
        return RESCHEDULE_FIRST_WAIT_SQL;
    }

    @Override
    public String rescheduleBackoffSql() {
        return RESCHEDULE_BACKOFF_SQL;
    }

    @Override
    public String listDueSql() {
        return LIST_DUE_SQL;
    }

    @Override
    public String lockByIdForUpdateSql() {
        return LOCK_BY_ID_SQL;
    }

    @Override
    public String markClaimedSql() {
        return MARK_CLAIMED_SQL;
    }

    @Override
    public String markSuccessSql() {
        return MARK_SUCCESS_SQL;
    }

    @Override
    public String markLeaseRenewedSql() {
        return MARK_LEASE_RENEWED_SQL;
    }

    @Override
    public String listExpiredProcessingSql() {
        return LIST_EXPIRED_PROCESSING_SQL;
    }

    @Override
    public String markExpiredPendingSql() {
        return MARK_EXPIRED_PENDING_SQL;
    }

    @Override
    public String markExpiredFailedSql() {
        return MARK_EXPIRED_FAILED_SQL;
    }

    @Override
    public String markRetryPendingSql() {
        return MARK_RETRY_PENDING_SQL;
    }

    @Override
    public String markTerminalFailedSql() {
        return MARK_TERMINAL_FAILED_SQL;
    }

    @Override
    public String listFinishedSql() {
        return LIST_FINISHED_SQL;
    }

    @Override
    public String buildDeleteFinishedSql(int idCount) {
        StringBuilder sql = new StringBuilder(96 + idCount * 2);
        sql.append("DELETE FROM deferx_task WHERE id IN (");
        for (int i = 0; i < idCount; i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append('?');
        }
        sql.append(") AND status = ? AND finished_at IS NOT NULL AND finished_at < ?");
        return sql.toString();
    }
}
