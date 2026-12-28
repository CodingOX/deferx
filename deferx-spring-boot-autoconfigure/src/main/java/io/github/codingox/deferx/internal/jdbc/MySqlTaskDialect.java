package io.github.codingox.deferx.internal.jdbc;

import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * MySQL 5.7 / 8.0 方言实现（包私有）。
 *
 * <p>关键约束：
 * <ul>
 *     <li>时间列采用 UTC 字面量写入与 {@code DATE_FORMAT(..., '%Y-%m-%dT%H:%i:%s.%f')} 读回，
 *     彻底规避 1000-01-01 的 Julian/Gregorian 日历偏移及客户端会话时区差异；</li>
 *     <li>UUID 采用 {@code BINARY(16)} 大端字节序读写；</li>
 *     <li>非锁定扫描查询（到期/过期/终态列表）在构造期预注入 {@code MAX_EXECUTION_TIME} 提示；</li>
 *     <li>Worker 短事务仅当原会话 {@code innodb_lock_wait_timeout} 未设置或更宽松时临时收紧，
 *     并在事务作用域关闭（回滚前）静默恢复原会话正值；</li>
 *     <li>有键插入命中 {@link MySqlActiveKeyConflictClassifier} 时返回 {@code false}，保护外层事务。</li>
 * </ul>
 * </p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class MySqlTaskDialect implements DeferXTaskDialect {

    private static final Log log = LogFactory.getLog(MySqlTaskDialect.class);

    private static final DateTimeFormatter WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static final String NOW_SQL =
            "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')";

    private static final String INSERT_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                `status`, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    private static final String LIST_DUE_SQL_TEMPLATE = """
            SELECT id FROM deferx_task
            WHERE `status` = 0 AND execute_at <= ?
            ORDER BY execute_at, id
            LIMIT ?
            """;

    private static final String LOCK_BY_ID_SQL = """
            SELECT id, event_type, payload, business_key, `status`, attempts, max_attempts, claim_token,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                   DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                   DATE_FORMAT(execution_deadline, '%Y-%m-%dT%H:%i:%s.%f') AS execution_deadline
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String MARK_CLAIMED_SQL = """
            UPDATE deferx_task SET
                `status` = 1, attempts = ?, claim_token = ?,
                claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String MARK_SUCCESS_SQL = """
            UPDATE deferx_task SET
                `status` = 2, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    // 续租只延长 lease_until，不改 token / attempts；WHERE 仅校验本轮 token，租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MARK_LEASE_RENEWED_SQL = """
            UPDATE deferx_task SET
                lease_until = ?, updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String LIST_EXPIRED_PROCESSING_SQL_TEMPLATE = """
            SELECT id FROM deferx_task
            WHERE `status` = 1 AND lease_until IS NOT NULL AND lease_until <= ?
            ORDER BY lease_until, id
            LIMIT ?
            """;

    // 过期恢复回 PENDING：不改 attempts；token 未变且租约已过期才落盘，避免旧快照覆盖已续租行
    private static final String MARK_EXPIRED_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 过期且额度耗尽：写 FAILED + 脱敏 last_error，释放活跃键；要求租约已过期
    private static final String MARK_EXPIRED_FAILED_SQL = """
            UPDATE deferx_task SET
                `status` = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 普通失败回 PENDING：不改 attempts / active_key；租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MARK_RETRY_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    // C2 监听失败耗尽额度：写 FAILED + 脱敏 last_error，释放活跃键；不要求租约已过期
    private static final String MARK_TERMINAL_FAILED_SQL = """
            UPDATE deferx_task SET
                `status` = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String LIST_FINISHED_SQL_TEMPLATE = """
            SELECT id FROM deferx_task
            WHERE `status` = ? AND finished_at IS NOT NULL AND finished_at < ?
            ORDER BY finished_at, id
            LIMIT ?
            """;

    private static final String FIND_TERMINAL_FAILED_BY_ID_SQL = """
            SELECT id, event_type, attempts, max_attempts,
                   DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at,
                   last_error
            FROM deferx_task
            WHERE id = ? AND `status` = 4
            """;

    private static final String FIND_ACTIVE_BY_ID_SQL = """
            SELECT id, `status`, attempts, max_attempts, remark,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ? AND `status` IN (0, 1)
            """;

    private static final String FIND_ACTIVE_BY_KEY_SQL = """
            SELECT id, `status`, attempts, max_attempts, remark,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND `status` IN (0, 1)
            """;

    private static final String FIND_ACTIVE_ID_BY_KEY_SQL = """
            SELECT id FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND `status` IN (0, 1)
            """;

    private static final String FIND_MUTATION_BY_ID_SQL = """
            SELECT id, `status`, attempts,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ?
            """;

    private static final String LOCK_MUTATION_BY_ID_SQL = """
            SELECT id, `status`, attempts,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String CANCEL_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 3, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String RESCHEDULE_FIRST_WAIT_SQL = """
            UPDATE deferx_task SET
                scheduled_at = ?, execute_at = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String RESCHEDULE_BACKOFF_SQL = """
            UPDATE deferx_task SET
                execute_at = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private final String listDueSql;
    private final String listExpiredProcessingSql;
    private final String listFinishedSql;

    MySqlTaskDialect(long sqlTimeoutMillis) {
        this.listDueSql = withMaxExecutionTime(LIST_DUE_SQL_TEMPLATE, sqlTimeoutMillis);
        this.listExpiredProcessingSql = withMaxExecutionTime(LIST_EXPIRED_PROCESSING_SQL_TEMPLATE, sqlTimeoutMillis);
        this.listFinishedSql = withMaxExecutionTime(LIST_FINISHED_SQL_TEMPLATE, sqlTimeoutMillis);
    }

    private static String withMaxExecutionTime(String sql, long sqlTimeoutMillis) {
        return sql.replaceFirst("(?i)^SELECT\\s+", "SELECT /*+ MAX_EXECUTION_TIME(" + sqlTimeoutMillis + ") */ ");
    }

    @Override
    public void bindUuid(PreparedStatement ps, int index, UUID uuid) throws SQLException {
        if (uuid == null) {
            ps.setNull(index, Types.BINARY);
        } else {
            ps.setBytes(index, uuidToBytes(uuid));
        }
    }

    @Override
    public void bindInstant(PreparedStatement ps, int index, Instant instant) throws SQLException {
        if (instant == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, WRITE_UTC.format(instant));
        }
    }

    @Override
    public UUID readUuid(ResultSet rs, int index) throws SQLException {
        byte[] bytes = rs.getBytes(index);
        return bytes == null ? null : bytesToUuid(bytes);
    }

    @Override
    public UUID readUuid(ResultSet rs, String column) throws SQLException {
        byte[] bytes = rs.getBytes(column);
        return bytes == null ? null : bytesToUuid(bytes);
    }

    @Override
    public Instant readInstant(ResultSet rs, String column) throws SQLException {
        String raw = rs.getString(column);
        if (raw == null) {
            return null;
        }
        return LocalDateTime.parse(raw, READ_UTC).toInstant(ZoneOffset.UTC);
    }

    @Override
    public Instant queryDbNow(Connection conn, StatementConfigurator timeoutConfigurator) throws SQLException {
        try (Statement stmt = conn.createStatement()) {
            timeoutConfigurator.configure(stmt);
            try (ResultSet rs = stmt.executeQuery(NOW_SQL)) {
                if (!rs.next()) {
                    throw new IllegalStateException("查询数据库 UTC 当前时间未返回结果");
                }
                return LocalDateTime.parse(rs.getString(1), READ_UTC).toInstant(ZoneOffset.UTC);
            }
        }
    }

    @Override
    public String readOnlySqlTimeoutSource() {
        return "jdbc.queryTimeout+mysql.MAX_EXECUTION_TIME";
    }

    @Override
    public DeferXTaskRepository.TxTimeoutScope applyWorkerTxTimeouts(
            DataSource dataSource,
            Connection conn,
            DeferXDbTimeouts dbTimeouts,
            DeferXDbTimeouts.ConnectionTimeoutInfo connInfo,
            StatementConfigurator timeoutConfigurator) throws SQLException {
        long lockSec = dbTimeouts.lockWaitTimeoutSeconds();
        Long previousLockWaitSec = null;
        long effectiveLockMs = dbTimeouts.lockWaitTimeoutMillis();
        String lockSource = "worker.default(lock_wait)";
        try (Statement stmt = conn.createStatement()) {
            timeoutConfigurator.configure(stmt);
            try (ResultSet rs = stmt.executeQuery("SELECT @@SESSION.innodb_lock_wait_timeout")) {
                if (rs.next()) {
                    long prev = rs.getLong(1);
                    if (prev <= 0L || prev > lockSec) {
                        if (prev > 0L) {
                            previousLockWaitSec = prev;
                        } else {
                            log.warn("检测到 MySQL 会话 innodb_lock_wait_timeout=" + prev
                                    + "，收紧至 " + lockSec + "s 且不尝试恢复不支持的非正值");
                        }
                        try (Statement setStmt = conn.createStatement()) {
                            timeoutConfigurator.configure(setStmt);
                            setStmt.execute("SET SESSION innodb_lock_wait_timeout = " + lockSec);
                        } catch (SQLException | RuntimeException ex) {
                            // 仅当原值 > 0 时尽力恢复，且恢复异常不得覆盖主异常
                            restoreLockWaitQuietly(conn, previousLockWaitSec, dbTimeouts.sqlTimeoutSeconds());
                            throw ex;
                        }
                        effectiveLockMs = TimeUnit.SECONDS.toMillis(lockSec);
                        lockSource = "mysql.session(innodb_lock_wait_timeout)";
                    } else {
                        // 尊重应用或数据库已配置的更紧锁等待上限，不放宽也不修改会话变量
                        effectiveLockMs = TimeUnit.SECONDS.toMillis(prev);
                        lockSource = "mysql.session(existing-tighter)";
                    }
                }
            }
        }
        DeferXDbTimeouts.DbTimeoutSnapshot snapshot = new DeferXDbTimeouts.DbTimeoutSnapshot(
                connInfo.timeoutMillis(),
                connInfo.source(),
                effectiveLockMs,
                lockSource,
                dbTimeouts.sqlTimeoutMillis(),
                "jdbc.queryTimeout"
        );
        Long restoreTarget = previousLockWaitSec;
        int restoreTimeoutSec = Math.max(1, dbTimeouts.sqlTimeoutSeconds());
        Runnable onClose = restoreTarget == null
                ? null
                : () -> restoreLockWaitQuietly(conn, restoreTarget, restoreTimeoutSec);
        return new DeferXTaskRepository.TxTimeoutScope(dataSource, conn, onClose, snapshot);
    }

    private static void restoreLockWaitQuietly(
            Connection connection, Long previousLockWaitSeconds, int restoreQueryTimeoutSeconds) {
        if (previousLockWaitSeconds == null) {
            return;
        }
        try {
            if (!connection.isClosed()) {
                try (Statement stmt = connection.createStatement()) {
                    stmt.setQueryTimeout(Math.max(1, restoreQueryTimeoutSeconds));
                    stmt.execute("SET SESSION innodb_lock_wait_timeout = " + previousLockWaitSeconds);
                }
            }
        } catch (SQLException | RuntimeException ex) {
            // 恢复会话变量失败仅记告警，绝不覆盖主业务异常
            log.warn("恢复 MySQL 会话 innodb_lock_wait_timeout 失败，目标值="
                    + previousLockWaitSeconds, ex);
        }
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
        try (PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {
            timeoutConfigurator.configure(ps);
            bindInsertParameters(
                    ps, taskId, eventTypeBytes, businessKey, activeKey,
                    payload, remark, scheduledAt, maxAttempts, dbNow);
            ps.executeUpdate();
            return true;
        } catch (SQLException ex) {
            // 仅在有业务标识且明确命中 MySQL 活跃唯一键冲突时返回 false，避免异常离开事务边界污染外层事务
            if (activeKey != null && MySqlActiveKeyConflictClassifier.isActiveKeyConflict(ex)) {
                return false;
            }
            throw ex;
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
        return listDueSql;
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
        return listExpiredProcessingSql;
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
        return listFinishedSql;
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
        sql.append(") AND `status` = ? AND finished_at IS NOT NULL AND finished_at < ?");
        return sql.toString();
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    private static UUID bytesToUuid(byte[] bytes) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        return new UUID(buffer.getLong(), buffer.getLong());
    }
}
