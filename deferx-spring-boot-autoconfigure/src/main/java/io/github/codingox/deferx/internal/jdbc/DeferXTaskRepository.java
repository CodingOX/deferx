package io.github.codingox.deferx.internal.jdbc;

import io.github.codingox.deferx.ActiveTaskStatus;
import io.github.codingox.deferx.DeferXSnapshot;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * {@code deferx_task} 双库持久化访问层（创建、到期候选、领取、续租、过期恢复、失败重试与成功回写、终态回写与清理）。
 *
 * <p>通过 {@link DataSourceUtils} 获取与释放连接，确保自动加入当前 Spring 同数据源本地事务；
 * MySQL 时间列采用 UTC 字面量格式化绑定与读回，彻底规避 1000-01-01 的 Julian/Gregorian 日历偏移
 * 以及客户端会话时区差异。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXTaskRepository {

    private static final Log log = LogFactory.getLog(DeferXTaskRepository.class);

    public static final short STATUS_PENDING = 0;
    public static final short STATUS_PROCESSING = 1;
    public static final short STATUS_SUCCESS = 2;
    public static final short STATUS_CANCELLED = 3;
    public static final short STATUS_FAILED = 4;

    private static final DateTimeFormatter MYSQL_WRITE_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter MYSQL_READ_UTC =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS");

    private static final String MYSQL_NOW_SQL =
            "SELECT DATE_FORMAT(UTC_TIMESTAMP(3), '%Y-%m-%dT%H:%i:%s.%f')";
    private static final String POSTGRES_NOW_SQL =
            "SELECT date_trunc('milliseconds', clock_timestamp())";

    private static final String MYSQL_INSERT_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                `status`, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    // 无业务标识插入绝不走活跃键冲突分支，维持普通 INSERT
    private static final String POSTGRES_INSERT_KEYLESS_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    // 有业务标识插入仅针对 (event_type, active_key) 定向 ON CONFLICT DO NOTHING，
    // 避免活跃唯一冲突触发 PG 25P02 中止外层事务，同时保留主键冲突/锁超时/死锁原样传播
    private static final String POSTGRES_INSERT_KEYED_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, 0, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            ON CONFLICT (event_type, active_key) DO NOTHING
            """;

    private static final String MYSQL_LIST_DUE_SQL = """
            SELECT id FROM deferx_task
            WHERE `status` = 0 AND execute_at <= ?
            ORDER BY execute_at, id
            LIMIT ?
            """;

    private static final String POSTGRES_LIST_DUE_SQL = """
            SELECT id FROM deferx_task
            WHERE status = 0 AND execute_at <= ?
            ORDER BY execute_at, id
            LIMIT ?
            """;

    private static final String MYSQL_LOCK_BY_ID_SQL = """
            SELECT id, event_type, payload, business_key, `status`, attempts, max_attempts, claim_token,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at,
                   DATE_FORMAT(lease_until, '%Y-%m-%dT%H:%i:%s.%f') AS lease_until,
                   DATE_FORMAT(execution_deadline, '%Y-%m-%dT%H:%i:%s.%f') AS execution_deadline
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String POSTGRES_LOCK_BY_ID_SQL = """
            SELECT id, event_type, payload, business_key, status, attempts, max_attempts, claim_token,
                   scheduled_at, execute_at, lease_until, execution_deadline
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String MYSQL_MARK_CLAIMED_SQL = """
            UPDATE deferx_task SET
                `status` = 1, attempts = ?, claim_token = ?,
                claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String POSTGRES_MARK_CLAIMED_SQL = """
            UPDATE deferx_task SET
                status = 1, attempts = ?, claim_token = ?,
                claimed_at = ?, lease_until = ?, execution_deadline = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String MYSQL_MARK_SUCCESS_SQL = """
            UPDATE deferx_task SET
                `status` = 2, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String POSTGRES_MARK_SUCCESS_SQL = """
            UPDATE deferx_task SET
                status = 2, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    // 续租只延长 lease_until，不改 token / attempts；WHERE 仅校验本轮 token，租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MYSQL_MARK_LEASE_RENEWED_SQL = """
            UPDATE deferx_task SET
                lease_until = ?, updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String POSTGRES_MARK_LEASE_RENEWED_SQL = """
            UPDATE deferx_task SET
                lease_until = ?, updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    private static final String MYSQL_LIST_EXPIRED_PROCESSING_SQL = """
            SELECT id FROM deferx_task
            WHERE `status` = 1 AND lease_until IS NOT NULL AND lease_until <= ?
            ORDER BY lease_until, id
            LIMIT ?
            """;

    private static final String POSTGRES_LIST_EXPIRED_PROCESSING_SQL = """
            SELECT id FROM deferx_task
            WHERE status = 1 AND lease_until IS NOT NULL AND lease_until <= ?
            ORDER BY lease_until, id
            LIMIT ?
            """;

    // 过期恢复回 PENDING：不改 attempts；token 未变且租约已过期才落盘，避免旧快照覆盖已续租行
    private static final String MYSQL_MARK_EXPIRED_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    private static final String POSTGRES_MARK_EXPIRED_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 过期且额度耗尽：写 FAILED + 脱敏 last_error，释放活跃键；要求租约已过期
    private static final String MYSQL_MARK_EXPIRED_FAILED_SQL = """
            UPDATE deferx_task SET
                `status` = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    private static final String POSTGRES_MARK_EXPIRED_FAILED_SQL = """
            UPDATE deferx_task SET
                status = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
              AND lease_until IS NOT NULL AND lease_until <= ?
            """;

    // C2 普通失败回 PENDING：不改 attempts / active_key；租约是否仍有效由锁后另一次 DB 时间采样裁决
    private static final String MYSQL_MARK_RETRY_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String POSTGRES_MARK_RETRY_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 0, execute_at = ?, last_error = ?,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    // C2 监听失败耗尽额度：写 FAILED + 脱敏 last_error，释放活跃键；不要求租约已过期
    private static final String MYSQL_MARK_TERMINAL_FAILED_SQL = """
            UPDATE deferx_task SET
                `status` = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 1 AND claim_token = ?
            """;

    private static final String POSTGRES_MARK_TERMINAL_FAILED_SQL = """
            UPDATE deferx_task SET
                status = 4, finished_at = ?, last_error = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 1 AND claim_token = ?
            """;

    private static final String MYSQL_LIST_FINISHED_SQL = """
            SELECT id FROM deferx_task
            WHERE `status` = ? AND finished_at IS NOT NULL AND finished_at < ?
            ORDER BY finished_at, id
            LIMIT ?
            """;

    private static final String POSTGRES_LIST_FINISHED_SQL = """
            SELECT id FROM deferx_task
            WHERE status = ? AND finished_at IS NOT NULL AND finished_at < ?
            ORDER BY finished_at, id
            LIMIT ?
            """;

    private static final String MYSQL_FIND_ACTIVE_BY_ID_SQL = """
            SELECT id, `status`, attempts, max_attempts, remark,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ? AND `status` IN (0, 1)
            """;

    private static final String MYSQL_FIND_TERMINAL_FAILED_BY_ID_SQL = """
            SELECT id, event_type, attempts, max_attempts,
                   DATE_FORMAT(finished_at, '%Y-%m-%dT%H:%i:%s.%f') AS finished_at,
                   last_error
            FROM deferx_task
            WHERE id = ? AND `status` = 4
            """;

    private static final String POSTGRES_FIND_TERMINAL_FAILED_BY_ID_SQL = """
            SELECT id, event_type, attempts, max_attempts, finished_at, last_error
            FROM deferx_task
            WHERE id = ? AND status = 4
            """;

    private static final String POSTGRES_FIND_ACTIVE_BY_ID_SQL = """
            SELECT id, status, attempts, max_attempts, remark, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ? AND status IN (0, 1)
            """;

    private static final String MYSQL_FIND_ACTIVE_BY_KEY_SQL = """
            SELECT id, `status`, attempts, max_attempts, remark,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND `status` IN (0, 1)
            """;

    private static final String POSTGRES_FIND_ACTIVE_BY_KEY_SQL = """
            SELECT id, status, attempts, max_attempts, remark, scheduled_at, execute_at
            FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND status IN (0, 1)
            """;

    private static final String MYSQL_FIND_ACTIVE_ID_BY_KEY_SQL = """
            SELECT id FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND `status` IN (0, 1)
            """;

    private static final String POSTGRES_FIND_ACTIVE_ID_BY_KEY_SQL = """
            SELECT id FROM deferx_task
            WHERE event_type = ? AND active_key = ? AND status IN (0, 1)
            """;

    private static final String MYSQL_FIND_MUTATION_BY_ID_SQL = """
            SELECT id, `status`, attempts,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ?
            """;

    private static final String POSTGRES_FIND_MUTATION_BY_ID_SQL = """
            SELECT id, status, attempts, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ?
            """;

    private static final String MYSQL_LOCK_MUTATION_BY_ID_SQL = """
            SELECT id, `status`, attempts,
                   DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at,
                   DATE_FORMAT(execute_at, '%Y-%m-%dT%H:%i:%s.%f') AS execute_at
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String POSTGRES_LOCK_MUTATION_BY_ID_SQL = """
            SELECT id, status, attempts, scheduled_at, execute_at
            FROM deferx_task
            WHERE id = ?
            FOR UPDATE
            """;

    private static final String MYSQL_CANCEL_PENDING_SQL = """
            UPDATE deferx_task SET
                `status` = 3, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String POSTGRES_CANCEL_PENDING_SQL = """
            UPDATE deferx_task SET
                status = 3, finished_at = ?, active_key = NULL,
                claim_token = NULL, claimed_at = NULL, lease_until = NULL, execution_deadline = NULL,
                updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String MYSQL_RESCHEDULE_FIRST_WAIT_SQL = """
            UPDATE deferx_task SET
                scheduled_at = ?, execute_at = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String POSTGRES_RESCHEDULE_FIRST_WAIT_SQL = """
            UPDATE deferx_task SET
                scheduled_at = ?, execute_at = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private static final String MYSQL_RESCHEDULE_BACKOFF_SQL = """
            UPDATE deferx_task SET
                execute_at = ?, updated_at = ?
            WHERE id = ? AND `status` = 0
            """;

    private static final String POSTGRES_RESCHEDULE_BACKOFF_SQL = """
            UPDATE deferx_task SET
                execute_at = ?, updated_at = ?
            WHERE id = ? AND status = 0
            """;

    private final DataSource dataSource;
    private final DeferXDatabaseDialect dialect;
    private final DeferXDbTimeouts dbTimeouts;
    private final TransactionTemplate cleanupTxTemplate;
    private final String mysqlListDueSql;
    private final String mysqlListExpiredProcessingSql;
    private final String mysqlListFinishedSql;

    public DeferXTaskRepository(DeferXJdbcResources resources) {
        this(resources, DeferXDbTimeouts.defaults());
    }

    public DeferXTaskRepository(DeferXJdbcResources resources, DeferXDbTimeouts dbTimeouts) {
        // 统一使用事务管理器绑定的 DataSource 引用，确保与 TransactionSynchronizationManager 资源键一致
        this.dataSource = resources.transactionDataSource();
        this.dialect = resources.dialect();
        this.dbTimeouts = dbTimeouts != null ? dbTimeouts : DeferXDbTimeouts.defaults();
        PlatformTransactionManager txManager = resources.transactionManager();
        if (txManager != null) {
            TransactionTemplate cleanupTx = new TransactionTemplate(txManager);
            cleanupTx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            cleanupTx.setTimeout(this.dbTimeouts.txTimeoutSeconds());
            this.cleanupTxTemplate = cleanupTx;
        } else {
            this.cleanupTxTemplate = null;
        }
        long sqlMs = this.dbTimeouts.sqlTimeoutMillis();
        this.mysqlListDueSql = withMysqlMaxExecutionTime(MYSQL_LIST_DUE_SQL, sqlMs);
        this.mysqlListExpiredProcessingSql = withMysqlMaxExecutionTime(MYSQL_LIST_EXPIRED_PROCESSING_SQL, sqlMs);
        this.mysqlListFinishedSql = withMysqlMaxExecutionTime(MYSQL_LIST_FINISHED_SQL, sqlMs);
    }

    private static String withMysqlMaxExecutionTime(String sql, long sqlTimeoutMillis) {
        return sql.replaceFirst("(?i)^SELECT\\s+", "SELECT /*+ MAX_EXECUTION_TIME(" + sqlTimeoutMillis + ") */ ");
    }

    public DeferXDbTimeouts dbTimeouts() {
        return dbTimeouts;
    }

    /**
     * 非锁定查询（发现到期/过期候选）的只读时限快照。
     */
    public DeferXDbTimeouts.DbTimeoutSnapshot readOnlyQueryTimeoutSnapshot() {
        DeferXDbTimeouts.ConnectionTimeoutInfo connInfo = DeferXDbTimeouts.inspectConnectionTimeout(dataSource);
        String sqlSource = dialect == DeferXDatabaseDialect.MYSQL
                ? "jdbc.queryTimeout+mysql.MAX_EXECUTION_TIME"
                : "jdbc.queryTimeout";
        return new DeferXDbTimeouts.DbTimeoutSnapshot(
                connInfo.timeoutMillis(),
                connInfo.source(),
                -1L,
                "not-applicable(non-locking-read)",
                dbTimeouts.sqlTimeoutMillis(),
                sqlSource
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
            if (dialect == DeferXDatabaseDialect.POSTGRESQL) {
                return applyPostgresTxTimeouts(conn, connInfo);
            }
            return applyMySqlTxTimeouts(conn, connInfo);
        } catch (SQLException ex) {
            DataSourceUtils.releaseConnection(conn, dataSource);
            throw new IllegalStateException("设置 Worker 事务数据库时限失败: " + ex.getMessage(), ex);
        } catch (RuntimeException ex) {
            DataSourceUtils.releaseConnection(conn, dataSource);
            throw ex;
        }
    }

    private TxTimeoutScope applyPostgresTxTimeouts(
            Connection conn, DeferXDbTimeouts.ConnectionTimeoutInfo connInfo) throws SQLException {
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
            applyWorkerQueryTimeout(stmt);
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
        return new TxTimeoutScope(dataSource, conn, null, dbTimeouts.sqlTimeoutSeconds(), snapshot);
    }

    private TxTimeoutScope applyMySqlTxTimeouts(
            Connection conn, DeferXDbTimeouts.ConnectionTimeoutInfo connInfo) throws SQLException {
        long lockSec = dbTimeouts.lockWaitTimeoutSeconds();
        Long previousLockWaitSec = null;
        long effectiveLockMs = dbTimeouts.lockWaitTimeoutMillis();
        String lockSource = "worker.default(lock_wait)";
        try (Statement stmt = conn.createStatement()) {
            applyWorkerQueryTimeout(stmt);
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
                            applyWorkerQueryTimeout(setStmt);
                            setStmt.execute("SET SESSION innodb_lock_wait_timeout = " + lockSec);
                        } catch (SQLException | RuntimeException ex) {
                            // 仅当原值 > 0 时尽力恢复，且恢复异常不得覆盖主异常
                            restoreMySqlLockWaitQuietly(conn, previousLockWaitSec, dbTimeouts.sqlTimeoutSeconds());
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
        return new TxTimeoutScope(
                dataSource, conn, previousLockWaitSec, dbTimeouts.sqlTimeoutSeconds(), snapshot);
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

    private static void restoreMySqlLockWaitQuietly(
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

    /**
     * 事务级数据库时限作用域；MySQL 场景在释放连接前恢复被临时收紧的会话级锁等待超时。
     */
    public static final class TxTimeoutScope implements AutoCloseable {

        private final DataSource dataSource;
        private final Connection connection;
        private final Long previousMysqlLockWaitSeconds;
        private final int restoreQueryTimeoutSeconds;
        private final DeferXDbTimeouts.DbTimeoutSnapshot snapshot;
        private boolean closed;

        private TxTimeoutScope(
                DataSource dataSource,
                Connection connection,
                Long previousMysqlLockWaitSeconds,
                int restoreQueryTimeoutSeconds,
                DeferXDbTimeouts.DbTimeoutSnapshot snapshot) {
            this.dataSource = dataSource;
            this.connection = connection;
            this.previousMysqlLockWaitSeconds = previousMysqlLockWaitSeconds;
            this.restoreQueryTimeoutSeconds = Math.max(1, restoreQueryTimeoutSeconds);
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
                restoreMySqlLockWaitQuietly(connection, previousMysqlLockWaitSeconds, restoreQueryTimeoutSeconds);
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
            return queryDbNow(conn, false);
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
            return queryDbNow(conn, true);
        } catch (SQLException ex) {
            throw new IllegalStateException("查询数据库 UTC 当前时间失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    private Instant queryDbNow(Connection conn, boolean applyWorkerTimeout) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            try (Statement stmt = conn.createStatement()) {
                if (applyWorkerTimeout) {
                    applyWorkerQueryTimeout(stmt);
                } else {
                    applyTransactionTimeout(stmt);
                }
                try (ResultSet rs = stmt.executeQuery(MYSQL_NOW_SQL)) {
                    if (!rs.next()) {
                        throw new IllegalStateException("查询数据库 UTC 当前时间未返回结果");
                    }
                    return LocalDateTime.parse(rs.getString(1), MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
                }
            }
        }
        try (Statement stmt = conn.createStatement()) {
            if (applyWorkerTimeout) {
                applyWorkerQueryTimeout(stmt);
            } else {
                applyTransactionTimeout(stmt);
            }
            try (ResultSet rs = stmt.executeQuery(POSTGRES_NOW_SQL)) {
                if (!rs.next()) {
                    throw new IllegalStateException("查询数据库 UTC 当前时间未返回结果");
                }
                return rs.getObject(1, OffsetDateTime.class).toInstant();
            }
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
            if (dialect == DeferXDatabaseDialect.MYSQL) {
                return insertMySql(conn, taskId, eventTypeBytes, businessKey, activeKey, payload, remark,
                        scheduledAt, maxAttempts, dbNow);
            } else {
                return insertPostgres(conn, taskId, eventTypeBytes, businessKey, activeKey, payload, remark,
                        scheduledAt, maxAttempts, dbNow);
            }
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_FIND_TERMINAL_FAILED_BY_ID_SQL
                    : POSTGRES_FIND_TERMINAL_FAILED_BY_ID_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindUuid(ps, 1, taskId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    byte[] eventTypeBytes = rs.getBytes("event_type");
                    String eventType = eventTypeBytes == null
                            ? null : new String(eventTypeBytes, StandardCharsets.UTF_8);
                    return Optional.of(new FailedTaskDiagnostic(
                            readUuid(rs, "id"),
                            eventType,
                            rs.getInt("attempts"),
                            rs.getInt("max_attempts"),
                            readInstant(rs, "finished_at"),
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_FIND_ACTIVE_BY_ID_SQL : POSTGRES_FIND_ACTIVE_BY_ID_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                bindUuid(ps, 1, taskId);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_FIND_ACTIVE_BY_KEY_SQL : POSTGRES_FIND_ACTIVE_BY_KEY_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_FIND_ACTIVE_ID_BY_KEY_SQL : POSTGRES_FIND_ACTIVE_ID_BY_KEY_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                ps.setBytes(1, eventTypeName.getBytes(StandardCharsets.UTF_8));
                ps.setBytes(2, activeKey);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return Optional.empty();
                    }
                    return Optional.of(readUuid(rs, 1));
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_FIND_MUTATION_BY_ID_SQL : POSTGRES_FIND_MUTATION_BY_ID_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindUuid(ps, 1, taskId);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_LOCK_MUTATION_BY_ID_SQL : POSTGRES_LOCK_MUTATION_BY_ID_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                bindUuid(ps, 1, taskId);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_CANCEL_PENDING_SQL : POSTGRES_CANCEL_PENDING_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                bindInstant(ps, 1, dbNow);
                bindInstant(ps, 2, dbNow);
                bindUuid(ps, 3, taskId);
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
            String sql;
            if (firstWait) {
                sql = dialect == DeferXDatabaseDialect.MYSQL
                        ? MYSQL_RESCHEDULE_FIRST_WAIT_SQL : POSTGRES_RESCHEDULE_FIRST_WAIT_SQL;
            } else {
                sql = dialect == DeferXDatabaseDialect.MYSQL
                        ? MYSQL_RESCHEDULE_BACKOFF_SQL : POSTGRES_RESCHEDULE_BACKOFF_SQL;
            }
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyTransactionTimeout(ps);
                int idx = 1;
                if (firstWait) {
                    bindInstant(ps, idx++, alignedAt);
                }
                bindInstant(ps, idx++, alignedAt);
                bindInstant(ps, idx++, dbNow);
                bindUuid(ps, idx, taskId);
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
            Instant dbNow = queryDbNow(conn, true);
            String sql = dialect == DeferXDatabaseDialect.MYSQL ? mysqlListDueSql : POSTGRES_LIST_DUE_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, dbNow);
                ps.setInt(2, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(readUuid(rs, 1));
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL ? MYSQL_LOCK_BY_ID_SQL : POSTGRES_LOCK_BY_ID_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindUuid(ps, 1, taskId);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL ? MYSQL_MARK_CLAIMED_SQL : POSTGRES_MARK_CLAIMED_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                ps.setInt(1, newAttempts);
                bindUuid(ps, 2, claimToken);
                bindInstant(ps, 3, dbNow);
                bindInstant(ps, 4, leaseUntil);
                bindInstant(ps, 5, executionDeadline);
                bindInstant(ps, 6, dbNow);
                bindUuid(ps, 7, taskId);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL ? MYSQL_MARK_SUCCESS_SQL : POSTGRES_MARK_SUCCESS_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, dbNow);
                bindInstant(ps, 2, dbNow);
                bindUuid(ps, 3, taskId);
                bindUuid(ps, 4, claimToken);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_MARK_LEASE_RENEWED_SQL
                    : POSTGRES_MARK_LEASE_RENEWED_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, leaseUntil);
                bindInstant(ps, 2, dbNow);
                bindUuid(ps, 3, taskId);
                bindUuid(ps, 4, claimToken);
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
            Instant dbNow = queryDbNow(conn, true);
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? mysqlListExpiredProcessingSql
                    : POSTGRES_LIST_EXPIRED_PROCESSING_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, dbNow);
                ps.setInt(2, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(readUuid(rs, 1));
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_MARK_EXPIRED_PENDING_SQL
                    : POSTGRES_MARK_EXPIRED_PENDING_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, executeAt);
                if (lastError == null) {
                    ps.setNull(2, Types.VARCHAR);
                } else {
                    ps.setString(2, lastError);
                }
                bindInstant(ps, 3, dbNow);
                bindUuid(ps, 4, taskId);
                bindUuid(ps, 5, claimToken);
                bindInstant(ps, 6, dbNow);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_MARK_RETRY_PENDING_SQL
                    : POSTGRES_MARK_RETRY_PENDING_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, executeAt);
                ps.setString(2, lastError);
                bindInstant(ps, 3, dbNow);
                bindUuid(ps, 4, taskId);
                bindUuid(ps, 5, claimToken);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_MARK_TERMINAL_FAILED_SQL
                    : POSTGRES_MARK_TERMINAL_FAILED_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, dbNow);
                ps.setString(2, lastError);
                bindInstant(ps, 3, dbNow);
                bindUuid(ps, 4, taskId);
                bindUuid(ps, 5, claimToken);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? MYSQL_MARK_EXPIRED_FAILED_SQL
                    : POSTGRES_MARK_EXPIRED_FAILED_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                bindInstant(ps, 1, dbNow);
                ps.setString(2, lastError);
                bindInstant(ps, 3, dbNow);
                bindUuid(ps, 4, taskId);
                bindUuid(ps, 5, claimToken);
                bindInstant(ps, 6, dbNow);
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
            String sql = dialect == DeferXDatabaseDialect.MYSQL
                    ? mysqlListFinishedSql
                    : POSTGRES_LIST_FINISHED_SQL;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                ps.setShort(1, status);
                bindInstant(ps, 2, cutoff);
                ps.setInt(3, limit);
                try (ResultSet rs = ps.executeQuery()) {
                    List<UUID> ids = new ArrayList<>();
                    while (rs.next()) {
                        ids.add(readUuid(rs, 1));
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
            String sql = buildDeleteFinishedSql(ids.size());
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                applyWorkerQueryTimeout(ps);
                int index = 1;
                for (UUID id : ids) {
                    bindUuid(ps, index++, id);
                }
                ps.setShort(index++, status);
                bindInstant(ps, index, cutoff);
                return ps.executeUpdate();
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("删除过期终态任务失败: " + ex.getMessage(), ex);
        } finally {
            DataSourceUtils.releaseConnection(conn, dataSource);
        }
    }

    private String buildDeleteFinishedSql(int idCount) {
        StringBuilder sql = new StringBuilder(96 + idCount * 2);
        sql.append("DELETE FROM deferx_task WHERE id IN (");
        for (int i = 0; i < idCount; i++) {
            if (i > 0) {
                sql.append(',');
            }
            sql.append('?');
        }
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            sql.append(") AND `status` = ? AND finished_at IS NOT NULL AND finished_at < ?");
        } else {
            sql.append(") AND status = ? AND finished_at IS NOT NULL AND finished_at < ?");
        }
        return sql.toString();
    }

    private boolean insertMySql(
            Connection conn,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) throws SQLException {
        String scheduledLiteral = MYSQL_WRITE_UTC.format(scheduledAt);
        String nowLiteral = MYSQL_WRITE_UTC.format(dbNow);
        try (PreparedStatement ps = conn.prepareStatement(MYSQL_INSERT_SQL)) {
            applyTransactionTimeout(ps);
            ps.setBytes(1, uuidToBytes(taskId));
            ps.setBytes(2, eventTypeBytes);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setString(5, payload);
            bindNullableString(ps, 6, remark);
            ps.setString(7, scheduledLiteral);
            ps.setString(8, scheduledLiteral);
            ps.setInt(9, maxAttempts);
            ps.setString(10, nowLiteral);
            ps.setString(11, nowLiteral);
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

    private boolean insertPostgres(
            Connection conn,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) throws SQLException {
        OffsetDateTime scheduledUtc = OffsetDateTime.ofInstant(scheduledAt, ZoneOffset.UTC);
        OffsetDateTime nowUtc = OffsetDateTime.ofInstant(dbNow, ZoneOffset.UTC);
        String sql = activeKey != null ? POSTGRES_INSERT_KEYED_SQL : POSTGRES_INSERT_KEYLESS_SQL;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            applyTransactionTimeout(ps);
            ps.setObject(1, taskId);
            ps.setBytes(2, eventTypeBytes);
            bindNullableString(ps, 3, businessKey);
            bindNullableBytes(ps, 4, activeKey);
            ps.setString(5, payload);
            bindNullableString(ps, 6, remark);
            ps.setObject(7, scheduledUtc);
            ps.setObject(8, scheduledUtc);
            ps.setInt(9, maxAttempts);
            ps.setObject(10, nowUtc);
            ps.setObject(11, nowUtc);
            return ps.executeUpdate() == 1;
        }
    }

    private static void bindNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    private static void bindNullableBytes(PreparedStatement ps, int index, byte[] value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BINARY);
        } else {
            ps.setBytes(index, value);
        }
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

    private void bindUuid(PreparedStatement ps, int index, UUID uuid) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            if (uuid == null) {
                ps.setNull(index, Types.BINARY);
            } else {
                ps.setBytes(index, uuidToBytes(uuid));
            }
            return;
        }
        if (uuid == null) {
            ps.setNull(index, Types.OTHER);
        } else {
            ps.setObject(index, uuid);
        }
    }

    private void bindInstant(PreparedStatement ps, int index, Instant instant) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            if (instant == null) {
                ps.setNull(index, Types.VARCHAR);
            } else {
                ps.setString(index, MYSQL_WRITE_UTC.format(instant));
            }
            return;
        }
        if (instant == null) {
            ps.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE);
        } else {
            ps.setObject(index, OffsetDateTime.ofInstant(instant, ZoneOffset.UTC));
        }
    }

    private UUID readUuid(ResultSet rs, int index) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            byte[] bytes = rs.getBytes(index);
            return bytes == null ? null : bytesToUuid(bytes);
        }
        return rs.getObject(index, UUID.class);
    }

    private UUID readUuid(ResultSet rs, String column) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            byte[] bytes = rs.getBytes(column);
            return bytes == null ? null : bytesToUuid(bytes);
        }
        return rs.getObject(column, UUID.class);
    }

    private Instant readInstant(ResultSet rs, String column) throws SQLException {
        if (dialect == DeferXDatabaseDialect.MYSQL) {
            String raw = rs.getString(column);
            if (raw == null) {
                return null;
            }
            return LocalDateTime.parse(raw, MYSQL_READ_UTC).toInstant(ZoneOffset.UTC);
        }
        OffsetDateTime value = rs.getObject(column, OffsetDateTime.class);
        return value == null ? null : value.toInstant();
    }

    private MutationRow readMutationRow(ResultSet rs) throws SQLException {
        return new MutationRow(
                readUuid(rs, "id"),
                rs.getShort("status"),
                readInstant(rs, "scheduled_at"),
                readInstant(rs, "execute_at"),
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
                readUuid(rs, "id"),
                activeStatus,
                readInstant(rs, "scheduled_at"),
                readInstant(rs, "execute_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                rs.getString("remark")
        );
    }

    private LockedTaskRow readLockedRow(ResultSet rs) throws SQLException {
        byte[] eventTypeBytes = rs.getBytes("event_type");
        String eventType = eventTypeBytes == null ? null : new String(eventTypeBytes, StandardCharsets.UTF_8);
        return new LockedTaskRow(
                readUuid(rs, "id"),
                eventType,
                rs.getString("payload"),
                rs.getString("business_key"),
                rs.getShort("status"),
                readInstant(rs, "scheduled_at"),
                readInstant(rs, "execute_at"),
                rs.getInt("attempts"),
                rs.getInt("max_attempts"),
                readUuid(rs, "claim_token"),
                readInstant(rs, "lease_until"),
                readInstant(rs, "execution_deadline")
        );
    }

    /**
     * 领取/回写短事务中锁定后的任务行。
     */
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
