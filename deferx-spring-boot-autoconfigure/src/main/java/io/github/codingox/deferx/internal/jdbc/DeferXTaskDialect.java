package io.github.codingox.deferx.internal.jdbc;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * {@code deferx_task} 双库方言策略（包私有深模块）。
 *
 * <p>集中收口 MySQL 与 PostgreSQL 在五类职责上的真实差异，避免 {@link DeferXTaskRepository}
 * 分散判断方言分支或退化为泛化 SQL 枚举分发器：
 * <ol>
 *     <li>UUID 与 UTC {@link Instant} 的读写绑定；</li>
 *     <li>数据库 UTC 当前时间采样；</li>
 *     <li>Worker 事务级锁等待/语句时限设置与会话恢复；</li>
 *     <li>有业务标识插入时的活跃唯一约束冲突处理；</li>
 *     <li>面向具体操作的强类型具名 SQL 集合。</li>
 * </ol>
 * </p>
 *
 * @author CodingOX
 * @since 2026-12-28
 */
sealed interface DeferXTaskDialect permits MySqlTaskDialect, PostgresTaskDialect {

    /**
     * 语句超时配置器（区分 Worker 有限查询超时与用户路径事务超时）。
     */
    @FunctionalInterface
    interface StatementConfigurator {
        void configure(Statement statement) throws SQLException;
    }

    /**
     * 按配置方言构建对应的内部方言实例（全仓唯一的仓储方言分发入口）。
     */
    static DeferXTaskDialect forDialect(DeferXDatabaseDialect dialect, long sqlTimeoutMillis) {
        Objects.requireNonNull(dialect, "dialect 不能为空");
        return switch (dialect) {
            case MYSQL -> new MySqlTaskDialect(sqlTimeoutMillis);
            case POSTGRESQL -> PostgresTaskDialect.INSTANCE;
        };
    }

    // ==================== 1. UUID / Instant 读写绑定 ====================

    void bindUuid(PreparedStatement ps, int index, UUID uuid) throws SQLException;

    void bindInstant(PreparedStatement ps, int index, Instant instant) throws SQLException;

    UUID readUuid(ResultSet rs, int index) throws SQLException;

    UUID readUuid(ResultSet rs, String column) throws SQLException;

    Instant readInstant(ResultSet rs, String column) throws SQLException;

    default void bindNullableString(PreparedStatement ps, int index, String value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.VARCHAR);
        } else {
            ps.setString(index, value);
        }
    }

    default void bindNullableBytes(PreparedStatement ps, int index, byte[] value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.BINARY);
        } else {
            ps.setBytes(index, value);
        }
    }

    /**
     * 绑定新建 PENDING 任务插入语句的 11 个通用参数（双库列顺序与语义一致）。
     */
    default void bindInsertParameters(
            PreparedStatement ps,
            UUID taskId,
            byte[] eventTypeBytes,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark,
            Instant scheduledAt,
            int maxAttempts,
            Instant dbNow) throws SQLException {
        bindUuid(ps, 1, taskId);
        ps.setBytes(2, eventTypeBytes);
        bindNullableString(ps, 3, businessKey);
        bindNullableBytes(ps, 4, activeKey);
        ps.setString(5, payload);
        bindNullableString(ps, 6, remark);
        bindInstant(ps, 7, scheduledAt);
        bindInstant(ps, 8, scheduledAt);
        ps.setInt(9, maxAttempts);
        bindInstant(ps, 10, dbNow);
        bindInstant(ps, 11, dbNow);
    }

    // ==================== 2. 数据库 UTC 时间查询 ====================

    Instant queryDbNow(Connection conn, StatementConfigurator timeoutConfigurator) throws SQLException;

    // ==================== 3. 会话/事务超时设置与恢复 ====================

    String readOnlySqlTimeoutSource();

    DeferXTaskRepository.TxTimeoutScope applyWorkerTxTimeouts(
            DataSource dataSource,
            Connection conn,
            DeferXDbTimeouts dbTimeouts,
            DeferXDbTimeouts.ConnectionTimeoutInfo connInfo,
            StatementConfigurator timeoutConfigurator) throws SQLException;

    // ==================== 4. 活跃唯一冲突插入 ====================

    boolean insertPendingTask(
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
            StatementConfigurator timeoutConfigurator) throws SQLException;

    // ==================== 5. 具名方言 SQL 集合 ====================

    String findTerminalFailedByIdSql();

    String findActiveByIdSql();

    String findActiveByKeySql();

    String findActiveIdByKeySql();

    String findMutationByIdSql();

    String lockMutationByIdSql();

    String cancelPendingSql();

    String rescheduleFirstWaitSql();

    String rescheduleBackoffSql();

    String listDueSql();

    String lockByIdForUpdateSql();

    String markClaimedSql();

    String markSuccessSql();

    String markLeaseRenewedSql();

    String listExpiredProcessingSql();

    String markExpiredPendingSql();

    String markExpiredFailedSql();

    String markRetryPendingSql();

    String markTerminalFailedSql();

    String listFinishedSql();

    String buildDeleteFinishedSql(int idCount);
}
