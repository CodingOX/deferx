package io.github.codingox.deferx.bench;

import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.Locale;

/**
 * 双库方言探测与差异 SQL 封装（仅支持 MySQL 与 PostgreSQL）。
 *
 * <p>探测失败时直接抛出异常，严禁静默缓存默认值或降级假定某种方言。</p>
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@Component
public class BenchDatabaseSupport {

    private final DataSource dataSource;
    private volatile Dialect cachedDialect;

    public BenchDatabaseSupport(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * 返回当前数据源方言；仅在探测成功后缓存。
     *
     * @return {@link Dialect#MYSQL} 或 {@link Dialect#POSTGRESQL}
     */
    public Dialect dialect() {
        Dialect existing = cachedDialect;
        if (existing != null) {
            return existing;
        }
        synchronized (this) {
            if (cachedDialect != null) {
                return cachedDialect;
            }
            Dialect detected = probeDialect();
            cachedDialect = detected;
            return detected;
        }
    }

    private Dialect probeDialect() {
        try (Connection conn = dataSource.getConnection()) {
            DatabaseMetaData meta = conn.getMetaData();
            String productName = meta.getDatabaseProductName();
            if (productName == null || productName.isBlank()) {
                throw new IllegalStateException("无法识别数据库方言：databaseProductName 为空");
            }
            String lower = productName.toLowerCase(Locale.ROOT);
            if (lower.contains("mysql") || lower.contains("mariadb")) {
                return Dialect.MYSQL;
            }
            if (lower.contains("postgres")) {
                return Dialect.POSTGRESQL;
            }
            throw new IllegalStateException("压测靶场仅支持 MySQL 与 PostgreSQL，实际检测到: " + productName);
        } catch (SQLException ex) {
            throw new IllegalStateException("探测数据库方言失败", ex);
        }
    }

    /**
     * 返回 demo 专属幂等台账建表 DDL（严禁创建 {@code deferx_task}）。
     */
    public String createLedgerTableSql() {
        return switch (dialect()) {
            case MYSQL -> """
                    CREATE TABLE bench_execution_ledger (
                        execution_id VARCHAR(36) NOT NULL PRIMARY KEY,
                        event_type VARCHAR(64) NOT NULL,
                        batch_id VARCHAR(64) NOT NULL,
                        seq BIGINT NOT NULL,
                        attempt INT NOT NULL,
                        executed_at DATETIME(3) NOT NULL
                    ) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4
                    """;
            case POSTGRESQL -> """
                    CREATE TABLE bench_execution_ledger (
                        execution_id VARCHAR(36) PRIMARY KEY,
                        event_type VARCHAR(64) NOT NULL,
                        batch_id VARCHAR(64) NOT NULL,
                        seq BIGINT NOT NULL,
                        attempt INTEGER NOT NULL,
                        executed_at TIMESTAMPTZ(3) NOT NULL
                    )
                    """;
        };
    }

    /**
     * 返回幂等写入 {@code bench_execution_ledger} 的方言 SQL。
     */
    public String insertLedgerIdempotentSql() {
        return switch (dialect()) {
            case MYSQL -> """
                    INSERT IGNORE INTO bench_execution_ledger
                        (execution_id, event_type, batch_id, seq, attempt, executed_at)
                    VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(3))
                    """;
            case POSTGRESQL -> """
                    INSERT INTO bench_execution_ledger
                        (execution_id, event_type, batch_id, seq, attempt, executed_at)
                    VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP(3))
                    ON CONFLICT (execution_id) DO NOTHING
                    """;
        };
    }

    /**
     * 返回查询到期未领取积压数量的 SQL（使用 DB UTC 当前时间）。
     */
    public String dueBacklogCountSql() {
        return switch (dialect()) {
            case MYSQL -> "SELECT COUNT(*) FROM deferx_task WHERE `status` = 0 AND execute_at <= UTC_TIMESTAMP(3)";
            case POSTGRESQL -> "SELECT COUNT(*) FROM deferx_task WHERE status = 0 AND execute_at <= CURRENT_TIMESTAMP(3)";
        };
    }

    /**
     * 返回查询最老到期积压延迟（毫秒）的 SQL；无积压时返回 0。
     */
    public String oldestDueLagMsSql() {
        return switch (dialect()) {
            case MYSQL -> """
                    SELECT COALESCE(
                        GREATEST(TIMESTAMPDIFF(MICROSECOND, MIN(execute_at), UTC_TIMESTAMP(3)) DIV 1000, 0),
                        0
                    )
                    FROM deferx_task
                    WHERE `status` = 0 AND execute_at <= UTC_TIMESTAMP(3)
                    """;
            case POSTGRESQL -> """
                    SELECT COALESCE(
                        GREATEST(CAST(FLOOR(EXTRACT(EPOCH FROM (CURRENT_TIMESTAMP(3) - MIN(execute_at))) * 1000) AS BIGINT), 0),
                        0
                    )
                    FROM deferx_task
                    WHERE status = 0 AND execute_at <= CURRENT_TIMESTAMP(3)
                    """;
        };
    }

    /**
     * 支持的数据库方言枚举。
     */
    public enum Dialect {
        MYSQL("mysql"),
        POSTGRESQL("postgresql");

        private final String label;

        Dialect(String label) {
            this.label = label;
        }

        public String label() {
            return label;
        }
    }
}
