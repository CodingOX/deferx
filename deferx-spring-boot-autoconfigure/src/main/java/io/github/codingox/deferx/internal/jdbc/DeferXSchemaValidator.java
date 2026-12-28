package io.github.codingox.deferx.internal.jdbc;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;

/**
 * 数据库方言识别与 {@code deferx_task} 只读存在性校验器。
 *
 * <p>严禁自动建表或执行任何 DDL；只通过元数据识别方言，并用零行只读 SELECT 校验表及 19 列存在。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DeferXSchemaValidator {

    private static final String SCHEMA_PROBE_SQL = """
            SELECT id, event_type, business_key, active_key, payload, remark,
                   status, scheduled_at, execute_at, attempts, max_attempts,
                   claim_token, claimed_at, lease_until, execution_deadline,
                   last_error, created_at, updated_at, finished_at
            FROM deferx_task
            WHERE 1 = 0
            """;

    private DeferXSchemaValidator() {
    }

    /**
     * 探测数据库方言并校验 {@code deferx_task} 表与必需列是否存在。
     *
     * @param dataSource 目标数据源
     * @param beanName 数据源 Bean 名称（用于报错定位）
     * @return 识别出的数据库方言
     */
    public static DeferXDatabaseDialect detectDialectAndValidateSchema(DataSource dataSource, String beanName) {
        try (Connection connection = dataSource.getConnection()) {
            DatabaseMetaData meta = connection.getMetaData();
            String productName = meta.getDatabaseProductName();
            DeferXDatabaseDialect dialect = resolveDialect(productName, beanName);
            validateTableAndColumns(connection, dialect, beanName);
            return dialect;
        } catch (SQLException ex) {
            throw new IllegalStateException(
                    "DeferX 初始化探测 DataSource [" + beanName + "] 失败（请确认连接正常且已执行 deferx_task 权威 DDL）: " + ex.getMessage(),
                    ex
            );
        }
    }

    private static DeferXDatabaseDialect resolveDialect(String productName, String beanName) {
        String normalized = productName != null ? productName.toLowerCase(Locale.ROOT) : "";
        if (normalized.contains("mysql")) {
            return DeferXDatabaseDialect.MYSQL;
        }
        if (normalized.contains("postgresql")) {
            return DeferXDatabaseDialect.POSTGRESQL;
        }
        throw new IllegalStateException(String.format(
                "DeferX 不支持的数据库方言 [%s] (DataSource Bean: %s)；V1 仅支持 MySQL (5.7.44+) 与 PostgreSQL (15+)",
                productName, beanName
        ));
    }

    private static void validateTableAndColumns(
            Connection connection,
            DeferXDatabaseDialect dialect,
            String beanName) {
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(SCHEMA_PROBE_SQL)) {
            rs.next();
        } catch (SQLException ex) {
            throw new IllegalStateException(String.format(
                    "DeferX 校验任务表 deferx_task 失败 (方言: %s, DataSource Bean: %s)；Starter 不会自动建表，请先执行仓库权威 DDL 脚本 docs/sql/deferx-%s.sql。原因: %s",
                    dialect,
                    beanName,
                    dialect == DeferXDatabaseDialect.MYSQL ? "mysql" : "postgresql",
                    ex.getMessage()
            ), ex);
        }
    }
}
