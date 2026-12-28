package io.github.codingox.deferx.internal.jdbc;

/**
 * DeferX V1 支持的数据库方言。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public enum DeferXDatabaseDialect {
    /** MySQL 5.7 / 8.0（InnoDB）。 */
    MYSQL,
    /** PostgreSQL 15。 */
    POSTGRESQL
}
