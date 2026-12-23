package io.github.codingox.deferx.internal.jdbc;

import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * DeferX 解析并核验通过的唯一匹配 JDBC 资源集合。
 *
 * <p>{@code transactionDataSource} 为本地事务管理器实际绑定的 {@link DataSource} 引用，
 * {@code DeferXTaskRepository} 必须使用它调用 {@code DataSourceUtils.getConnection}，
 * 以保证与 {@code TransactionSynchronizationManager} 的资源键完全一致。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public record DeferXJdbcResources(
        String dataSourceBeanName,
        DataSource dataSource,
        DataSource transactionDataSource,
        String transactionManagerBeanName,
        PlatformTransactionManager transactionManager,
        DeferXDatabaseDialect dialect
) {
}
