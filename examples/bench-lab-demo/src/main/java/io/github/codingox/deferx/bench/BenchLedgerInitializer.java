package io.github.codingox.deferx.bench;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * 压测靶场幂等台账初始化器。
 *
 * <p>仅负责在缺失时按数据库方言创建靶场专属的 {@code bench_execution_ledger} 表；
 * <strong>严禁自动创建 {@code deferx_task}</strong>，保持权威 DDL 为唯一建表来源。</p>
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@Component
public class BenchLedgerInitializer implements InitializingBean {

    private static final Logger log = LoggerFactory.getLogger(BenchLedgerInitializer.class);
    private static final String LEDGER_TABLE = "bench_execution_ledger";

    private final DataSource dataSource;
    private final BenchDatabaseSupport databaseSupport;

    public BenchLedgerInitializer(DataSource dataSource, BenchDatabaseSupport databaseSupport) {
        this.dataSource = dataSource;
        this.databaseSupport = databaseSupport;
    }

    @Override
    public void afterPropertiesSet() throws Exception {
        BenchDatabaseSupport.Dialect dialect = databaseSupport.dialect();
        try (Connection conn = dataSource.getConnection()) {
            if (tableExists(conn, dialect)) {
                return;
            }
            try (Statement stmt = conn.createStatement()) {
                stmt.execute(databaseSupport.createLedgerTableSql());
                log.info("已初始化靶场幂等台账表 {} (dialect={})", LEDGER_TABLE, dialect.label());
            } catch (SQLException ex) {
                // 双副本并发启动时另一副本可能已完成建表，复核存在性后放行
                if (tableExists(conn, dialect)) {
                    log.info("并发启动期间幂等台账表 {} 已存在，跳过创建", LEDGER_TABLE);
                    return;
                }
                throw ex;
            }
        }
    }

    private boolean tableExists(Connection conn, BenchDatabaseSupport.Dialect dialect) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String schema = dialect == BenchDatabaseSupport.Dialect.MYSQL ? null : conn.getSchema();
        try (ResultSet rs = meta.getTables(conn.getCatalog(), schema, LEDGER_TABLE, new String[]{"TABLE"})) {
            return rs.next();
        }
    }
}
