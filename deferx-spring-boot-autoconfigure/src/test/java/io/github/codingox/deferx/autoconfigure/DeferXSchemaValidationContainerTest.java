package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * 双库（MySQL 5.7.44 + PostgreSQL 15）缺表报错且不自动建表、加载权威 DDL 后正常装配测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class DeferXSchemaValidationContainerTest {

    private static MySQLContainer<?> mysql;
    private static PostgreSQLContainer<?> postgres;

    @BeforeAll
    @Timeout(240)
    static void startDatabases() {
        mysql = BaselineDatabaseContainers.newMySqlContainer();
        mysql.start();
        postgres = BaselineDatabaseContainers.newPostgresContainer();
        postgres.start();
    }

    @AfterAll
    static void stopDatabases() {
        if (mysql != null) {
            mysql.stop();
        }
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    void shouldFailOnMissingTableWithoutAutoCreatingAndStartAfterAuthoritativeDdlOnMySql() throws SQLException {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
        ds.setDriverClassName(mysql.getDriverClassName());
        DbHolder.dataSource = ds;

        try (Connection conn = ds.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(mysql, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog("MySQL-SchemaCheck", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
        }

        // 1. 空库启动必须明确报缺少 deferx_task
        Throwable missingErr = runExpectingFailure(RealDatabaseApp.class);
        assertThat(flattenMessages(missingErr).toLowerCase(Locale.ROOT)).contains("deferx_task");

        // 2. 独立连接确认仍不存在 deferx_task（绝不自动建表）
        assertThat(tableExists(ds, "deferx_task")).isFalse();

        // 3. 加载权威 DDL 后必须成功装配且无需 Redis
        try (Connection conn = ds.getConnection()) {
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }
        try (ConfigurableApplicationContext ctx = runSuccess(RealDatabaseApp.class)) {
            assertThat(ctx.isActive()).isTrue();
            assertThat(ctx.getBean(DeferXScheduler.class)).isNotNull();
        }
    }

    @Test
    void shouldFailOnMissingTableWithoutAutoCreatingAndStartAfterAuthoritativeDdlOnPostgres() throws SQLException {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        ds.setDriverClassName(postgres.getDriverClassName());
        DbHolder.dataSource = ds;

        try (Connection conn = ds.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(postgres, conn, "SELECT version()");
            System.out.println(snap.formatForLog("PG-SchemaCheck", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
        }

        Throwable missingErr = runExpectingFailure(RealDatabaseApp.class);
        assertThat(flattenMessages(missingErr).toLowerCase(Locale.ROOT)).contains("deferx_task");

        assertThat(tableExists(ds, "deferx_task")).isFalse();

        try (Connection conn = ds.getConnection()) {
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
        }
        try (ConfigurableApplicationContext ctx = runSuccess(RealDatabaseApp.class)) {
            assertThat(ctx.isActive()).isTrue();
            assertThat(ctx.getBean(DeferXScheduler.class)).isNotNull();
        }
    }

    private static boolean tableExists(DataSource ds, String tableName) throws SQLException {
        try (Connection conn = ds.getConnection()) {
            try (ResultSet rs = conn.getMetaData().getTables(conn.getCatalog(), null, tableName, new String[]{"TABLE"})) {
                if (rs.next()) {
                    return true;
                }
            }
            try (ResultSet rs = conn.getMetaData().getTables(conn.getCatalog(), null, tableName.toUpperCase(Locale.ROOT), new String[]{"TABLE"})) {
                return rs.next();
            }
        }
    }

    private static ConfigurableApplicationContext runSuccess(Class<?> config) {
        SpringApplication app = new SpringApplication(config);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false");
    }

    private static Throwable runExpectingFailure(Class<?> config) {
        SpringApplication app = new SpringApplication(config);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext ctx = null;
        try {
            ctx = app.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false");
        } catch (Throwable ex) {
            return ex;
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }
        fail("缺表时应用不得静默启动");
        return null;
    }

    private static String flattenMessages(Throwable root) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = root;
        while (cur != null) {
            sb.append(cur.getClass().getName()).append(": ").append(cur.getMessage()).append('\n');
            cur = cur.getCause();
        }
        return sb.toString();
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class RealDatabaseApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        Object listener(DeferXScheduler scheduler) {
            return new Object() {
                @DeferXListener
                public void onTimeout(OrderTimeoutEvent event) {
                    if (scheduler == null) {
                        throw new IllegalStateException();
                    }
                }
            };
        }
    }
}
