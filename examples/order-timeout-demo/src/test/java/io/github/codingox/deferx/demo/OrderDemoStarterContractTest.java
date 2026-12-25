package io.github.codingox.deferx.demo;

import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootVersion;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.util.ClassUtils;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * 示范工程 L1 契约与错误矩阵测试（无 Docker）：
 * <ul>
 *     <li>类路径不含 Redis 客户端与 Kotlin 运行时；</li>
 *     <li>{@code deferx.enabled=false} 下零探测且全部 10 个调度方法明确失败；</li>
 *     <li>7 类启动配置错误矩阵均快速失败并给出明确错误原因。</li>
 * </ul>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@Timeout(60)
class OrderDemoStarterContractTest {

    @Test
    void shouldPrintRuntimeVersionsAndExcludeRedisAndKotlinFromClasspath() {
        String javaVersion = System.getProperty("java.version");
        String bootVersion = SpringBootVersion.getVersion();
        System.out.printf("[Demo-L1 元信息] java.version=%s | spring-boot=%s%n", javaVersion, bootVersion);

        ClassLoader cl = getClass().getClassLoader();
        List<String> forbiddenClasses = List.of(
                "org.springframework.data.redis.connection.RedisConnectionFactory",
                "io.lettuce.core.RedisClient",
                "redis.clients.jedis.Jedis",
                "org.redisson.api.RedissonClient",
                "kotlin.Unit"
        );
        for (String className : forbiddenClasses) {
            assertThat(ClassUtils.isPresent(className, cl))
                    .as("示范工程类路径不得包含 %s", className)
                    .isFalse();
        }
    }

    @Test
    void shouldZeroProbeAndFailAllTenSchedulerMethodsWhenGloballyDisabled() {
        ProbingDataSourceHolder.CALLS.set(0);
        try (ConfigurableApplicationContext ctx = startSuccess(
                OrderTimeoutDemoApplication.class,
                DisabledProbeConfig.class,
                "--spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
                "--deferx.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.cleanup.enabled=true",
                "--deferx.redis.enabled=true"
        )) {
            assertThat(ProbingDataSourceHolder.CALLS.get())
                    .as("deferx.enabled=false 时绝不能调用 DataSource.getConnection()")
                    .isZero();

            DeferXScheduler scheduler = ctx.getBean(DeferXScheduler.class);
            OrderTimeoutEvent event = new OrderTimeoutEvent("ORD-DISABLED-1", Instant.now().toEpochMilli());
            UUID randomId = UUID.randomUUID();
            Instant now = Instant.now();

            assertDisabled(() -> scheduler.schedule(event, now));
            assertDisabled(() -> scheduler.schedule(event, now, "r"));
            assertDisabled(() -> scheduler.schedule(event, Duration.ofSeconds(1)));
            assertDisabled(() -> scheduler.schedule(event, Duration.ofSeconds(1), "r"));
            assertDisabled(() -> scheduler.reschedule(randomId, now));
            assertDisabled(() -> scheduler.reschedule(OrderTimeoutEvent.class, "ORD-DISABLED-1", now));
            assertDisabled(() -> scheduler.cancel(randomId));
            assertDisabled(() -> scheduler.cancel(OrderTimeoutEvent.class, "ORD-DISABLED-1"));
            assertDisabled(() -> scheduler.find(randomId));
            assertDisabled(() -> scheduler.find(OrderTimeoutEvent.class, "ORD-DISABLED-1"));
        }
    }

    @Test
    void shouldFailFastOnConfigErrorMatrix() {
        // (a) deferx.redis.enabled=true 但缺 Redis 依赖
        Throwable missingRedis = startExpectingFailure(
                MinimalAutoConfigApp.class,
                StubPostgresConfig.class,
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=deferx:test:demo",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(missingRedis)).contains("RedisConnectionFactory");

        // (b) 缺 DataSource
        Throwable missingDs = startExpectingFailure(
                NoDataSourceApp.class,
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(missingDs)).contains("DataSource");

        // (c) 多 DataSource 候选歧义
        Throwable ambiguousDs = startExpectingFailure(
                MinimalAutoConfigApp.class,
                AmbiguousDataSourceConfig.class,
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(ambiguousDs)).contains("多个候选 DataSource");

        // (d) H2 不支持方言（真实 @SpringBootApplication）
        Throwable h2Dialect = startExpectingFailure(
                OrderTimeoutDemoApplication.class,
                "--spring.datasource.url=jdbc:h2:mem:deferx_demo_unsupported;DB_CLOSE_DELAY=-1",
                "--spring.datasource.driver-class-name=org.h2.Driver",
                "--spring.datasource.username=sa",
                "--spring.datasource.password=",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(h2Dialect)).contains("不支持的数据库方言").contains("H2");

        // (e) 重复 @DeferXListener
        Throwable dupListener = startExpectingFailure(
                MinimalAutoConfigApp.class,
                DuplicateListenerConfig.class,
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(dupListener)).contains("demo.dup");

        // (f) 缺 @DeferXType 注解事件
        Throwable missingType = startExpectingFailure(
                MinimalAutoConfigApp.class,
                MissingTypeListenerConfig.class,
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(missingType)).contains("@DeferXType");

        // (g1) 非法参数：deferx.worker.concurrency=0
        Throwable badConcurrency = startExpectingFailure(
                MinimalAutoConfigApp.class,
                StubPostgresConfig.class,
                "--deferx.worker.enabled=true",
                "--deferx.worker.concurrency=0",
                "--deferx.cleanup.enabled=false"
        );
        assertThat(flattenMessages(badConcurrency)).contains("concurrency");

        // (g2) 非法参数：deferx.cleanup.failed-retention=invalid
        Throwable badRetention = startExpectingFailure(
                MinimalAutoConfigApp.class,
                StubPostgresConfig.class,
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=true",
                "--deferx.cleanup.failed-retention=invalid"
        );
        assertThat(flattenMessages(badRetention)).contains("failed-retention");
    }

    private static void assertDisabled(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deferx.enabled=false");
    }

    private static ConfigurableApplicationContext startSuccess(
            Class<?> primary, Class<?> extra, String... args) {
        SpringApplication app = new SpringApplication(primary, extra);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(args);
    }

    private static Throwable startExpectingFailure(Class<?> primary, String... args) {
        SpringApplication app = new SpringApplication(primary);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ignored = app.run(args)) {
            fail("期望应用启动失败，但实际启动成功");
            return null;
        } catch (Throwable ex) {
            return ex;
        }
    }

    private static Throwable startExpectingFailure(Class<?> primary, Class<?> extra, String... args) {
        SpringApplication app = new SpringApplication(primary, extra);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ignored = app.run(args)) {
            fail("期望应用启动失败，但实际启动成功");
            return null;
        } catch (Throwable ex) {
            return ex;
        }
    }

    private static String flattenMessages(Throwable ex) {
        StringBuilder sb = new StringBuilder();
        Throwable cur = ex;
        while (cur != null) {
            if (cur.getMessage() != null) {
                sb.append(cur.getMessage()).append(" | ");
            }
            cur = cur.getCause();
        }
        return sb.toString();
    }

    private static DataSource createStubPostgresDataSource() {
        ClassLoader cl = OrderDemoStarterContractTest.class.getClassLoader();
        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(cl, new Class<?>[]{ResultSet.class}, (p, m, a) -> {
            if ("next".equals(m.getName())) {
                return false;
            }
            if ("isClosed".equals(m.getName())) {
                return false;
            }
            if ("toString".equals(m.getName())) {
                return "StubEmptyResultSet";
            }
            return defaultReturn(m.getReturnType());
        });
        Statement stmt = (Statement) Proxy.newProxyInstance(cl, new Class<?>[]{Statement.class}, (p, m, a) -> {
            if ("executeQuery".equals(m.getName())) {
                return emptyRs;
            }
            if ("toString".equals(m.getName())) {
                return "StubStatement";
            }
            return defaultReturn(m.getReturnType());
        });
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                cl, new Class<?>[]{DatabaseMetaData.class}, (p, m, a) -> {
                    if ("getDatabaseProductName".equals(m.getName())) {
                        return "PostgreSQL";
                    }
                    if ("toString".equals(m.getName())) {
                        return "StubPgMetaData";
                    }
                    return defaultReturn(m.getReturnType());
                });
        Connection conn = (Connection) Proxy.newProxyInstance(cl, new Class<?>[]{Connection.class}, (p, m, a) -> {
            return switch (m.getName()) {
                case "getMetaData" -> meta;
                case "createStatement" -> stmt;
                case "isClosed" -> false;
                case "toString" -> "StubPgConnection";
                default -> defaultReturn(m.getReturnType());
            };
        });
        return (DataSource) Proxy.newProxyInstance(cl, new Class<?>[]{DataSource.class}, (p, m, a) -> {
            if ("getConnection".equals(m.getName())) {
                return conn;
            }
            if ("toString".equals(m.getName())) {
                return "StubPgDataSource";
            }
            return defaultReturn(m.getReturnType());
        });
    }

    private static Object defaultReturn(Class<?> returnType) {
        if (!returnType.isPrimitive()) {
            return null;
        }
        if (returnType == boolean.class) {
            return false;
        }
        if (returnType == int.class) {
            return 0;
        }
        if (returnType == long.class) {
            return 0L;
        }
        if (returnType == short.class) {
            return (short) 0;
        }
        if (returnType == byte.class) {
            return (byte) 0;
        }
        if (returnType == double.class) {
            return 0.0d;
        }
        if (returnType == float.class) {
            return 0.0f;
        }
        if (returnType == char.class) {
            return '\0';
        }
        return null;
    }

    static final class ProbingDataSourceHolder {
        static final AtomicInteger CALLS = new AtomicInteger();
    }

    // 显式不标注 @Configuration，避免被同包的 @SpringBootApplication 组件扫描误注册
    static class DisabledProbeConfig {
        @Bean
        DataSource probingDataSource() {
            return (DataSource) Proxy.newProxyInstance(
                    OrderDemoStarterContractTest.class.getClassLoader(),
                    new Class<?>[]{DataSource.class},
                    (p, m, a) -> {
                        if ("getConnection".equals(m.getName())) {
                            ProbingDataSourceHolder.CALLS.incrementAndGet();
                            throw new AssertionError("deferx.enabled=false 时不得探测 DataSource");
                        }
                        if ("toString".equals(m.getName())) {
                            return "ProbingDataSource";
                        }
                        return defaultReturn(m.getReturnType());
                    });
        }
    }

    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class,
            SqlInitializationAutoConfiguration.class
    })
    static class MinimalAutoConfigApp {
    }

    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class,
            SqlInitializationAutoConfiguration.class
    })
    static class NoDataSourceApp {
    }

    static class StubPostgresConfig {
        @Bean
        DataSource stubDataSource() {
            return createStubPostgresDataSource();
        }

        @Bean
        PlatformTransactionManager stubTxManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }
    }

    static class AmbiguousDataSourceConfig {
        @Bean
        DataSource firstDataSource() {
            return createStubPostgresDataSource();
        }

        @Bean
        DataSource secondDataSource() {
            return createStubPostgresDataSource();
        }

        @Bean
        PlatformTransactionManager txManager(DataSource firstDataSource) {
            return new DataSourceTransactionManager(firstDataSource);
        }
    }

    @DeferXType("demo.dup")
    record DuplicateEvent(String id) {
    }

    record UntypedEvent(String id) {
    }

    static class DuplicateListenerConfig {
        @Bean
        DataSource stubDataSource() {
            return createStubPostgresDataSource();
        }

        @Bean
        PlatformTransactionManager stubTxManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        DupListenerA listenerA() {
            return new DupListenerA();
        }

        @Bean
        DupListenerB listenerB() {
            return new DupListenerB();
        }
    }

    static class DupListenerA {
        @DeferXListener
        public void onDup(DuplicateEvent event) {
        }
    }

    static class DupListenerB {
        @DeferXListener
        public void onDup(DuplicateEvent event) {
        }
    }

    static class MissingTypeListenerConfig {
        @Bean
        DataSource stubDataSource() {
            return createStubPostgresDataSource();
        }

        @Bean
        PlatformTransactionManager stubTxManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        MissingTypeListener missingTypeListener() {
            return new MissingTypeListener();
        }
    }

    static class MissingTypeListener {
        @DeferXListener
        public void onUntyped(UntypedEvent event) {
        }
    }
}
