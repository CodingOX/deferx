package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.internal.cleanup.DeferXCleanup;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * Worker 与 Redis 配置校验、缺依赖启动失败与默认自启 L1 单元测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXWorkerAndRedisConfigTest {

    @Test
    void shouldFailStartupWhenRedisEnabledButSpringDataRedisClassMissing() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withClassLoader(new FilteredClassLoader(
                        "org.springframework.data.redis.connection.RedisConnectionFactory"))
                .withPropertyValues(
                        "deferx.enabled=true",
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:missing-class",
                        "deferx.worker.enabled=false"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure())
                            .as("deferx.redis.enabled=true 且缺 spring-data-redis 时不得静默降级")
                            .isNotNull();
                    String msg = flattenMessages(context.getStartupFailure());
                    assertThat(msg)
                            .contains("deferx.redis.enabled=true")
                            .contains("RedisConnectionFactory");
                });
    }

    @Test
    void shouldFailStartupWhenRedisEnabledButNoRedisConnectionFactoryBean() {
        Throwable error = runExpectingFailure(
                StubJdbcApp.class,
                "--deferx.enabled=true",
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=deferx:test:no-factory",
                "--deferx.worker.enabled=false"
        );
        assertThat(error)
                .as("deferx.redis.enabled=true 但缺失 RedisConnectionFactory Bean 时必须启动失败")
                .isNotNull();
        assertThat(flattenMessages(error))
                .contains("RedisConnectionFactory");
    }

    @Test
    void shouldFailStartupWhenRedisEnabledButPrefixBlank() {
        Throwable error = runExpectingFailure(
                StubJdbcAndRedisApp.class,
                "--deferx.enabled=true",
                "--deferx.redis.enabled=true",
                "--deferx.redis.prefix=   ",
                "--deferx.worker.enabled=false"
        );
        assertThat(error)
                .as("deferx.redis.enabled=true 且 prefix 为空白时必须启动失败")
                .isNotNull();
        String msg = flattenMessages(error);
        assertThat(msg).contains("deferx.redis.prefix");
        assertThat(msg).doesNotContain("本切片");
    }

    @Test
    void resolvesPrefixFromOneActiveProfileAndApplicationName() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcAndRedisApp.class)
                .withPropertyValues("deferx.redis.enabled=true", "deferx.worker.enabled=false",
                        "spring.application.name=orders", "spring.profiles.active=staging")
                .run(context -> {
                    assertThat(context.getStartupFailure()).as("reliable automatic Redis prefix").isNull();
                    assertThat(context.getBean(io.github.codingox.deferx.internal.redis.LuaDeferXRedisIndex.class)
                            .wakeChannel()).isEqualTo("deferx:staging:orders:wake");
                });
    }

    @Test
    void rejectsAmbiguousEnvironmentAndRedisFactories() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcAndRedisApp.class)
                .withPropertyValues("deferx.redis.enabled=true", "deferx.worker.enabled=false",
                        "spring.application.name=orders", "spring.profiles.active=blue,green")
                .run(context -> assertThat(flattenMessages(context.getStartupFailure()))
                        .contains("deferx.redis.prefix"));

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcAndRedisApp.class)
                .withBean("secondaryRedisFactory", RedisConnectionFactory.class,
                        () -> org.mockito.Mockito.mock(RedisConnectionFactory.class))
                .withPropertyValues("deferx.redis.enabled=true", "deferx.worker.enabled=false",
                        "deferx.redis.prefix=explicit")
                .run(context -> assertThat(flattenMessages(context.getStartupFailure()))
                        .contains("RedisConnectionFactory", "secondaryRedisFactory"));
    }

    @Test
    void shouldRejectInvalidWorkerAndExecutionPropertiesAtStartup() {
        String[][] invalidCases = {
                {"--deferx.worker.concurrency=0"},
                {"--deferx.worker.concurrency=-1"},
                {"--deferx.execution.lease-duration=0s"},
                {"--deferx.execution.max-duration=10s"},
                {"--deferx.worker.scan-interval=0s"},
                {"--deferx.worker.shutdown-timeout=-1s"}
        };
        for (String[] extraArgs : invalidCases) {
            String[] args = new String[extraArgs.length + 1];
            args[0] = "--deferx.redis.enabled=false";
            System.arraycopy(extraArgs, 0, args, 1, extraArgs.length);
            Throwable error = runExpectingFailure(StubJdbcApp.class, args);
            assertThat(error)
                    .as("非法配置 %s 应在启动期失败", String.join(",", extraArgs))
                    .isNotNull();
            assertThat(hasCauseOfType(error, IllegalStateException.class))
                    .as("非法配置 %s 应抛 IllegalStateException，实际：%s",
                            String.join(",", extraArgs), flattenMessages(error))
                    .isTrue();
        }
    }

    @Test
    void shouldRejectInvalidGlobalRetryPropertiesAtStartup() {
        String[][] invalidCases = {
                {"deferx.retry.max-attempts=0", "deferx.retry.max-attempts"},
                {"deferx.retry.max-attempts=-1", "deferx.retry.max-attempts"},
                {"deferx.retry.initial-backoff=0s", "deferx.retry.initial-backoff"},
                {"deferx.retry.initial-backoff=-1s", "deferx.retry.initial-backoff"},
                {"deferx.retry.max-backoff=0s", "deferx.retry.max-backoff"},
                {"deferx.retry.max-backoff=-1s", "deferx.retry.max-backoff"},
                {"deferx.retry.initial-backoff=2m", "deferx.retry.initial-backoff"}
        };
        for (String[] item : invalidCases) {
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                    .withUserConfiguration(StubJdbcOnlyBeans.class)
                    .withPropertyValues(
                            "deferx.redis.enabled=false",
                            "deferx.worker.enabled=false",
                            "deferx.cleanup.enabled=false",
                            item[0]
                    )
                    .run(context -> {
                        assertThat(context.getStartupFailure())
                                .as("非法全局重试配置 %s 应在启动期失败", item[0])
                                .isNotNull();
                        assertThat(hasCauseOfType(context.getStartupFailure(), IllegalStateException.class))
                                .as("非法全局重试配置 %s 应抛 IllegalStateException，实际：%s",
                                        item[0], flattenMessages(context.getStartupFailure()))
                                .isTrue();
                        assertThat(flattenMessages(context.getStartupFailure()))
                                .contains(item[1]);
                    });
        }

        // 显式 null 退避值：确认 DeferXWorker 构造期不会抢先抛 NPE，而在启动校验阶段报明确 IllegalStateException
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean("nullInitialBackoffCustomizer", org.springframework.beans.factory.config.BeanPostProcessor.class,
                        () -> new org.springframework.beans.factory.config.BeanPostProcessor() {
                            @Override
                            public Object postProcessAfterInitialization(Object bean, String beanName) {
                                if (bean instanceof DeferXProperties props) {
                                    props.getRetry().setInitialBackoff(null);
                                }
                                return bean;
                            }
                        })
                .withPropertyValues("deferx.redis.enabled=false", "deferx.worker.enabled=false", "deferx.cleanup.enabled=false")
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNotNull();
                    assertThat(hasCauseOfType(context.getStartupFailure(), IllegalStateException.class)).isTrue();
                    assertThat(hasCauseOfType(context.getStartupFailure(), NullPointerException.class)).isFalse();
                    assertThat(flattenMessages(context.getStartupFailure())).contains("deferx.retry.initial-backoff");
                });

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean("nullMaxBackoffCustomizer", org.springframework.beans.factory.config.BeanPostProcessor.class,
                        () -> new org.springframework.beans.factory.config.BeanPostProcessor() {
                            @Override
                            public Object postProcessAfterInitialization(Object bean, String beanName) {
                                if (bean instanceof DeferXProperties props) {
                                    props.getRetry().setMaxBackoff(null);
                                }
                                return bean;
                            }
                        })
                .withPropertyValues("deferx.redis.enabled=false", "deferx.worker.enabled=false", "deferx.cleanup.enabled=false")
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNotNull();
                    assertThat(hasCauseOfType(context.getStartupFailure(), IllegalStateException.class)).isTrue();
                    assertThat(hasCauseOfType(context.getStartupFailure(), NullPointerException.class)).isFalse();
                    assertThat(flattenMessages(context.getStartupFailure())).contains("deferx.retry.max-backoff");
                });
    }

    @Test
    void shouldAllowSubMillisecondPositiveScanIntervalAtStartup() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withPropertyValues(
                        "deferx.redis.enabled=false",
                        "deferx.worker.enabled=false",
                        "deferx.cleanup.enabled=false",
                        "deferx.worker.scan-interval=PT0.0005S"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure())
                            .as("正时长亚毫秒 scan-interval 符合文档契约，启动应通过")
                            .isNull();
                    assertThat(context.getBean(DeferXWorker.class)).isNotNull();
                });
    }

    @Test
    void shouldRejectInvalidCleanupPropertiesAtStartup() {
        String[][] invalidCases = {
                {"--deferx.cleanup.interval=0s"},
                {"--deferx.cleanup.interval=-1s"},
                {"--deferx.cleanup.interval=PT0.0005S"},
                {"--deferx.cleanup.success-retention=0s"},
                {"--deferx.cleanup.success-retention=PT0.0005S"},
                {"--deferx.cleanup.cancelled-retention=-1s"},
                {"--deferx.cleanup.failed-retention=0s"},
                {"--deferx.cleanup.failed-retention=-1s"},
                {"--deferx.cleanup.failed-retention=PT0.0005S"},
                {"--deferx.cleanup.failed-retention=bogus"}
        };
        for (String[] extraArgs : invalidCases) {
            String[] args = new String[extraArgs.length + 2];
            args[0] = "--deferx.redis.enabled=false";
            args[1] = "--deferx.worker.enabled=false";
            System.arraycopy(extraArgs, 0, args, 2, extraArgs.length);
            Throwable error = runExpectingFailure(StubJdbcApp.class, args);
            assertThat(error)
                    .as("非法清理配置 %s 应在启动期失败", String.join(",", extraArgs))
                    .isNotNull();
            assertThat(hasCauseOfType(error, IllegalStateException.class))
                    .as("非法清理配置 %s 应抛 IllegalStateException，实际：%s",
                            String.join(",", extraArgs), flattenMessages(error))
                    .isTrue();
        }
    }

    @Test
    void shouldAutoStartCleanupByDefaultAndKeepItIndependentOfWorker() {
        SpringApplication app = new SpringApplication(StubJdbcApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false")) {
            DeferXWorker worker = ctx.getBean(DeferXWorker.class);
            DeferXCleanup cleanup = ctx.getBean(DeferXCleanup.class);
            assertThat(worker.isAutoStartup())
                    .as("显式关闭 Worker 时不得自动启动领取循环")
                    .isFalse();
            assertThat(worker.isRunning()).isFalse();
            assertThat(cleanup.isAutoStartup())
                    .as("省略 deferx.cleanup.enabled 时默认应自动启动清理")
                    .isTrue();
            assertThat(cleanup.isRunning())
                    .as("Worker 关闭不得连带停掉清理")
                    .isTrue();
        }
    }

    @Test
    void shouldNotStartCleanupWhenCleanupDisabled() {
        SpringApplication app = new SpringApplication(StubJdbcApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false")) {
            DeferXCleanup cleanup = ctx.getBean(DeferXCleanup.class);
            assertThat(cleanup.isAutoStartup()).isFalse();
            assertThat(cleanup.isRunning()).isFalse();
        }
    }

    @Test
    void shouldKeepWorkerRunningWhenOnlyCleanupIsDisabled() {
        SpringApplication app = new SpringApplication(StubJdbcApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.cleanup.enabled=false")) {
            DeferXWorker worker = ctx.getBean(DeferXWorker.class);
            DeferXCleanup cleanup = ctx.getBean(DeferXCleanup.class);
            assertThat(worker.isAutoStartup())
                    .as("仅关闭清理时 Worker 默认应自动启动")
                    .isTrue();
            assertThat(worker.isRunning()).isTrue();
            assertThat(cleanup.isAutoStartup()).isFalse();
            assertThat(cleanup.isRunning()).isFalse();
        }
    }

    @Test
    void shouldAutoStartWorkerByDefaultWhenWorkerEnabledPropertyOmitted() {
        SpringApplication app = new SpringApplication(StubJdbcApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ctx = app.run("--deferx.redis.enabled=false")) {
            DeferXWorker worker = ctx.getBean(DeferXWorker.class);
            assertThat(worker.isAutoStartup())
                    .as("省略 deferx.worker.enabled 时默认应自动启动 Worker")
                    .isTrue();
            assertThat(worker.isRunning())
                    .as("应用启动后 Worker 应处于运行状态")
                    .isTrue();
        }
    }

    @Test
    void usesRedissonNativeWakeSubscriptionWhenFactoryIsRedissonConnectionFactory() {
        org.redisson.api.RedissonClient redissonClient = org.mockito.Mockito.mock(org.redisson.api.RedissonClient.class);
        org.redisson.api.RTopic topic = org.mockito.Mockito.mock(org.redisson.api.RTopic.class);
        org.mockito.Mockito.when(redissonClient.getTopic(
                "deferx:test:redisson:wake", org.redisson.client.codec.StringCodec.INSTANCE)).thenReturn(topic);
        org.springframework.data.redis.connection.RedisConnection connection =
                org.mockito.Mockito.mock(org.springframework.data.redis.connection.RedisConnection.class);
        org.mockito.Mockito.when(connection.getNativeConnection()).thenReturn(redissonClient);
        org.redisson.spring.data.connection.RedissonConnectionFactory redissonFactory =
                org.mockito.Mockito.mock(org.redisson.spring.data.connection.RedissonConnectionFactory.class);
        org.mockito.Mockito.when(redissonFactory.getConnection()).thenReturn(connection);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean(RedisConnectionFactory.class, () -> redissonFactory)
                .withPropertyValues(
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:redisson",
                        "deferx.worker.enabled=true",
                        "deferx.cleanup.enabled=false"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    var subscription = context.getBean(
                            io.github.codingox.deferx.internal.redis.DeferXWakeSubscription.class);
                    assertThat(subscription)
                            .as("RedissonConnectionFactory 必须自动装配原生 RedissonDeferXWakeSubscription")
                            .isInstanceOf(io.github.codingox.deferx.internal.redis.RedissonDeferXWakeSubscription.class);
                    assertThat(context.getBeansOfType(
                            io.github.codingox.deferx.internal.redis.DeferXRedisWakeSubscription.class)).isEmpty();
                });
    }

    @Test
    void usesSpringDataWakeSubscriptionForStandardFactoryAndWhenRedissonClassesAbsent() {
        // 场景 A：类路径存在 Redisson，但实际工厂不是 RedissonConnectionFactory
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean(RedisConnectionFactory.class, DeferXWorkerAndRedisConfigTest::stubRedisConnectionFactory)
                .withPropertyValues(
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:standard",
                        "deferx.worker.enabled=true",
                        "deferx.cleanup.enabled=false"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    var subscription = context.getBean(
                            io.github.codingox.deferx.internal.redis.DeferXWakeSubscription.class);
                    assertThat(subscription)
                            .isInstanceOf(io.github.codingox.deferx.internal.redis.DeferXRedisWakeSubscription.class);
                });

        // 场景 B：类路径完全不含 org.redisson.* 时不得触发 ClassNotFoundException / NoClassDefFoundError
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean(RedisConnectionFactory.class, DeferXWorkerAndRedisConfigTest::stubRedisConnectionFactory)
                .withClassLoader(new FilteredClassLoader("org.redisson"))
                .withPropertyValues(
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:no-redisson",
                        "deferx.worker.enabled=true",
                        "deferx.cleanup.enabled=false"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure())
                            .as("类路径无 Redisson 时不得触发缺类异常")
                            .isNull();
                    var subscription = context.getBean(
                            io.github.codingox.deferx.internal.redis.DeferXWakeSubscription.class);
                    assertThat(subscription)
                            .isInstanceOf(io.github.codingox.deferx.internal.redis.DeferXRedisWakeSubscription.class);
                });
    }

    @Test
    void failsStartupWhenRedissonConnectionFactoryCannotProvideRedissonClient() {
        org.redisson.spring.data.connection.RedissonConnectionFactory brokenFactory =
                org.mockito.Mockito.mock(org.redisson.spring.data.connection.RedissonConnectionFactory.class);
        org.mockito.Mockito.when(brokenFactory.getConnection()).thenReturn(null);

        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(StubJdbcOnlyBeans.class)
                .withBean(RedisConnectionFactory.class, () -> brokenFactory)
                .withPropertyValues(
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:broken-redisson",
                        "deferx.worker.enabled=true",
                        "deferx.cleanup.enabled=false"
                )
                .run(context -> {
                    assertThat(context.getStartupFailure())
                            .as("RedissonConnectionFactory 无法提取 RedissonClient 时必须快失败，不得静默退回 Spring Data Pub/Sub")
                            .isNotNull();
                    assertThat(hasCauseOfType(context.getStartupFailure(), IllegalStateException.class)).isTrue();
                    assertThat(flattenMessages(context.getStartupFailure())).contains("RedissonClient");
                });
    }

    private static Throwable runExpectingFailure(Class<?> config, String... args) {
        SpringApplication app = new SpringApplication(config);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext ctx = null;
        try {
            ctx = app.run(args);
        } catch (Throwable ex) {
            return ex;
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }
        fail("预期启动失败但实际成功启动，args=" + String.join(" ", args));
        return null;
    }

    private static boolean hasCauseOfType(Throwable root, Class<? extends Throwable> type) {
        Throwable cur = root;
        while (cur != null) {
            if (type.isInstance(cur)) {
                return true;
            }
            cur = cur.getCause();
        }
        return false;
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

    /**
     * 轻量模拟 MySQL 5.7 元数据：表校验返回空集，UTC_TIMESTAMP 查询返回固定合法时间戳。
     */
    static DataSource stubMySqlDataSource() {
        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    case "toString" -> "StubEmptyResultSet";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        PreparedStatement ps = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> emptyRs;
                    case "close" -> null;
                    case "isClosed" -> false;
                    case "toString" -> "StubPreparedStatement";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        Statement stmt = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = String.valueOf(a[0]).toUpperCase(Locale.ROOT);
                        if (sql.contains("UTC_TIMESTAMP")) {
                            yield singleStringResultSet("2026-12-23T00:00:00.000000");
                        }
                        yield emptyRs;
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    case "toString" -> "StubStatement";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getDatabaseProductName" -> "MySQL";
                    case "getDatabaseProductVersion" -> "5.7.44";
                    case "getDriverName" -> "Stub MySQL Driver";
                    case "getDriverVersion" -> "8.0.33";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getMetaData" -> meta;
                    case "createStatement" -> stmt;
                    case "prepareStatement" -> ps;
                    case "close" -> null;
                    case "isClosed" -> false;
                    case "getAutoCommit" -> true;
                    case "toString" -> "StubMySqlConnection";
                    default -> defaultReturn(m.getReturnType());
                }
        );
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> conn;
                    case "unwrap" -> {
                        Class<?> iface = (Class<?>) a[0];
                        if (iface.isInstance(p)) {
                            yield p;
                        }
                        throw new IllegalArgumentException("无法解包: " + iface.getName());
                    }
                    case "isWrapperFor" -> ((Class<?>) a[0]).isInstance(p);
                    case "toString" -> "StubMySqlDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet singleStringResultSet(String value) {
        boolean[] moved = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> {
                        if (moved[0]) {
                            yield false;
                        }
                        moved[0] = true;
                        yield true;
                    }
                    case "getString" -> value;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static RedisConnectionFactory stubRedisConnectionFactory() {
        return (RedisConnectionFactory) Proxy.newProxyInstance(
                RedisConnectionFactory.class.getClassLoader(),
                new Class<?>[]{RedisConnectionFactory.class},
                (p, m, a) -> switch (m.getName()) {
                    case "toString" -> "StubRedisConnectionFactory";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> throw new UnsupportedOperationException("不应在此测试调用 Redis: " + m.getName());
                }
        );
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) return false;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == short.class) return (short) 0;
        if (type == byte.class) return (byte) 0;
        if (type == double.class) return 0.0d;
        if (type == float.class) return 0.0f;
        if (type == char.class) return '\0';
        return null;
    }

    @Configuration(proxyBeanMethods = false)
    static class StubJdbcOnlyBeans {
        @Bean
        DataSource dataSource() {
            return stubMySqlDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class,
            RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class,
            SqlInitializationAutoConfiguration.class
    })
    static class StubJdbcApp {
        @Bean
        DataSource dataSource() {
            return stubMySqlDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class,
            DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class,
            RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class,
            SqlInitializationAutoConfiguration.class
    })
    static class StubJdbcAndRedisApp {
        @Bean
        DataSource dataSource() {
            return stubMySqlDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        RedisConnectionFactory redisConnectionFactory() {
            return stubRedisConnectionFactory();
        }
    }
}
