package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.annotation.Qualifier;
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
import org.springframework.context.annotation.Lazy;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.scheduling.annotation.Async;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * JDBC 资源唯一匹配、方言拒绝与强类型事件/监听注册校验 L1 测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXResourceAndListenerBindingTest {

    @Test
    void shouldFailAndListCandidatesWhenMultipleDataSourcesWithoutPrimary() {
        Throwable error = runExpectingFailure(MultipleDataSourcesConfig.class);
        String msg = flattenMessages(error);
        assertThat(msg)
                .contains("dsAlpha")
                .contains("dsBeta");
    }

    @Test
    void shouldFailAndListCandidatesWhenMultipleTransactionManagersWithoutPrimary() {
        Throwable error = runExpectingFailure(MultipleTransactionManagersConfig.class);
        String msg = flattenMessages(error);
        assertThat(msg)
                .contains("tmAlpha")
                .contains("tmBeta");
    }

    @Test
    void shouldFailWhenPrimaryDataSourceAndPrimaryTransactionManagerDoNotMatch() {
        Throwable error = runExpectingFailure(MismatchedPrimaryResourcesConfig.class);
        String msg = flattenMessages(error);
        assertThat(msg)
                .contains("dsPrimary")
                .contains("tmOtherPrimary");
    }

    @Test
    void shouldFailWhenTransactionManagerIsNotJdbcResourceTransactionManager() {
        Throwable error = runExpectingFailure(NonJdbcTxManagerConfig.class);
        String msg = flattenMessages(error).toLowerCase(Locale.ROOT);
        assertThat(msg).containsAnyOf("resourcetransactionmanager", "datasource", "事务管理器");
    }

    @Test
    void shouldRejectUnsupportedH2DialectWithoutCreatingTable() throws Exception {
        DriverManagerDataSource h2 = new DriverManagerDataSource(
                "jdbc:h2:mem:deferx_unsupported_" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        H2Holder.dataSource = h2;

        Throwable error = runExpectingFailure(H2DialectConfig.class);
        String msg = flattenMessages(error).toLowerCase(Locale.ROOT);
        assertThat(msg).containsAnyOf("方言", "dialect", "h2", "不支持");

        try (Connection conn = h2.getConnection();
             ResultSet rs = conn.getMetaData().getTables(null, null, "DEFERX_TASK", null)) {
            assertThat(rs.next()).as("拒绝不支持方言时严禁自动建表").isFalse();
        }
    }

    @Test
    void shouldAcceptValidResourcesWithTransactionAwareProxyAndOrderTimeoutServiceWithoutCircularDependency() {
        try (ConfigurableApplicationContext ctx = runSuccess(ValidOrderTimeoutConfig.class)) {
            assertThat(ctx.isActive()).isTrue();
            assertThat(ctx.getBean(DeferXScheduler.class)).isNotNull();
            assertThat(ctx.getBean(OrderTimeoutService.class)).isNotNull();
        }
    }

    @Test
    void shouldRejectPlainDelegatingDataSourceMismatchWithTransactionManager() {
        Throwable error = runExpectingFailure(PlainDelegatingDataSourceMismatchConfig.class);
        String msg = flattenMessages(error);
        assertThat(msg)
                .contains("delegatingDs")
                .contains("rawTm")
                .contains("DelegatingDataSource");
    }

    @Test
    void shouldFailOnDualPrimaryOrMissingTransactionManager() {
        Throwable dualPrimaryDs = runExpectingFailure(DualPrimaryDataSourcesConfig.class);
        assertThat(flattenMessages(dualPrimaryDs)).contains("dsPrimaryA").contains("dsPrimaryB");

        Throwable dualPrimaryTm = runExpectingFailure(DualPrimaryTxManagersConfig.class);
        assertThat(flattenMessages(dualPrimaryTm)).contains("tmPrimaryA").contains("tmPrimaryB");

        Throwable missingTm = runExpectingFailure(MissingTxManagerConfig.class);
        assertThat(flattenMessages(missingTm)).contains("PlatformTransactionManager");
    }

    @Test
    void shouldRejectBlankBackoffShadowedKeyStaticKeyAndNulEventTypeAndRegisterLazyListener() {
        assertThat(flattenMessages(runExpectingFailure(WhitespaceInitialBackoffConfig.class)))
                .contains("initialBackoff");
        assertThat(flattenMessages(runExpectingFailure(ShadowedKeyEventConfig.class)))
                .contains("DeferXKey");
        assertThat(flattenMessages(runExpectingFailure(StaticKeyEventConfig.class)))
                .contains("static");
        assertThat(flattenMessages(runExpectingFailure(NulCharEventTypeConfig.class)))
                .contains("U+0000");

        try (ConfigurableApplicationContext ctx = runSuccess(LazyListenerConfig.class)) {
            io.github.codingox.deferx.internal.event.DeferXEventRegistry registry =
                    ctx.getBean(io.github.codingox.deferx.internal.event.DeferXEventRegistry.class);
            assertThat(registry.findByTypeName("LAZY_EVENT")).isNotNull();
        }
    }

    @Test
    void shouldAcceptRecordSingleDeferXKeyAndContextParameter() {
        try (ConfigurableApplicationContext ctx = runSuccess(ValidRecordAndContextConfig.class)) {
            assertThat(ctx.isActive()).isTrue();
            assertThat(ctx.getBean(DeferXScheduler.class)).isNotNull();
        }
    }

    @Test
    void shouldFailWhenDuplicateEventTypeRegistered() {
        Throwable error = runExpectingFailure(DuplicateEventTypeConfig.class);
        assertThat(flattenMessages(error)).contains("DUP_EVENT");
    }

    @Test
    void shouldFailWhenEventClassMissingDeferXType() {
        Throwable error = runExpectingFailure(MissingEventTypeConfig.class);
        assertThat(flattenMessages(error)).contains("DeferXType");
    }

    @Test
    void shouldFailWhenEventTypeBlankOrExceeds64Utf8Bytes() {
        Throwable blankErr = runExpectingFailure(BlankEventTypeConfig.class);
        assertThat(flattenMessages(blankErr)).contains("DeferXType");

        Throwable tooLongErr = runExpectingFailure(TooLongEventTypeConfig.class);
        assertThat(flattenMessages(tooLongErr)).contains("64");
    }

    @Test
    void shouldFailWhenListenerSignaturesAreInvalid() {
        assertThat(flattenMessages(runExpectingFailure(NonVoidListenerConfig.class))).contains("void");
        assertThat(flattenMessages(runExpectingFailure(NonPublicListenerConfig.class))).contains("public");
        assertThat(flattenMessages(runExpectingFailure(StaticListenerConfig.class))).contains("static");
        assertThat(flattenMessages(runExpectingFailure(ZeroArgListenerConfig.class))).contains("参数");
        assertThat(flattenMessages(runExpectingFailure(ThreeArgListenerConfig.class))).contains("参数");
        assertThat(flattenMessages(runExpectingFailure(WrongSecondArgListenerConfig.class))).contains("DeferXContext");
        assertThat(flattenMessages(runExpectingFailure(AsyncListenerConfig.class))).containsAnyOf("异步", "Async");
    }

    @Test
    void shouldFailWhenJdkDynamicProxyDoesNotExposeListenerMethodOnInterface() {
        Throwable error = runExpectingFailure(JdkProxyUnexposedListenerConfig.class);
        String msg = flattenMessages(error).toLowerCase(Locale.ROOT);
        assertThat(msg).containsAnyOf("代理", "proxy", "接口");
    }

    @Test
    void shouldFailWhenEventDeclaresMultipleKeysOrUnsupportedKeyType() {
        assertThat(flattenMessages(runExpectingFailure(MultiKeyEventConfig.class))).contains("DeferXKey");
        assertThat(flattenMessages(runExpectingFailure(UnsupportedDoubleKeyConfig.class))).contains("double");
        assertThat(flattenMessages(runExpectingFailure(UnsupportedBigDecimalKeyConfig.class))).contains("BigDecimal");
    }

    @Test
    void shouldFailWhenRetryOverridesAreInvalid() {
        assertThat(flattenMessages(runExpectingFailure(InvalidMaxAttemptsListenerConfig.class))).contains("maxAttempts");
        assertThat(flattenMessages(runExpectingFailure(ZeroInitialBackoffListenerConfig.class))).contains("initialBackoff");
        assertThat(flattenMessages(runExpectingFailure(InitialGreaterThanGlobalMaxBackoffConfig.class)))
                .contains("initialBackoff");
        assertThat(flattenMessages(runExpectingFailure(BadDurationTextListenerConfig.class))).contains("initialBackoff");
    }

    private static ConfigurableApplicationContext runSuccess(Class<?> config, String... args) {
        SpringApplication app = new SpringApplication(config);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(withWorkerDisabled(args));
    }

    private static Throwable runExpectingFailure(Class<?> config, String... args) {
        SpringApplication app = new SpringApplication(config);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext ctx = null;
        try {
            ctx = app.run(withWorkerDisabled(args));
        } catch (Throwable ex) {
            return ex;
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }
        fail("预期启动失败但实际静默启动成功: " + config.getSimpleName());
        return null;
    }

    private static String[] withWorkerDisabled(String... args) {
        String[] merged = java.util.Arrays.copyOf(args, args.length + 1);
        merged[args.length] = "--deferx.worker.enabled=false";
        return merged;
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
     * 轻量模拟 MySQL 5.7 元数据且 deferx_task 校验查询正常返回空结果集。
     */
    static DataSource stubMySqlDataSourceWithTable() {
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
                    case "executeQuery" -> emptyRs;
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

    static final class H2Holder {
        static DataSource dataSource;
    }

    // ---- 公共基础排除注解组合说明：各 @Configuration 显式排除 Boot 内建 JDBC/Redis 自动配置 ----

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MultipleDataSourcesConfig {
        @Bean DataSource dsAlpha() { return stubMySqlDataSourceWithTable(); }
        @Bean DataSource dsBeta() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource dsAlpha) { return new DataSourceTransactionManager(dsAlpha); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MultipleTransactionManagersConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tmAlpha(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean PlatformTransactionManager tmBeta(DataSource ds) { return new DataSourceTransactionManager(ds); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MismatchedPrimaryResourcesConfig {
        @Bean @Primary DataSource dsPrimary() { return stubMySqlDataSourceWithTable(); }
        @Bean DataSource dsOther() { return stubMySqlDataSourceWithTable(); }
        @Bean @Primary PlatformTransactionManager tmOtherPrimary(@Qualifier("dsOther") DataSource dsOther) {
            return new DataSourceTransactionManager(dsOther);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class NonJdbcTxManagerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager customTxManager() {
            return new PlatformTransactionManager() {
                @Override public TransactionStatus getTransaction(TransactionDefinition definition) { return new SimpleTransactionStatus(); }
                @Override public void commit(TransactionStatus status) {}
                @Override public void rollback(TransactionStatus status) {}
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class H2DialectConfig {
        @Bean DataSource h2Ds() { return H2Holder.dataSource; }
        @Bean PlatformTransactionManager h2Tm(DataSource h2Ds) { return new DataSourceTransactionManager(h2Ds); }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OrderTimeoutEvent(@DeferXKey long orderId) {}

    @DeferXType("CONTEXT_EVENT")
    record ContextEvent(@DeferXKey UUID bizId) {}

    @DeferXType("DUP_EVENT")
    record DupEventA(@DeferXKey String k) {}

    @DeferXType("DUP_EVENT")
    record DupEventB(@DeferXKey String k) {}

    record NoTypeEvent(@DeferXKey String k) {}

    @DeferXType("   ")
    record BlankTypeEvent() {}

    // 65 个 ASCII 字节，超过 64 UTF-8 字节上限
    @DeferXType("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    record TooLongTypeEvent() {}

    @DeferXType("MULTI_KEY")
    static class MultiKeyEvent {
        @DeferXKey String first;
        @DeferXKey String second;
    }

    @DeferXType("DOUBLE_KEY")
    record DoubleKeyEvent(@DeferXKey double amount) {}

    @DeferXType("DECIMAL_KEY")
    record DecimalKeyEvent(@DeferXKey BigDecimal amount) {}

    static final class OrderTimeoutService {
        private final DeferXScheduler deferX;
        OrderTimeoutService(DeferXScheduler deferX) { this.deferX = deferX; }
        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event) {
            if (deferX == null) throw new IllegalStateException();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class BaseValidMySqlConfig {
        @Bean DataSource rawDataSource() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager transactionManager(DataSource rawDataSource) {
            return new DataSourceTransactionManager(rawDataSource);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ValidOrderTimeoutConfig {
        @Bean DataSource ds() { return new TransactionAwareDataSourceProxy(stubMySqlDataSourceWithTable()); }
        @Bean PlatformTransactionManager tm(DataSource ds) {
            return new DataSourceTransactionManager(((DelegatingDataSource) ds).getTargetDataSource());
        }
        @Bean OrderTimeoutService orderTimeoutService(DeferXScheduler deferX) {
            return new OrderTimeoutService(deferX);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class PlainDelegatingDataSourceMismatchConfig {
        @Bean DataSource delegatingDs() { return new DelegatingDataSource(stubMySqlDataSourceWithTable()); }
        @Bean PlatformTransactionManager rawTm(DataSource delegatingDs) {
            return new DataSourceTransactionManager(((DelegatingDataSource) delegatingDs).getTargetDataSource());
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class DualPrimaryDataSourcesConfig {
        @Bean @Primary DataSource dsPrimaryA() { return stubMySqlDataSourceWithTable(); }
        @Bean @Primary DataSource dsPrimaryB() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(@Qualifier("dsPrimaryA") DataSource ds) { return new DataSourceTransactionManager(ds); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class DualPrimaryTxManagersConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean @Primary PlatformTransactionManager tmPrimaryA(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean @Primary PlatformTransactionManager tmPrimaryB(DataSource ds) { return new DataSourceTransactionManager(ds); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MissingTxManagerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
    }

    static class ParentKeyEvent {
        @DeferXKey String id;
    }

    @DeferXType("SHADOWED_KEY")
    static class ShadowedKeyEvent extends ParentKeyEvent {
        @DeferXKey String id;
    }

    @DeferXType("STATIC_KEY")
    static class StaticKeyEvent {
        @DeferXKey static String id = "static";
    }

    @DeferXType("NUL\u0000EVENT")
    record NulCharEventType() {}

    @DeferXType("LAZY_EVENT")
    record LazyEvent(@DeferXKey String id) {}

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class WhitespaceInitialBackoffConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener(initialBackoff = "   ") public void a(OrderTimeoutEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ShadowedKeyEventConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(ShadowedKeyEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class StaticKeyEventConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(StaticKeyEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class NulCharEventTypeConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(NulCharEventType e) {} }; }
    }

    static class LazyListenerBean {
        @DeferXListener
        public void a(LazyEvent e) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class LazyListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean @Lazy LazyListenerBean lazyListener() { return new LazyListenerBean(); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ValidRecordAndContextConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object listener() {
            return new Object() {
                @DeferXListener(maxAttempts = 3, initialBackoff = "5s", maxBackoff = "30s")
                public void handle(ContextEvent event, DeferXContext ctx) {}
            };
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class DuplicateEventTypeConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l1() { return new Object() { @DeferXListener public void a(DupEventA e) {} }; }
        @Bean Object l2() { return new Object() { @DeferXListener public void b(DupEventB e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MissingEventTypeConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(NoTypeEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class BlankEventTypeConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(BlankTypeEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class TooLongEventTypeConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(TooLongTypeEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class NonVoidListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public String a(OrderTimeoutEvent e) { return "x"; } }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class NonPublicListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener void a(OrderTimeoutEvent e) {} }; }
    }

    static class StaticListenerHolder {
        @DeferXListener
        public static void handle(OrderTimeoutEvent e) {}
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class StaticListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean StaticListenerHolder l() { return new StaticListenerHolder(); }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ZeroArgListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a() {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ThreeArgListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(OrderTimeoutEvent e, DeferXContext c, String extra) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class WrongSecondArgListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(OrderTimeoutEvent e, String bad) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class AsyncListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @Async @DeferXListener public void a(OrderTimeoutEvent e) {} }; }
    }

    interface MinimalMarker {
        void ping();
    }

    static class UnexposedListenerImpl implements MinimalMarker {
        @Override public void ping() {}
        @DeferXListener
        public void onTimeout(OrderTimeoutEvent event) {}
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class JdkProxyUnexposedListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean MinimalMarker proxiedBean() {
            ProxyFactory pf = new ProxyFactory(new UnexposedListenerImpl());
            pf.addInterface(MinimalMarker.class);
            pf.setProxyTargetClass(false);
            return (MinimalMarker) pf.getProxy();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class MultiKeyEventConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(MultiKeyEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class UnsupportedDoubleKeyConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(DoubleKeyEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class UnsupportedBigDecimalKeyConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener public void a(DecimalKeyEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class InvalidMaxAttemptsListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener(maxAttempts = 0) public void a(OrderTimeoutEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ZeroInitialBackoffListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener(initialBackoff = "0s") public void a(OrderTimeoutEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class InitialGreaterThanGlobalMaxBackoffConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener(initialBackoff = "2m") public void a(OrderTimeoutEvent e) {} }; }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class BadDurationTextListenerConfig {
        @Bean DataSource ds() { return stubMySqlDataSourceWithTable(); }
        @Bean PlatformTransactionManager tm(DataSource ds) { return new DataSourceTransactionManager(ds); }
        @Bean Object l() { return new Object() { @DeferXListener(initialBackoff = "not-a-duration") public void a(OrderTimeoutEvent e) {} }; }
    }
}
