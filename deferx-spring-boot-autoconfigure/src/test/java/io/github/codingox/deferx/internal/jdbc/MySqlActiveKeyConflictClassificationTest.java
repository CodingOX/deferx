package io.github.codingox.deferx.internal.jdbc;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MySQL 活跃唯一键冲突分类 L1 公共接缝测试（工单 #4）。
 *
 * <p>通过真实 Spring Boot 自动装配的 {@link DeferXScheduler} 与可控 Stub MySQL {@link DataSource}，
 * 核验仅 {@code SQLState=23000}、{@code errorCode=1062} 且明确命中 {@code uk_deferx_task_active}
 * 的有键事件插入才会转为 {@link ScheduleResult.AlreadyExists}；其余错误一律保留原始异常原因向外传播。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class MySqlActiveKeyConflictClassificationTest {

    private static final Instant SCHEDULE_TIME = Instant.parse("2026-12-23T14:00:00.000Z");
    private static final String STUB_DB_NOW_UTC = "2026-12-23T12:00:00.000000";

    @Test
    void shouldClassifyDirectBareActiveKeyDuplicateAsAlreadyExistsForInstantAndDuration() {
        SQLException duplicate = new SQLException(
                "Duplicate entry 'ORDER_TIMEOUT-ord-1' for key 'uk_deferx_task_active'", "23000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            StubFailureHolder holder = ctx.getBean(StubFailureHolder.class);

            holder.set(duplicate);
            ScheduleResult instantResult = deferX.schedule(new KeyedOrderEvent("ord-1"), SCHEDULE_TIME);
            assertThat(instantResult)
                    .as("Instant 路径命中裸键名 uk_deferx_task_active 应返回 AlreadyExists")
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);

            holder.set(duplicate);
            ScheduleResult durationResult = deferX.schedule(new KeyedOrderEvent("ord-1"), Duration.ofMinutes(5));
            assertThat(durationResult)
                    .as("Duration 路径命中裸键名 uk_deferx_task_active 应返回 AlreadyExists")
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
        }
    }

    @Test
    void shouldClassifyWrappedCauseChainAsAlreadyExists() {
        SQLException root = new SQLException(
                "Duplicate entry 'ORDER_TIMEOUT-ord-2' for key 'uk_deferx_task_active'", "23000", 1062);
        RuntimeException middle = new RuntimeException("驱动中间包装层", root);
        SQLException outer = new SQLException("外层 SQL 异常包装", "HY000", 0, middle);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(outer);

            ScheduleResult result = deferX.schedule(new KeyedOrderEvent("ord-2"), SCHEDULE_TIME);
            assertThat(result)
                    .as("cause 包装链内存在 1062 + uk_deferx_task_active 应返回 AlreadyExists")
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
        }
    }

    @Test
    void shouldClassifyNextExceptionChainAsAlreadyExists() {
        SQLException root = new SQLException(
                "Duplicate entry 'ORDER_TIMEOUT-ord-3' for key 'uk_deferx_task_active'", "23000", 1062);
        SQLException head = new SQLException("前导异常", "HY000", 0);
        head.setNextException(root);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(head);

            ScheduleResult result = deferX.schedule(new KeyedOrderEvent("ord-3"), SCHEDULE_TIME);
            assertThat(result)
                    .as("getNextException 链内存在 1062 + uk_deferx_task_active 应返回 AlreadyExists")
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "Duplicate entry '' for key 'uk_deferx_task_active'",
            "Duplicate entry '\\x01\\n-abc' for key 'uk_deferx_task_active'",
            "Duplicate entry 'x\ny' for key 'uk_deferx_task_active'"
    })
    void shouldClassifyEmptyAndSpecialCharDuplicateValuesAsAlreadyExists(String message) {
        SQLException duplicate = new SQLException(message, "23000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(duplicate);

            ScheduleResult result = deferX.schedule(new KeyedOrderEvent("ord-special"), SCHEDULE_TIME);
            assertThat(result)
                    .as("重复值含空串或换行/二进制转义字符时仍应准确识别: %s", message)
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
        }
    }

    @Test
    void shouldClassifyTablePrefixedActiveKeyDuplicateAsAlreadyExists() {
        SQLException duplicate = new SQLException(
                "Duplicate entry 'ORDER_TIMEOUT-ord-80' for key 'deferx_task.uk_deferx_task_active'", "23000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(duplicate);

            ScheduleResult result = deferX.schedule(new KeyedOrderEvent("ord-80"), SCHEDULE_TIME);
            assertThat(result)
                    .as("MySQL 8.0 带表名前缀 deferx_task.uk_deferx_task_active 应返回 AlreadyExists")
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "Duplicate entry '0x01' for key 'PRIMARY'",
            "Duplicate entry '0x01' for key 'deferx_task.PRIMARY'",
            "Duplicate entry 'x' for key 'uk_deferx_task_active' for key 'PRIMARY'",
            "Duplicate entry 'x' for key 'deferx_task.uk_deferx_task_active' for key 'deferx_task.PRIMARY'",
            "Duplicate entry 'x' for key 'other_table.uk_deferx_task_active'",
            "Duplicate entry 'x' for key 'uk_other'",
            "Duplicate entry 'x' for key 'uk_deferx_task_active",
            "Duplicate entry ' for key 'uk_deferx_task_active'",
            "重复键 'x' 索引 'uk_deferx_task_active'"
    })
    void shouldPropagateNonActiveKeyOrAmbiguous1062WithOriginalCause(String message) {
        SQLException failure = new SQLException(message, "23000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(failure);

            assertThatThrownBy(() -> deferX.schedule(new KeyedOrderEvent("ord-neg"), SCHEDULE_TIME))
                    .as("非活跃唯一键或无法确认约束的 1062 必须抛异常: %s", message)
                    .satisfies(thrown -> assertExceptionChainContains(thrown, failure));
        }
    }

    @Test
    void shouldNotTraverseSuppressedExceptionForActiveKeyConflict() {
        SQLException outer = new SQLException("外层普通 SQL 失败", "HY000", 9999);
        SQLException suppressed = new SQLException(
                "Duplicate entry 'x' for key 'uk_deferx_task_active'", "23000", 1062);
        outer.addSuppressed(suppressed);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(outer);

            assertThatThrownBy(() -> deferX.schedule(new KeyedOrderEvent("ord-sup"), SCHEDULE_TIME))
                    .as("getSuppressed() 挂载的 1062 不得被遍历或转为 AlreadyExists")
                    .satisfies(thrown -> assertExceptionChainContains(thrown, outer));
        }
    }

    @Test
    void shouldTerminateSafelyOnCyclicCauseAndNextExceptionChain() {
        // 构造 cause 环与 nextException 自环，确保分类器防死循环并原样传播
        SQLException cyclicCauseA = new SQLException("环异常 A", "HY000", 9001);
        SQLException cyclicCauseB = new SQLException("环异常 B", "HY000", 9002, cyclicCauseA);
        cyclicCauseA.initCause(cyclicCauseB);

        SQLException selfNext = new SQLException("自环 nextException", "HY000", 9003) {
            @Override
            public SQLException getNextException() {
                return this;
            }
        };

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            StubFailureHolder holder = ctx.getBean(StubFailureHolder.class);

            holder.set(cyclicCauseA);
            assertThatThrownBy(() -> deferX.schedule(new KeyedOrderEvent("ord-cyc-1"), SCHEDULE_TIME))
                    .satisfies(thrown -> assertExceptionChainContains(thrown, cyclicCauseA));

            holder.set(selfNext);
            assertThatThrownBy(() -> deferX.schedule(new KeyedOrderEvent("ord-cyc-2"), SCHEDULE_TIME))
                    .satisfies(thrown -> assertExceptionChainContains(thrown, selfNext));
        }
    }

    @Test
    void shouldRejectMismatchedBusinessKeyAndActiveKeyPair() {
        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXTaskRepository repo = new DeferXTaskRepository(ctx.getBean(DeferXJdbcResources.class));
            UUID taskId = UUID.randomUUID();
            byte[] keyBytes = "ord-pair".getBytes(StandardCharsets.UTF_8);

            assertThatThrownBy(() -> repo.insertPendingTask(
                    taskId, "ORDER_TIMEOUT", "ord-pair", null, "{}", null, SCHEDULE_TIME, 5, SCHEDULE_TIME))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("businessKey 与 activeKey");

            assertThatThrownBy(() -> repo.insertPendingTask(
                    taskId, "ORDER_TIMEOUT", null, keyBytes, "{}", null, SCHEDULE_TIME, 5, SCHEDULE_TIME))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("businessKey 与 activeKey");
        }
    }

    @Test
    void shouldPropagateDeadlockLockWaitTimeoutAndNon23000SqlStateWithOriginalCause() {
        SQLException deadlock = new SQLException(
                "Deadlock found when trying to get lock; try restarting transaction", "40001", 1213);
        SQLException lockTimeout = new SQLException(
                "Lock wait timeout exceeded; try restarting transaction", "41000", 1205);
        SQLException wrongSqlState = new SQLException(
                "Duplicate entry 'x' for key 'uk_deferx_task_active'", "HY000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            StubFailureHolder holder = ctx.getBean(StubFailureHolder.class);

            for (SQLException failure : new SQLException[]{deadlock, lockTimeout, wrongSqlState}) {
                holder.set(failure);
                assertThatThrownBy(() -> deferX.schedule(new KeyedOrderEvent("ord-err"), SCHEDULE_TIME))
                        .as("死锁/锁超时/非 23000 SQLState 不得转为 AlreadyExists: code=%d state=%s",
                                failure.getErrorCode(), failure.getSQLState())
                        .satisfies(thrown -> assertExceptionChainContains(thrown, failure));
            }
        }
    }

    @Test
    void shouldPropagate1062ActiveKeyForKeylessEvent() {
        SQLException duplicate = new SQLException(
                "Duplicate entry 'x' for key 'uk_deferx_task_active'", "23000", 1062);

        try (ConfigurableApplicationContext ctx = startApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ctx.getBean(StubFailureHolder.class).set(duplicate);

            assertThatThrownBy(() -> deferX.schedule(new KeylessEvent("msg"), SCHEDULE_TIME))
                    .as("无 @DeferXKey 事件不应走活跃键冲突转换，必须保留原始异常")
                    .satisfies(thrown -> assertExceptionChainContains(thrown, duplicate));
        }
    }

    private static void assertExceptionChainContains(Throwable root, SQLException expected) {
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        assertThat(containsThrowable(root, expected, visited))
                .as("异常链应保留原始 SQLException 实例（errorCode=%d, sqlState=%s, message=%s）",
                        expected.getErrorCode(), expected.getSQLState(), expected.getMessage())
                .isTrue();
    }

    private static boolean containsThrowable(Throwable current, Throwable target, Set<Throwable> visited) {
        if (current == null || !visited.add(current)) {
            return false;
        }
        if (current == target) {
            return true;
        }
        if (current instanceof SQLException sqlEx && containsThrowable(sqlEx.getNextException(), target, visited)) {
            return true;
        }
        return containsThrowable(current.getCause(), target, visited);
    }

    private static ConfigurableApplicationContext startApp() {
        SpringApplication app = new SpringApplication(ClassificationTestApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run("--deferx.redis.enabled=false", "--deferx.worker.enabled=false");
    }

    static final class StubFailureHolder {
        private final AtomicReference<SQLException> failure = new AtomicReference<>();

        void set(SQLException ex) {
            failure.set(ex);
        }

        SQLException get() {
            return failure.get();
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record KeyedOrderEvent(@DeferXKey String orderNo) {
    }

    @DeferXType("KEYLESS_NOTICE")
    record KeylessEvent(String message) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ClassificationTestApp {
        @Bean
        StubFailureHolder stubFailureHolder() {
            return new StubFailureHolder();
        }

        @Bean
        DataSource stubDs(StubFailureHolder failureHolder) {
            return stubMySqlDataSource(failureHolder);
        }

        @Bean
        PlatformTransactionManager txManager(DataSource stubDs) {
            return new DataSourceTransactionManager(stubDs);
        }

        @Bean
        Object listener() {
            return new Object() {
                @DeferXListener
                public void onKeyed(KeyedOrderEvent event) {
                }

                @DeferXListener
                public void onKeyless(KeylessEvent event) {
                }
            };
        }
    }

    private static DataSource stubMySqlDataSource(StubFailureHolder failureHolder) {
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getDatabaseProductName" -> "MySQL";
                    case "getDatabaseProductVersion" -> "5.7.44";
                    default -> defaultReturn(m.getReturnType());
                }
        );

        PreparedStatement insertPs = (PreparedStatement) Proxy.newProxyInstance(
                PreparedStatement.class.getClassLoader(),
                new Class<?>[]{PreparedStatement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeUpdate" -> {
                        SQLException failure = failureHolder.get();
                        if (failure != null) {
                            throw failure;
                        }
                        yield 1;
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );

        Statement stmt = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (p, m, a) -> switch (m.getName()) {
                    case "executeQuery" -> {
                        String sql = (String) a[0];
                        if (sql != null && sql.contains("UTC_TIMESTAMP")) {
                            yield singleStringResultSet(STUB_DB_NOW_UTC);
                        }
                        yield emptyResultSet();
                    }
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> defaultReturn(m.getReturnType());
                }
        );

        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getMetaData" -> meta;
                    case "createStatement" -> stmt;
                    case "prepareStatement" -> insertPs;
                    case "close", "setAutoCommit", "commit", "rollback" -> null;
                    case "isClosed" -> false;
                    case "getAutoCommit" -> true;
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
                        throw new IllegalArgumentException();
                    }
                    case "isWrapperFor" -> ((Class<?>) a[0]).isInstance(p);
                    case "toString" -> "StubClassificationMySqlDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet emptyResultSet() {
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static ResultSet singleStringResultSet(String value) {
        final boolean[] consumed = {false};
        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next" -> {
                        if (consumed[0]) {
                            yield false;
                        }
                        consumed[0] = true;
                        yield true;
                    }
                    case "getString" -> value;
                    case "isClosed" -> false;
                    case "close" -> null;
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == double.class) {
            return 0.0d;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }
}
