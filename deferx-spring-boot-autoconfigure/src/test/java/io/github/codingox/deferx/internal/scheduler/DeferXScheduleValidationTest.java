package io.github.codingox.deferx.internal.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;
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
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 调度入参（时间窗口、溢出、事件注册、空键、零字符与文本约束）公共接缝 L1 校验测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXScheduleValidationTest {

    private static final AtomicInteger CONNECTION_CALLS = new AtomicInteger();

    @Test
    void shouldRejectOutOfRangeAndExtremeInstantsWithIllegalArgumentException() {
        try (ConfigurableApplicationContext ctx = startValidationApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            OrderEvent event = new OrderEvent("ord-1");
            CONNECTION_CALLS.set(0);

            assertThatThrownBy(() -> deferX.schedule(event, (Instant) null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Instant.MIN))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Instant.MAX))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Instant.parse("0999-12-31T23:59:59.999999999Z")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Instant.parse("9999-12-31T23:59:59.000000001Z")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(CONNECTION_CALLS.get()).as("非法绝对时间拒绝前不得获取数据库连接").isZero();
        }
    }

    @Test
    void shouldRejectNullOrNegativeDurationBeforeTouchingDatabase() {
        try (ConfigurableApplicationContext ctx = startValidationApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            OrderEvent event = new OrderEvent("ord-1");
            CONNECTION_CALLS.set(0);

            assertThatThrownBy(() -> deferX.schedule(event, (Duration) null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Duration.ofNanos(-1)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.schedule(event, Duration.ofSeconds(-1)))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(CONNECTION_CALLS.get()).as("非法相对延迟拒绝前不得获取数据库连接").isZero();
        }
    }

    @Test
    void shouldRejectNullAndOutOfRangeRescheduleTimesBeforeTouchingDatabase() {
        try (ConfigurableApplicationContext ctx = startValidationApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            UUID taskId = UUID.fromString("01900000-0000-7000-8000-000000000001");
            CONNECTION_CALLS.set(0);

            assertThatThrownBy(() -> deferX.reschedule(taskId, (Instant) null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.reschedule(taskId, Instant.MIN))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.reschedule(taskId, Instant.MAX))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.reschedule(OrderEvent.class, "ord-1", null))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.reschedule(OrderEvent.class, "ord-1", Instant.parse("0999-12-31T23:59:59.999999999Z")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> deferX.reschedule(OrderEvent.class, "ord-1", Instant.parse("9999-12-31T23:59:59.000000001Z")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(CONNECTION_CALLS.get()).as("非法改期时间拒绝前不得获取数据库连接").isZero();
        }
    }

    @Test
    void shouldRejectIntegerKeyForLongDeferXKeyWithExpectedActualEventType() {
        try (ConfigurableApplicationContext ctx = startValidationApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            Instant validTime = Instant.parse("2026-12-24T12:00:00Z");
            CONNECTION_CALLS.set(0);

            assertThatThrownBy(() -> deferX.find(LongKeyEvent.class, 10001))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected")
                    .hasMessageContaining("actual")
                    .hasMessageContaining("eventType")
                    .hasMessageContaining("ISSUE8_LONG_KEY")
                    .hasMessageContaining(Integer.class.getName());
            assertThatThrownBy(() -> deferX.cancel(LongKeyEvent.class, 10001))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected")
                    .hasMessageContaining("actual")
                    .hasMessageContaining("eventType");
            assertThatThrownBy(() -> deferX.reschedule(LongKeyEvent.class, 10001, validTime))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected")
                    .hasMessageContaining("actual")
                    .hasMessageContaining("eventType");
            assertThat(CONNECTION_CALLS.get()).as("键类型不匹配拒绝前不得获取数据库连接").isZero();
        }
    }

    @Test
    void shouldRejectUnregisteredEventNullDeclaredKeyAndNulCharacters() {
        try (ConfigurableApplicationContext ctx = startValidationApp()) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            Instant validTime = Instant.parse("2026-12-23T12:00:00Z");
            CONNECTION_CALLS.set(0);

            // 未注册事件
            assertThatThrownBy(() -> deferX.schedule(new UnregisteredEvent("x"), validTime))
                    .isInstanceOf(IllegalArgumentException.class);

            // 声明 @DeferXKey 但值为 null
            assertThatThrownBy(() -> deferX.schedule(new OrderEvent(null), validTime))
                    .isInstanceOf(IllegalArgumentException.class);

            // 业务标识包含实际 U+0000 零字符
            assertThatThrownBy(() -> deferX.schedule(new OrderEvent("ord\u00001"), validTime))
                    .isInstanceOf(IllegalArgumentException.class);

            // 完整备注在超过 255 码点之后包含实际 U+0000，也必须在截断前被拒绝
            String longRemarkWithTailNul = "a".repeat(260) + "\u0000";
            assertThatThrownBy(() -> deferX.schedule(new OrderEvent("ord-1"), validTime, longRemarkWithTailNul))
                    .isInstanceOf(IllegalArgumentException.class);

            // 业务标识 UTF-8 超过 512 字节必须拒绝
            String over512BytesKey = "中".repeat(171); // 171 * 3 = 513 字节
            assertThatThrownBy(() -> deferX.schedule(new OrderEvent(over512BytesKey), validTime))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(CONNECTION_CALLS.get()).as("非法事件/键/备注拒绝前不得获取数据库连接").isZero();
        }
    }

    private static ConfigurableApplicationContext startValidationApp() {
        SpringApplication app = new SpringApplication(ValidationApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=false",
                "--deferx.cleanup.enabled=false");
    }

    @DeferXType("ORDER_VAL")
    record OrderEvent(@DeferXKey String orderNo) {
    }

    @DeferXType("UNREGISTERED")
    record UnregisteredEvent(@DeferXKey String id) {
    }

    @DeferXType("ISSUE8_LONG_KEY")
    record LongKeyEvent(@DeferXKey long orderId) {
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class ValidationApp {
        @Bean
        DataSource stubDs() {
            return stubMySqlDataSource();
        }

        @Bean
        PlatformTransactionManager txManager(DataSource stubDs) {
            return new DataSourceTransactionManager(stubDs);
        }

        @Bean
        Object listener() {
            return new Object() {
                @DeferXListener
                public void handle(OrderEvent e) {
                }

                @DeferXListener
                public void handleLong(LongKeyEvent e) {
                }
            };
        }
    }

    private static DataSource stubMySqlDataSource() {
        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (p, m, a) -> switch (m.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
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
                    default -> defaultReturn(m.getReturnType());
                }
        );
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getDatabaseProductName" -> "MySQL";
                    case "getDatabaseProductVersion" -> "5.7.44";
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
                    default -> defaultReturn(m.getReturnType());
                }
        );
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (p, m, a) -> switch (m.getName()) {
                    case "getConnection" -> {
                        CONNECTION_CALLS.incrementAndGet();
                        yield conn;
                    }
                    case "unwrap" -> {
                        Class<?> iface = (Class<?>) a[0];
                        if (iface.isInstance(p)) yield p;
                        throw new IllegalArgumentException();
                    }
                    case "isWrapperFor" -> ((Class<?>) a[0]).isInstance(p);
                    case "toString" -> "StubValidationMySqlDataSource";
                    case "hashCode" -> System.identityHashCode(p);
                    case "equals" -> p == a[0];
                    default -> defaultReturn(m.getReturnType());
                }
        );
    }

    private static Object defaultReturn(Class<?> type) {
        if (!type.isPrimitive()) return null;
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
}
