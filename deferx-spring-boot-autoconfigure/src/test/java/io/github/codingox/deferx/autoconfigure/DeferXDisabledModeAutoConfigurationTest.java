package io.github.codingox.deferx.autoconfigure;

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
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * autoconfigure 模块全局禁用分支零探测与启用缺 JDBC 对照测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXDisabledModeAutoConfigurationTest {

    @Test
    void shouldPerformZeroJdbcRedisProbesAndZeroBackgroundActivityWhenDisabled() {
        AtomicInteger dsConnectionCalls = new AtomicInteger();
        AtomicInteger redisFactoryCalls = new AtomicInteger();
        ProbeCountersHolder.reset(dsConnectionCalls, redisFactoryCalls);

        Set<Long> threadIdsBefore = Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getId)
                .collect(Collectors.toSet());

        SpringApplication app = new SpringApplication(DisabledProbeApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext ctx = null;
        try {
            ctx = app.run(
                    "--deferx.enabled=false",
                    "--deferx.worker.enabled=true",
                    "--deferx.cleanup.enabled=true",
                    "--deferx.redis.enabled=true"
            );
            assertThat(ctx.isActive()).isTrue();

            DeferXScheduler scheduler = ctx.getBean(SchedulerConsumer.class).scheduler();
            assertThat(scheduler).isNotNull();

            ProbeEvent event = new ProbeEvent("ord-probe-1");
            Instant targetTime = Instant.parse("2026-12-23T12:00:00Z");
            Duration delay = Duration.ofMinutes(5);
            UUID taskId = UUID.fromString("00000000-0000-0000-0000-000000000002");

            assertDisabledException(() -> scheduler.schedule(event, targetTime));
            assertDisabledException(() -> scheduler.schedule(event, targetTime, "probe"));
            assertDisabledException(() -> scheduler.schedule(event, delay));
            assertDisabledException(() -> scheduler.schedule(event, delay, "probe"));
            assertDisabledException(() -> scheduler.reschedule(taskId, targetTime));
            assertDisabledException(() -> scheduler.reschedule(ProbeEvent.class, "ord-probe-1", targetTime));
            assertDisabledException(() -> scheduler.cancel(taskId));
            assertDisabledException(() -> scheduler.cancel(ProbeEvent.class, "ord-probe-1"));
            assertDisabledException(() -> scheduler.find(taskId));
            assertDisabledException(() -> scheduler.find(ProbeEvent.class, "ord-probe-1"));

            assertThat(dsConnectionCalls.get())
                    .as("deferx.enabled=false 时 DeferX 不得调用 DataSource.getConnection()")
                    .isZero();
            assertThat(redisFactoryCalls.get())
                    .as("deferx.enabled=false 时 DeferX 不得探测 RedisConnectionFactory")
                    .isZero();

            Set<String> newDeferXThreads = Thread.getAllStackTraces().keySet().stream()
                    .filter(t -> !threadIdsBefore.contains(t.getId()))
                    .map(Thread::getName)
                    .filter(name -> name != null && name.toLowerCase(Locale.ROOT).contains("deferx"))
                    .collect(Collectors.toSet());
            assertThat(newDeferXThreads)
                    .as("deferx.enabled=false 时不得启动任何 DeferX 后台线程")
                    .isEmpty();

            Map<String, SmartLifecycle> lifecycles = ctx.getBeansOfType(SmartLifecycle.class);
            lifecycles.forEach((name, lifecycle) -> {
                String combined = (name + " " + lifecycle.getClass().getName()).toLowerCase(Locale.ROOT);
                if (combined.contains("deferx")) {
                    assertThat(lifecycle.isRunning())
                            .as("deferx.enabled=false 时 DeferX SmartLifecycle [%s] 不得运行", name)
                            .isFalse();
                }
            });
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }
    }

    @Test
    void shouldFailStartupClearlyWhenEnabledButMissingDataSourceAndTransactionManager() {
        SpringApplication app = new SpringApplication(EmptyJdbcApplication.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        ConfigurableApplicationContext ctx = null;
        Throwable startupError = null;
        try {
            ctx = app.run(
                    "--deferx.enabled=true",
                    "--deferx.redis.enabled=false"
            );
        } catch (Throwable ex) {
            startupError = ex;
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }

        if (startupError == null) {
            fail("deferx.enabled=true 且缺少 DataSource / PlatformTransactionManager 时，应用不得静默启动");
        }

        String summary = flattenMessages(startupError).toLowerCase(Locale.ROOT);
        assertThat(summary)
                .as("启动异常链应明确指出 DeferX 缺少必需的 JDBC / DataSource / 事务管理器资源，实际异常链：%s", summary)
                .contains("deferx")
                .containsAnyOf("datasource", "jdbc");
    }

    private static void assertDisabledException(Runnable action) {
        assertThatThrownBy(action::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deferx.enabled=false");
    }

    private static String flattenMessages(Throwable root) {
        StringBuilder sb = new StringBuilder();
        Throwable current = root;
        while (current != null) {
            sb.append(current.getClass().getName()).append(": ").append(current.getMessage()).append('\n');
            current = current.getCause();
        }
        return sb.toString();
    }

    @DeferXType("ORDER_PROBE")
    record ProbeEvent(@DeferXKey String orderNo) {
    }

    static final class ProbeCountersHolder {
        private static AtomicInteger dsCalls = new AtomicInteger();
        private static AtomicInteger redisCalls = new AtomicInteger();

        static void reset(AtomicInteger ds, AtomicInteger redis) {
            dsCalls = ds;
            redisCalls = redis;
        }

        static AtomicInteger dsCalls() {
            return dsCalls;
        }

        static AtomicInteger redisCalls() {
            return redisCalls;
        }
    }

    static final class SchedulerConsumer {
        private final DeferXScheduler scheduler;

        SchedulerConsumer(DeferXScheduler scheduler) {
            this.scheduler = scheduler;
        }

        DeferXScheduler scheduler() {
            return scheduler;
        }
    }

    static final class InvalidSignatureListenerBean {
        @DeferXListener
        public String invalidZeroArgListener() {
            return "ignored-when-disabled";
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
    static class DisabledProbeApplication {

        @Bean
        DataSource countingDataSource() {
            AtomicInteger counter = ProbeCountersHolder.dsCalls();
            return (DataSource) Proxy.newProxyInstance(
                    DataSource.class.getClassLoader(),
                    new Class<?>[]{DataSource.class},
                    (proxy, method, args) -> {
                        String name = method.getName();
                        if ("toString".equals(name)) {
                            return "CountingDataSourceProxy";
                        }
                        if ("hashCode".equals(name)) {
                            return System.identityHashCode(proxy);
                        }
                        if ("equals".equals(name)) {
                            return proxy == args[0];
                        }
                        if ("unwrap".equals(name)) {
                            Class<?> iface = (Class<?>) args[0];
                            if (iface.isInstance(proxy)) {
                                return proxy;
                            }
                            throw new IllegalArgumentException("无法解包类型: " + iface.getName());
                        }
                        if ("isWrapperFor".equals(name)) {
                            Class<?> iface = (Class<?>) args[0];
                            return iface.isInstance(proxy);
                        }
                        if ("getConnection".equals(name)) {
                            counter.incrementAndGet();
                            throw new AssertionError("deferx.enabled=false 时不得获取 JDBC 连接");
                        }
                        throw new AssertionError("deferx.enabled=false 时不得调用 DataSource." + name);
                    }
            );
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource countingDataSource) {
            return new DataSourceTransactionManager(countingDataSource);
        }

        @Bean
        RedisConnectionFactory countingRedisConnectionFactory() {
            AtomicInteger counter = ProbeCountersHolder.redisCalls();
            return (RedisConnectionFactory) Proxy.newProxyInstance(
                    RedisConnectionFactory.class.getClassLoader(),
                    new Class<?>[]{RedisConnectionFactory.class},
                    (proxy, method, args) -> {
                        String name = method.getName();
                        if ("toString".equals(name)) {
                            return "CountingRedisConnectionFactoryProxy";
                        }
                        if ("hashCode".equals(name)) {
                            return System.identityHashCode(proxy);
                        }
                        if ("equals".equals(name)) {
                            return proxy == args[0];
                        }
                        counter.incrementAndGet();
                        throw new AssertionError("deferx.enabled=false 时不得调用 RedisConnectionFactory." + name);
                    }
            );
        }

        @Bean
        InvalidSignatureListenerBean invalidSignatureListenerBean() {
            return new InvalidSignatureListenerBean();
        }

        @Bean
        SchedulerConsumer schedulerConsumer(DeferXScheduler scheduler) {
            return new SchedulerConsumer(scheduler);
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
    static class EmptyJdbcApplication {
    }
}
