package io.github.codingox.deferx.starter;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

/**
 * Starter 类路径（无 JDBC/Redis 依赖）下的全局禁用与启用缺依赖对照验收测试。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
class DeferXDisabledModeStarterTest {

    @Test
    void shouldInjectDisabledSchedulerAndRejectAllEntriesWhenGloballyDisabledWithSubSwitchesEnabled() {
        SpringApplication app = new SpringApplication(ConsumerApplication.class);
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

            DeferXScheduler scheduler = ctx.getBean(SchedulerHolder.class).scheduler();
            assertThat(scheduler).isNotNull();

            SampleDelayedEvent sampleEvent = new SampleDelayedEvent("ord-1001");
            Instant targetTime = Instant.parse("2026-12-23T12:00:00Z");
            Duration delay = Duration.ofMinutes(5);
            UUID taskId = UUID.fromString("00000000-0000-0000-0000-000000000001");

            verifyDisabledRejection(() -> scheduler.schedule(sampleEvent, targetTime));
            verifyDisabledRejection(() -> scheduler.schedule(sampleEvent, targetTime, "remark"));
            verifyDisabledRejection(() -> scheduler.schedule(sampleEvent, delay));
            verifyDisabledRejection(() -> scheduler.schedule(sampleEvent, delay, "remark"));
            verifyDisabledRejection(() -> scheduler.reschedule(taskId, targetTime));
            verifyDisabledRejection(() -> scheduler.reschedule(SampleDelayedEvent.class, "ord-1001", targetTime));
            verifyDisabledRejection(() -> scheduler.cancel(taskId));
            verifyDisabledRejection(() -> scheduler.cancel(SampleDelayedEvent.class, "ord-1001"));
            verifyDisabledRejection(() -> scheduler.find(taskId));
            verifyDisabledRejection(() -> scheduler.find(SampleDelayedEvent.class, "ord-1001"));
        } finally {
            if (ctx != null) {
                ctx.close();
            }
        }
    }

    @Test
    void shouldFailStartupClearlyWhenEnabledWithoutJdbcDependenciesOnStarterClasspath() {
        SpringApplication app = new SpringApplication(ConsumerApplication.class);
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
            fail("deferx.enabled=true 且 Starter 类路径缺少 JDBC/DataSource 依赖时，应用不得静默启动");
        }

        String summary = flattenMessages(startupError).toLowerCase(Locale.ROOT);
        assertThat(summary)
                .as("启动异常链应明确指出 DeferX 缺少必需的 JDBC / DataSource 资源，实际异常链：%s", summary)
                .contains("deferx")
                .containsAnyOf("datasource", "jdbc");
    }

    private static void verifyDisabledRejection(Runnable invocation) {
        assertThatThrownBy(invocation::run)
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deferx.enabled=false");
    }

    private static String flattenMessages(Throwable root) {
        StringBuilder buffer = new StringBuilder();
        Throwable cursor = root;
        while (cursor != null) {
            buffer.append(cursor.getClass().getName()).append(": ").append(cursor.getMessage()).append('\n');
            cursor = cursor.getCause();
        }
        return buffer.toString();
    }

    @DeferXType("order.timeout")
    record SampleDelayedEvent(@DeferXKey String orderNo) {
    }

    static final class SchedulerHolder {
        private final DeferXScheduler scheduler;

        SchedulerHolder(DeferXScheduler scheduler) {
            this.scheduler = scheduler;
        }

        DeferXScheduler scheduler() {
            return scheduler;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class ConsumerApplication {

        @Bean
        SchedulerHolder schedulerHolder(DeferXScheduler scheduler) {
            return new SchedulerHolder(scheduler);
        }
    }
}
