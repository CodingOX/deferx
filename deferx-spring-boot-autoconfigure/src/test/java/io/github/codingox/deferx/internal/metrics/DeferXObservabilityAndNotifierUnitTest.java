package io.github.codingox.deferx.internal.metrics;

import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.autoconfigure.DeferXAutoConfiguration;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOperation;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DbOutcomeKind;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.DiscoverySource;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.HandoffOutcome;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics.ListenerOutcome;
import io.github.codingox.deferx.internal.worker.WorkerObservability;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ADR-0019 Micrometer 指标桥接与可选自动装配 L1 单元测试：
 * 覆盖 {@link MicrometerDeferXMetricsBridge} 低基数映射与负时延截断，以及
 * {@link DeferXAutoConfiguration} 可选 Micrometer 自动装配分支；
 * 内部观测聚合与通知分发隔离行为已由同包 {@code WorkerObservabilityUnitTest} 无反射直测。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
class DeferXObservabilityAndNotifierUnitTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
            .withUserConfiguration(MinimalJdbcConfig.class)
            .withPropertyValues(
                    "deferx.worker.enabled=false",
                    "deferx.cleanup.enabled=false",
                    "deferx.redis.enabled=false");

    @Test
    void shouldBridgeAllEightLowCardinalityMetricsAndClampNegativeLatency() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        MicrometerDeferXMetricsBridge bridge = new MicrometerDeferXMetricsBridge(registry);

        bridge.recordDiscovery(DiscoverySource.DB);
        bridge.recordClaim("ORDER_CLOSE", DiscoverySource.DB, DbOutcomeKind.COMMITTED);
        bridge.recordHandoff("ORDER_CLOSE", HandoffOutcome.ENTERED);
        bridge.recordListener("ORDER_CLOSE", ListenerOutcome.SUCCESS, TimeUnit.MILLISECONDS.toNanos(12));
        bridge.recordWriteback("ORDER_CLOSE", DbOperation.COMPLETE_SUCCESS, DbOutcomeKind.COMMITTED);
        bridge.recordTaskSuccess("ORDER_CLOSE", 150L);
        bridge.recordTaskSuccess("REMIND_SMS", -25L);
        bridge.recordTaskSuccess("NO_LATENCY", null);
        bridge.recordTerminalFailure(
                "ORDER_CLOSE",
                TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                TerminalFailureSubReason.LISTENER);

        assertThat(registry.get("deferx.worker.discovery")
                .tag("source", "DB").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("deferx.worker.claim")
                .tag("event_type", "ORDER_CLOSE").tag("source", "DB").tag("outcome", "COMMITTED")
                .counter().count()).isEqualTo(1.0);
        assertThat(registry.get("deferx.worker.handoff")
                .tag("event_type", "ORDER_CLOSE").tag("outcome", "ENTERED")
                .counter().count()).isEqualTo(1.0);
        assertThat(registry.get("deferx.worker.listener")
                .tag("event_type", "ORDER_CLOSE").tag("outcome", "SUCCESS")
                .timer().count()).isEqualTo(1L);
        assertThat(registry.get("deferx.worker.listener")
                .tag("event_type", "ORDER_CLOSE").tag("outcome", "SUCCESS")
                .timer().totalTime(TimeUnit.MILLISECONDS)).isEqualTo(12.0);
        assertThat(registry.get("deferx.worker.writeback")
                .tag("event_type", "ORDER_CLOSE")
                .tag("operation", "COMPLETE_SUCCESS")
                .tag("outcome", "COMMITTED")
                .counter().count()).isEqualTo(1.0);
        assertThat(registry.get("deferx.task.success")
                .tag("event_type", "ORDER_CLOSE").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("deferx.task.scheduled_to_finished")
                .tag("event_type", "ORDER_CLOSE").timer().totalTime(TimeUnit.MILLISECONDS)).isEqualTo(150.0);
        // 负时延在 Micrometer Timer 中截断为 0ms，保证 count 不丢
        assertThat(registry.get("deferx.task.scheduled_to_finished")
                .tag("event_type", "REMIND_SMS").timer().count()).isEqualTo(1L);
        assertThat(registry.get("deferx.task.scheduled_to_finished")
                .tag("event_type", "REMIND_SMS").timer().totalTime(TimeUnit.MILLISECONDS)).isEqualTo(0.0);
        assertThat(registry.get("deferx.task.success")
                .tag("event_type", "NO_LATENCY").counter().count()).isEqualTo(1.0);
        assertThat(registry.find("deferx.task.scheduled_to_finished")
                .tag("event_type", "NO_LATENCY").timer()).isNull();
        assertThat(registry.get("deferx.task.terminal_failed")
                .tag("event_type", "ORDER_CLOSE")
                .tag("category", "ATTEMPTS_EXHAUSTED")
                .tag("sub_reason", "LISTENER")
                .counter().count()).isEqualTo(1.0);

        // 核验全部 Meter 仅包含低基数标签
        List<String> allowedTags = List.of("source", "event_type", "outcome", "operation", "category", "sub_reason");
        for (Meter meter : registry.getMeters()) {
            for (Meter.Id id : List.of(meter.getId())) {
                id.getTags().forEach(tag -> assertThat(allowedTags).contains(tag.getKey()));
            }
        }
    }

    @Test
    void shouldAutoConfigureMetricsSinkAcrossOptionalRegistryPresenceAndDisabledMode() {
        // 1. 类路径缺少 MeterRegistry：正常启动且不注册 deferXMetricsSink
        contextRunner
                .withClassLoader(new FilteredClassLoader("io.micrometer.core.instrument.MeterRegistry"))
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).hasSingleBean(DeferXWorker.class);
                    assertThat(ctx).doesNotHaveBean(WorkerObservability.MetricsSink.class);
                });

        // 2. 类路径有 MeterRegistry 但容器无 Bean：回退 NO_OP
        contextRunner.run(ctx -> {
            assertThat(ctx).hasNotFailed();
            assertThat(ctx.getBean(WorkerObservability.MetricsSink.class))
                    .isSameAs(WorkerObservability.MetricsSink.NO_OP);
        });

        // 3. 容器存在唯一 SimpleMeterRegistry：自动装配 MicrometerDeferXMetricsBridge
        contextRunner
                .withUserConfiguration(SingleRegistryConfig.class)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx.getBean(WorkerObservability.MetricsSink.class))
                            .isInstanceOf(MicrometerDeferXMetricsBridge.class);
                });

        // 4. 容器存在多个非 @Primary MeterRegistry：安全回退 NO_OP 不炸启动
        contextRunner
                .withUserConfiguration(MultipleRegistriesConfig.class)
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx.getBean(WorkerObservability.MetricsSink.class))
                            .isSameAs(WorkerObservability.MetricsSink.NO_OP);
                });

        // 5. 全局禁用 deferx.enabled=false：即使存在 MeterRegistry 与 Notifier Bean 也零注册
        contextRunner
                .withUserConfiguration(SingleRegistryConfig.class, NotifierConfig.class)
                .withPropertyValues("deferx.enabled=false")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    assertThat(ctx).doesNotHaveBean(DeferXWorker.class);
                    assertThat(ctx).doesNotHaveBean(WorkerObservability.MetricsSink.class);
                });
    }

    private static DataSource newMySqlSchemaStubDataSource() {
        ResultSet emptyRs = (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[]{ResultSet.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "next", "isClosed" -> false;
                    case "close" -> null;
                    default -> null;
                });
        Statement stmt = (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "executeQuery" -> emptyRs;
                    case "close" -> null;
                    case "isClosed" -> false;
                    default -> null;
                });
        DatabaseMetaData meta = (DatabaseMetaData) Proxy.newProxyInstance(
                DatabaseMetaData.class.getClassLoader(),
                new Class<?>[]{DatabaseMetaData.class},
                (proxy, method, args) -> "getDatabaseProductName".equals(method.getName()) ? "MySQL" : null);
        Connection conn = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "getMetaData" -> meta;
                    case "createStatement" -> stmt;
                    case "close" -> null;
                    case "isClosed" -> false;
                    case "getAutoCommit" -> true;
                    default -> null;
                });
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, args) -> "getConnection".equals(method.getName()) ? conn : null);
    }

    @Configuration(proxyBeanMethods = false)
    static class MinimalJdbcConfig {
        @Bean
        DataSource dataSource() {
            return newMySqlSchemaStubDataSource();
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SingleRegistryConfig {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MultipleRegistriesConfig {
        @Bean
        MeterRegistry firstRegistry() {
            return new SimpleMeterRegistry();
        }

        @Bean
        MeterRegistry secondRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class NotifierConfig {
        @Bean
        DeferXTerminalFailureNotifier terminalFailureNotifier() {
            return event -> {
            };
        }
    }
}
