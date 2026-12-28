package io.github.codingox.deferx.internal.metrics;

import io.github.codingox.deferx.DeferXTerminalFailureEvent;
import io.github.codingox.deferx.DeferXTerminalFailureNotifier;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.autoconfigure.DeferXAutoConfiguration;
import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.jdbc.DeferXDatabaseDialect;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.worker.DeferXWorker;
import io.github.codingox.deferx.internal.worker.WorkerDiagnostics;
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
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ADR-0019 L1 单元测试：
 * 覆盖 {@link MicrometerDeferXMetricsBridge} 低基数映射与负时延截断、
 * {@link WorkerObservability} 按 {@code event_type} 拆分成功时延及故障隔离、
 * {@link DeferXWorker} 同步通知回调顺序/隔离/非终态不触发，以及
 * {@link DeferXAutoConfiguration} 可选 Micrometer 自动装配分支。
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
    void shouldSplitSuccessLatencyByEventTypeKeepGlobalStatsAndIsolateSinkFailures() throws Exception {
        WorkerObservability obs = new WorkerObservability();
        obs.setMetricsSink(new WorkerObservability.MetricsSink() {
            @Override
            public void recordTaskSuccess(String eventType, Long scheduledToFinishedMillis) {
                throw new RuntimeException("metrics boom");
            }

            @Override
            public void recordTerminalFailure(
                    String eventType,
                    TerminalFailureCategory category,
                    TerminalFailureSubReason subReason) {
                throw new RuntimeException("terminal metrics boom");
            }
        });

        Method recordSuccess = WorkerObservability.class.getDeclaredMethod(
                "recordTaskSuccess", WorkerDiagnostics.TaskSuccessEvent.class);
        recordSuccess.setAccessible(true);
        Instant now = Instant.parse("2026-12-25T07:00:00Z");
        recordSuccess.invoke(obs, new WorkerDiagnostics.TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 1, now.minusMillis(100), now, 100L));
        recordSuccess.invoke(obs, new WorkerDiagnostics.TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 1, now.minusMillis(300), now, 300L));
        recordSuccess.invoke(obs, new WorkerDiagnostics.TaskSuccessEvent(
                UUID.randomUUID(), UUID.randomUUID(), "BETA", 1, now.minusMillis(50), now, 50L));

        WorkerObservability.Snapshot snap = obs.snapshot();
        assertThat(snap.scheduledToFinishedStats()).isEqualTo(
                new WorkerObservability.LatencyStats(3L, 450L, 50L, 300L));
        assertThat(snap.scheduledToFinishedStatsByEventType().get("ALPHA")).isEqualTo(
                new WorkerObservability.LatencyStats(2L, 400L, 100L, 300L));
        assertThat(snap.scheduledToFinishedStatsByEventType().get("BETA")).isEqualTo(
                new WorkerObservability.LatencyStats(1L, 50L, 50L, 50L));

        Method recordTerminal = WorkerObservability.class.getDeclaredMethod(
                "recordTerminalFailure", WorkerDiagnostics.TerminalFailureEvent.class);
        recordTerminal.setAccessible(true);
        recordTerminal.invoke(obs, new WorkerDiagnostics.TerminalFailureEvent(
                UUID.randomUUID(), UUID.randomUUID(), "ALPHA", 2, 2,
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER,
                "LISTENER:boom", now));

        assertThat(obs.snapshot().terminalFailureCounts().get(
                new WorkerObservability.TerminalFailureCounterKey(
                        "ALPHA",
                        TerminalFailureCategory.NON_RETRYABLE,
                        TerminalFailureSubReason.LISTENER)))
                .isEqualTo(1L);
    }

    @Test
    void shouldInvokeNotifiersSynchronouslyInOrderAndIsolateExceptions() throws Exception {
        DeferXWorker worker = newMinimalWorker();
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        worker.setMetricsSink(new MicrometerDeferXMetricsBridge(registry));

        List<String> order = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> callerThread = new AtomicReference<>();
        AtomicReference<DeferXTerminalFailureEvent> captured = new AtomicReference<>();

        DeferXTerminalFailureNotifier firstThrows = event -> {
            order.add("first");
            throw new RuntimeException("notifier 1 boom");
        };
        DeferXTerminalFailureNotifier secondReceives = event -> {
            order.add("second");
            callerThread.set(Thread.currentThread());
            captured.set(event);
        };
        worker.setTerminalFailureNotifiers(List.of(firstThrows, secondReceives));

        UUID taskId = UUID.randomUUID();
        Instant finishedAt = Instant.parse("2026-12-25T07:05:00Z");
        WorkerDiagnostics.TerminalFailureEvent internal = new WorkerDiagnostics.TerminalFailureEvent(
                taskId,
                UUID.randomUUID(),
                "ORDER_CLOSE",
                5,
                5,
                TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                TerminalFailureSubReason.LEASE_EXPIRED,
                "LEASE:expired",
                finishedAt);

        Method emit = DeferXWorker.class.getDeclaredMethod(
                "emitTerminalFailureSafely", WorkerDiagnostics.TerminalFailureEvent.class);
        emit.setAccessible(true);
        emit.invoke(worker, internal);

        assertThat(order).containsExactly("first", "second");
        assertThat(callerThread.get()).isSameAs(Thread.currentThread());
        assertThat(captured.get()).isEqualTo(new DeferXTerminalFailureEvent(
                taskId,
                "ORDER_CLOSE",
                5,
                5,
                TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED,
                TerminalFailureSubReason.LEASE_EXPIRED,
                "LEASE:expired",
                finishedAt));
        assertThat(registry.get("deferx.task.terminal_failed")
                .tag("event_type", "ORDER_CLOSE")
                .tag("category", "LEASE_EXPIRED_EXHAUSTED")
                .tag("sub_reason", "LEASE_EXPIRED")
                .counter().count()).isEqualTo(1.0);

        // 空白 eventType 复用 WorkerObservability.safeEventType 归一为 UNKNOWN
        captured.set(null);
        emit.invoke(worker, new WorkerDiagnostics.TerminalFailureEvent(
                taskId,
                UUID.randomUUID(),
                "   ",
                1,
                1,
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER,
                null,
                finishedAt));
        assertThat(captured.get()).isNotNull();
        assertThat(captured.get().eventType()).isEqualTo("UNKNOWN");
        assertThat(captured.get().lastError()).isNull();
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

    private static DeferXWorker newMinimalWorker() {
        DataSource ds = newMySqlSchemaStubDataSource();
        PlatformTransactionManager tx = new PlatformTransactionManager() {
            @Override
            public TransactionStatus getTransaction(TransactionDefinition definition) {
                return new SimpleTransactionStatus();
            }

            @Override
            public void commit(TransactionStatus status) {
            }

            @Override
            public void rollback(TransactionStatus status) {
            }
        };
        DeferXJdbcResources resources = new DeferXJdbcResources(
                "stub", ds, ds, "stubTx", tx, DeferXDatabaseDialect.MYSQL);
        DeferXProperties props = new DeferXProperties();
        props.getWorker().setConcurrency(1);
        props.getExecution().setLeaseDuration(Duration.ofSeconds(10));
        props.getExecution().setRenewInterval(Duration.ofSeconds(5));
        props.getExecution().setMaxDuration(Duration.ofSeconds(30));
        return new DeferXWorker(resources, new DeferXEventRegistry(), props, new DeferXEventCodec(), null);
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
