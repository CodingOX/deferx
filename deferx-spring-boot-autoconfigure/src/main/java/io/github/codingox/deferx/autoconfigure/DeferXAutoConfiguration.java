package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.DeferXScheduler;
import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.util.ClassUtils;

/**
 * DeferX Spring Boot 3 自动配置入口。
 *
 * <p>顶层类不直接引用任何 JDBC、事务或 Redis 可选类型，仅通过 {@code afterName} 声明顺序，
 * 确保在 {@code deferx.enabled=false} 且类路径缺少可选依赖时仍可安全加载。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration",
        "org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration",
        "org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration",
        "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.MetricsAutoConfiguration",
        "org.springframework.boot.actuate.autoconfigure.metrics.CompositeMeterRegistryAutoConfiguration"
})
@EnableConfigurationProperties(DeferXProperties.class)
public class DeferXAutoConfiguration {

    private static final String JDBC_TX_MANAGER_CLASS =
            "org.springframework.jdbc.datasource.DataSourceTransactionManager";
    private static final String PLATFORM_TX_MANAGER_CLASS =
            "org.springframework.transaction.PlatformTransactionManager";
    private static final String DATASOURCE_CLASS = "javax.sql.DataSource";

    /**
     * 全局禁用分支：{@code deferx.enabled=false} 优先于全部子开关，零 DB/Redis 探测、零后台活动。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "deferx", name = "enabled", havingValue = "false")
    static class DisabledConfiguration {

        @Bean
        DeferXScheduler deferXScheduler() {
            return new DisabledDeferXScheduler();
        }
    }

    /**
     * 全局启用分支（默认启用）。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "deferx", name = "enabled", havingValue = "true", matchIfMissing = true)
    static class EnabledConfiguration {

        /**
         * 类路径缺少任一必需的 JDBC / 事务 API 时立即启动失败，与 {@link JdbcEnabledConfiguration} 严格互补。
         */
        @Configuration(proxyBeanMethods = false)
        @Conditional(AnyJdbcClassMissingCondition.class)
        static class MissingJdbcDependenciesConfiguration {

            @Bean
            DeferXScheduler deferXMissingJdbcDependenciesFailure() {
                throw new IllegalStateException(
                        "DeferX 已启用 (deferx.enabled=true)，但当前类路径缺少必需的 Spring JDBC / DataSource 依赖；"
                                + "请引入 spring-boot-starter-jdbc 或显式设置 deferx.enabled=false"
                );
            }
        }

        /**
         * 当 {@code javax.sql.DataSource}、{@code DataSourceTransactionManager}、
         * {@code PlatformTransactionManager} 中任一缺失时匹配，避免手工剔除依赖时出现启动静默空档。
         */
        static final class AnyJdbcClassMissingCondition implements Condition {
            @Override
            public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
                ClassLoader cl = context.getClassLoader();
                return !ClassUtils.isPresent(DATASOURCE_CLASS, cl)
                        || !ClassUtils.isPresent(JDBC_TX_MANAGER_CLASS, cl)
                        || !ClassUtils.isPresent(PLATFORM_TX_MANAGER_CLASS, cl);
            }
        }

        /**
         * JDBC 类存在时解析唯一匹配的 DataSource / 事务管理器，校验方言与表结构，并注册监听器与调度器。
         */
        @Configuration(proxyBeanMethods = false)
        @ConditionalOnClass(name = {
                DATASOURCE_CLASS,
                JDBC_TX_MANAGER_CLASS,
                PLATFORM_TX_MANAGER_CLASS
        })
        static class JdbcEnabledConfiguration {

            @Bean
            io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources deferXJdbcResources(
                    ListableBeanFactory beanFactory) {
                return io.github.codingox.deferx.internal.jdbc.DeferXJdbcResourceResolver.resolve(beanFactory);
            }

            @Bean
            io.github.codingox.deferx.internal.event.DeferXEventRegistry deferXEventRegistry() {
                return new io.github.codingox.deferx.internal.event.DeferXEventRegistry();
            }

            @Bean
            io.github.codingox.deferx.internal.event.DeferXListenerRegistrar deferXListenerRegistrar(
                    ListableBeanFactory beanFactory,
                    io.github.codingox.deferx.internal.event.DeferXEventRegistry eventRegistry,
                    DeferXProperties properties) {
                return new io.github.codingox.deferx.internal.event.DeferXListenerRegistrar(
                        beanFactory, eventRegistry, properties);
            }

            @Bean
            io.github.codingox.deferx.internal.event.DeferXEventCodec deferXEventCodec() {
                return new io.github.codingox.deferx.internal.event.DeferXEventCodec();
            }

            @Bean
            io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository deferXTaskRepository(
                    io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources resources) {
                return new io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository(resources);
            }

            @Bean
            DeferXScheduler deferXScheduler(
                    io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources resources,
                    io.github.codingox.deferx.internal.event.DeferXEventRegistry eventRegistry,
                    io.github.codingox.deferx.internal.event.DeferXEventCodec eventCodec,
                    io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository taskRepository,
                    org.springframework.beans.factory.ObjectProvider<io.github.codingox.deferx.internal.redis.DeferXRedisIndex> redisIndex) {
                return new io.github.codingox.deferx.internal.scheduler.JdbcDeferXScheduler(
                        resources, eventRegistry, eventCodec, taskRepository, redisIndex.getIfAvailable());
            }

            @Bean
            io.github.codingox.deferx.internal.worker.DeferXWorker deferXWorker(
                    io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources resources,
                    io.github.codingox.deferx.internal.event.DeferXEventRegistry eventRegistry,
                    DeferXProperties properties,
                    io.github.codingox.deferx.internal.event.DeferXEventCodec eventCodec,
                    io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository taskRepository,
                    org.springframework.beans.factory.ObjectProvider<io.github.codingox.deferx.internal.redis.DeferXRedisIndex> redisIndex,
                    org.springframework.beans.factory.ObjectProvider<io.github.codingox.deferx.DeferXTerminalFailureNotifier> terminalFailureNotifiers,
                    org.springframework.beans.factory.ObjectProvider<io.github.codingox.deferx.internal.worker.WorkerObservability.MetricsSink> metricsSink) {
                return new io.github.codingox.deferx.internal.worker.DeferXWorker(
                        resources, eventRegistry, properties, eventCodec, taskRepository, redisIndex.getIfAvailable(),
                        terminalFailureNotifiers.orderedStream().toList(),
                        metricsSink.getIfAvailable(() -> io.github.codingox.deferx.internal.worker.WorkerObservability.MetricsSink.NO_OP));
            }

            /**
             * 可选 Micrometer 指标桥接：仅在类路径存在 MeterRegistry 且容器存在唯一（含 {@code @Primary}）
             * 注册表时启用；不存在或存在多注册表歧义时安全回退 {@code NO_OP}，不阻断启动（ADR-0019）。
             */
            @Configuration(proxyBeanMethods = false)
            @ConditionalOnClass(name = "io.micrometer.core.instrument.MeterRegistry")
            static class MicrometerMetricsConfiguration {

                private static final org.apache.commons.logging.Log metricsLog =
                        org.apache.commons.logging.LogFactory.getLog(MicrometerMetricsConfiguration.class);

                @Bean
                io.github.codingox.deferx.internal.worker.WorkerObservability.MetricsSink deferXMetricsSink(
                        ListableBeanFactory beans) {
                    var type = io.micrometer.core.instrument.MeterRegistry.class;
                    var registry = beans.getBeanProvider(type).getIfUnique();
                    if (registry != null) {
                        return new io.github.codingox.deferx.internal.metrics.MicrometerDeferXMetricsBridge(registry);
                    }
                    String[] candidates = beans.getBeanNamesForType(type);
                    if (candidates.length > 1) {
                        metricsLog.warn("DeferX 检测到多个非 @Primary MeterRegistry Bean，已跳过自动指标桥接: "
                                + java.util.Arrays.toString(candidates));
                    }
                    return io.github.codingox.deferx.internal.worker.WorkerObservability.MetricsSink.NO_OP;
                }
            }

            /**
             * 终态清理独立于 Worker：Worker 关闭时仍可按保留期分批删除历史。
             */
            @Bean
            io.github.codingox.deferx.internal.cleanup.DeferXCleanup deferXCleanup(
                    io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources resources,
                    DeferXProperties properties,
                    io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository taskRepository) {
                return new io.github.codingox.deferx.internal.cleanup.DeferXCleanup(
                        resources, properties, taskRepository);
            }

            /**
             * 显式开启 Redis 加速、无原生 SPI，且类路径缺少 Spring Data Redis 时立即启动失败（ADR-0009 / ADR-0021），
             * 与 {@link RedisEnabledConfiguration} / {@link SpiRedisEnabledConfiguration} 严格互补，禁止静默降级为纯 DB。
             */
            @Configuration(proxyBeanMethods = false)
            @ConditionalOnProperty(prefix = "deferx.redis", name = "enabled", havingValue = "true")
            @ConditionalOnMissingClass("org.springframework.data.redis.connection.RedisConnectionFactory")
            @ConditionalOnMissingBean(DeferXRedisAcceleratorFactory.class)
            static class MissingRedisDependenciesConfiguration {

                @Bean
                io.github.codingox.deferx.internal.redis.DeferXRedisIndex deferXMissingRedisDependenciesFailure() {
                    throw new IllegalStateException(
                            "DeferX Redis 加速已启用 (deferx.redis.enabled=true)，但当前类路径缺少必需的 Spring Data Redis 依赖（RedisConnectionFactory）；"
                                    + "请引入 spring-boot-starter-data-redis、提供自定义 DeferXRedisAcceleratorFactory Bean，"
                                    + "或显式设置 deferx.redis.enabled=false"
                    );
                }
            }

            /**
             * Tier 1：唯一 {@link DeferXRedisAcceleratorFactory}，零 Spring Data Redis 类型引用。
             */
            @Configuration(proxyBeanMethods = false)
            @ConditionalOnProperty(prefix = "deferx.redis", name = "enabled", havingValue = "true")
            @ConditionalOnBean(DeferXRedisAcceleratorFactory.class)
            static class SpiRedisEnabledConfiguration {

                @Bean
                DeferXRedisAccelerator deferXRedisAccelerator(
                        ListableBeanFactory beans, DeferXProperties properties,
                        org.springframework.core.env.Environment environment) {
                    var factory = io.github.codingox.deferx.internal.redis.DeferXRedisSpiSupport.uniqueFactory(beans);
                    var target = io.github.codingox.deferx.internal.redis.DeferXRedisTargets.resolve(
                            properties, environment);
                    return io.github.codingox.deferx.internal.redis.DeferXRedisSpiSupport.createAccelerator(
                            factory, target);
                }

                @Bean
                io.github.codingox.deferx.internal.redis.DeferXRedisIndex deferXRedisIndex(
                        DeferXRedisAccelerator accelerator) {
                    return io.github.codingox.deferx.internal.redis.DeferXRedisSpiSupport.boundedIndex(accelerator);
                }

                @Bean
                @ConditionalOnProperty(prefix = "deferx.worker", name = "enabled", havingValue = "true", matchIfMissing = true)
                io.github.codingox.deferx.internal.redis.DeferXWakeSubscription deferXRedisWakeSubscription(
                        DeferXRedisAccelerator accelerator,
                        io.github.codingox.deferx.internal.worker.DeferXWorker worker) {
                    return io.github.codingox.deferx.internal.redis.DeferXRedisSpiSupport.wakeSubscription(
                            accelerator, worker::signalRedisWake, worker::signalRedisSubscribed);
                }
            }

            /**
             * Tier 2 / 3：无原生 SPI 时复用唯一 Provider 或宿主 {@code RedisConnectionFactory}。
             * 顶层类体不 import Redis 类型。
             */
            @Configuration(proxyBeanMethods = false)
            @ConditionalOnProperty(prefix = "deferx.redis", name = "enabled", havingValue = "true")
            @ConditionalOnClass(name = "org.springframework.data.redis.connection.RedisConnectionFactory")
            @ConditionalOnMissingBean(DeferXRedisAcceleratorFactory.class)
            static class RedisEnabledConfiguration {

                @Bean
                io.github.codingox.deferx.internal.redis.DeferXManagedRedisConnectionFactory deferXManagedRedisConnectionFactory(
                        ListableBeanFactory beans) {
                    return io.github.codingox.deferx.internal.redis.SpringDataDeferXRedisSupport.managedLifecycle(beans);
                }

                @Bean
                io.github.codingox.deferx.internal.redis.LuaDeferXRedisIndex deferXRedisIndex(
                        ListableBeanFactory beans, DeferXProperties properties,
                        org.springframework.core.env.Environment environment,
                        io.github.codingox.deferx.internal.redis.DeferXManagedRedisConnectionFactory managedFactory) {
                    // managedFactory 仅建立销毁依赖：索引通道先于托管工厂关闭，避免 afterCommit 打向已停工厂
                    java.util.Objects.requireNonNull(managedFactory, "managedFactory");
                    var target = io.github.codingox.deferx.internal.redis.DeferXRedisTargets.resolve(
                            properties, environment);
                    return new io.github.codingox.deferx.internal.redis.LuaDeferXRedisIndex(
                            io.github.codingox.deferx.internal.redis.SpringDataDeferXRedisSupport.resolveFactory(beans),
                            target.prefix());
                }

                @Bean
                @ConditionalOnProperty(prefix = "deferx.worker", name = "enabled", havingValue = "true", matchIfMissing = true)
                io.github.codingox.deferx.internal.redis.DeferXWakeSubscription deferXRedisWakeSubscription(
                        ListableBeanFactory beans,
                        io.github.codingox.deferx.internal.redis.LuaDeferXRedisIndex index,
                        io.github.codingox.deferx.internal.worker.DeferXWorker worker,
                        io.github.codingox.deferx.internal.redis.DeferXManagedRedisConnectionFactory managedFactory) {
                    java.util.Objects.requireNonNull(managedFactory, "managedFactory");
                    return io.github.codingox.deferx.internal.redis.DeferXRedisWakeSubscriptionFactory.create(
                            io.github.codingox.deferx.internal.redis.SpringDataDeferXRedisSupport.resolveFactory(beans),
                            index.wakeChannel(), worker::signalRedisWake,
                            worker::signalRedisSubscribed);
                }
            }
        }
    }
}
