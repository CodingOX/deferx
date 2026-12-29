package io.github.codingox.deferx.autoconfigure;

import io.github.codingox.deferx.internal.redis.DeferXManagedRedisConnectionFactory;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import io.github.codingox.deferx.internal.redis.LuaDeferXRedisIndex;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.RedisConnectionFactory;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

/**
 * ADR-0021 三档 Redis 加速装配与冲突快失败 L1。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
class DeferXRedisIsolationAutoConfigurationTest {

    private static ApplicationContextRunner runner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(DeferXWorkerAndRedisConfigTest.StubJdbcOnlyBeans.class)
                .withPropertyValues(
                        "deferx.enabled=true",
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:iso",
                        "deferx.worker.enabled=false",
                        "deferx.cleanup.enabled=false"
                );
    }

    @Test
    void uniqueProviderAssemblesLuaIndexWithoutRedisConnectionFactoryBean() {
        RedisConnectionFactory dedicated = mock(RedisConnectionFactory.class);
        runner()
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.shared(dedicated))
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    assertThat(context).hasSingleBean(LuaDeferXRedisIndex.class);
                    assertThat(context.getBean(LuaDeferXRedisIndex.class).wakeChannel())
                            .isEqualTo("deferx:test:iso:wake");
                });
    }

    @Test
    void twoProvidersFailFastEvenWithPrimary() {
        runner()
                .withUserConfiguration(TwoProvidersWithPrimary.class)
                .run(context -> assertThat(flatten(context.getStartupFailure()))
                        .contains("DeferXRedisConnectionProvider"));
    }

    @Test
    void managedProviderRejectsFactoryRegisteredAsBean() {
        runner()
                .withUserConfiguration(ManagedFactoryAlsoRegistered.class)
                .run(context -> assertThat(flatten(context.getStartupFailure()))
                        .contains("managed")
                        .contains("shared"));
    }

    @Test
    void acceleratorFactoryWorksWithoutSpringDataRedisClass() {
        AtomicReference<DeferXRedisTarget> seen = new AtomicReference<>();
        runner()
                .withClassLoader(new FilteredClassLoader(
                        "org.springframework.data.redis.connection.RedisConnectionFactory"))
                .withBean(DeferXRedisAcceleratorFactory.class, () -> target -> {
                    seen.set(target);
                    return new MemoryAccelerator();
                })
                .run(context -> {
                    assertThat(context.getStartupFailure())
                            .as("原生 SPI 在缺 Spring Data Redis 时不得走 MissingRedis 失败分支")
                            .isNull();
                    assertThat(context).hasSingleBean(DeferXRedisAccelerator.class);
                    assertThat(context).hasSingleBean(DeferXRedisIndex.class);
                    assertThat(context).doesNotHaveBean(LuaDeferXRedisIndex.class);
                    assertThat(seen.get().queueKey()).isEqualTo("deferx:test:iso:queue");
                    assertThat(seen.get().wakeChannel()).isEqualTo("deferx:test:iso:wake");
                });
    }

    @Test
    void acceleratorFactoryTakesPrecedenceOverBusinessRedisConnectionFactory() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeferXAutoConfiguration.class))
                .withUserConfiguration(DeferXWorkerAndRedisConfigTest.StubJdbcAndRedisApp.class)
                .withPropertyValues(
                        "deferx.enabled=true",
                        "deferx.redis.enabled=true",
                        "deferx.redis.prefix=deferx:test:iso",
                        "deferx.worker.enabled=false",
                        "deferx.cleanup.enabled=false"
                )
                .withBean(DeferXRedisAcceleratorFactory.class, () -> target -> new MemoryAccelerator())
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    assertThat(context).hasSingleBean(DeferXRedisAccelerator.class);
                    assertThat(context).doesNotHaveBean(LuaDeferXRedisIndex.class);
                });
    }

    @Test
    void acceleratorFactoryConflictsWithProvider() {
        runner()
                .withBean(DeferXRedisAcceleratorFactory.class, () -> target -> new MemoryAccelerator())
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.shared(mock(RedisConnectionFactory.class)))
                .run(context -> assertThat(flatten(context.getStartupFailure()))
                        .contains("DeferXRedisAcceleratorFactory")
                        .contains("DeferXRedisConnectionProvider"));
    }

    @Test
    void twoAcceleratorFactoriesFailFast() {
        runner()
                .withBean("firstFactory", DeferXRedisAcceleratorFactory.class,
                        () -> target -> new MemoryAccelerator())
                .withBean("secondFactory", DeferXRedisAcceleratorFactory.class,
                        () -> target -> new MemoryAccelerator())
                .run(context -> assertThat(flatten(context.getStartupFailure()))
                        .contains("DeferXRedisAcceleratorFactory"));
    }

    @Test
    void managedHolderIsDisposableBeanNotSmartLifecycleAndIndexDependsOnIt() {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class, withSettings()
                .extraInterfaces(InitializingBean.class, DisposableBean.class));
        runner()
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.managed(factory))
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    DeferXManagedRedisConnectionFactory holder =
                            context.getBean(DeferXManagedRedisConnectionFactory.class);
                    assertThat(holder).isNotInstanceOf(SmartLifecycle.class);
                    assertThat(holder).isInstanceOf(DisposableBean.class);
                    DefaultListableBeanFactory bf = (DefaultListableBeanFactory) context.getBeanFactory();
                    assertThat(bf.getDependentBeans("deferXManagedRedisConnectionFactory"))
                            .contains("deferXRedisIndex");
                });
    }

    @Test
    void sharedFactoryIsNotDestroyedWhenContextCloses() throws Exception {
        AtomicInteger destroyed = new AtomicInteger();
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class, withSettings()
                .extraInterfaces(DisposableBean.class));
        doAnswer(invocation -> {
            destroyed.incrementAndGet();
            return null;
        }).when((DisposableBean) factory).destroy();
        runner()
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.shared(factory))
                .run(context -> assertThat(context.getStartupFailure()).isNull());
        assertThat(destroyed).hasValue(0);
    }

    @Test
    void managedFactoryIsDestroyedWhenContextCloses() throws Exception {
        AtomicInteger destroyed = new AtomicInteger();
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class, withSettings()
                .extraInterfaces(InitializingBean.class, DisposableBean.class));
        doAnswer(invocation -> {
            destroyed.incrementAndGet();
            return null;
        }).when((DisposableBean) factory).destroy();
        runner()
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.managed(factory))
                .run(context -> assertThat(context.getStartupFailure()).isNull());
        assertThat(destroyed).hasValue(1);
    }

    @Test
    void disabledRedisDoesNotInitializeManagedFactory() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class, withSettings()
                .extraInterfaces(InitializingBean.class, DisposableBean.class));
        runner()
                .withPropertyValues("deferx.redis.enabled=false")
                .withBean(DeferXRedisConnectionProvider.class,
                        () -> DeferXRedisConnectionProvider.managed(factory))
                .run(context -> {
                    assertThat(context.getStartupFailure()).isNull();
                    assertThat(context).doesNotHaveBean(LuaDeferXRedisIndex.class);
                    assertThat(context).doesNotHaveBean(DeferXManagedRedisConnectionFactory.class);
                });
        verify((InitializingBean) factory, never()).afterPropertiesSet();
        verify((DisposableBean) factory, never()).destroy();
    }

    @Test
    void acceleratorFactoryNullCreateFailsFast() {
        runner()
                .withBean(DeferXRedisAcceleratorFactory.class, () -> target -> null)
                .run(context -> assertThat(flatten(context.getStartupFailure()))
                        .contains("不得返回 null"));
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoProvidersWithPrimary {
        @Bean
        @Primary
        DeferXRedisConnectionProvider primaryProvider() {
            return DeferXRedisConnectionProvider.shared(mock(RedisConnectionFactory.class));
        }

        @Bean
        DeferXRedisConnectionProvider secondaryProvider() {
            return DeferXRedisConnectionProvider.shared(mock(RedisConnectionFactory.class));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ManagedFactoryAlsoRegistered {
        private final RedisConnectionFactory factory = mock(RedisConnectionFactory.class);

        @Bean
        RedisConnectionFactory redisConnectionFactory() {
            return factory;
        }

        @Bean
        DeferXRedisConnectionProvider deferXRedisConnectionProvider() {
            return DeferXRedisConnectionProvider.managed(factory);
        }
    }

    private static String flatten(Throwable root) {
        StringBuilder sb = new StringBuilder();
        for (Throwable cur = root; cur != null; cur = cur.getCause()) {
            sb.append(cur.getClass().getName()).append(": ").append(cur.getMessage()).append('\n');
        }
        return sb.toString();
    }

    private static final class MemoryAccelerator implements DeferXRedisAccelerator {
        @Override
        public void enqueue(UUID taskId, long executeAtEpochMillis) {
        }

        @Override
        public List<UUID> popDue(long cutoffEpochMillis, int batch) {
            return List.of();
        }

        @Override
        public Long headEpochMillis() {
            return null;
        }

        @Override
        public void remove(UUID taskId) {
        }

        @Override
        public AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed) {
            return () -> { };
        }
    }
}
