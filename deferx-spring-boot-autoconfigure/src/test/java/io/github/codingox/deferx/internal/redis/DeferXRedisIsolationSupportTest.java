package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXProperties;
import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;
import io.github.codingox.deferx.autoconfigure.DeferXRedisAcceleratorFactory;
import io.github.codingox.deferx.autoconfigure.DeferXRedisConnectionProvider;
import io.github.codingox.deferx.autoconfigure.DeferXRedisTarget;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.mock.env.MockEnvironment;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.withSettings;

/**
 * ADR-0021 解析、生命周期与订阅重试的无容器 L1。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
class DeferXRedisIsolationSupportTest {

    @Test
    void targetDerivesQueueAndWakeFromPrefix() {
        DeferXRedisTarget target = DeferXRedisTarget.of("deferx:staging:orders");
        assertThat(target.prefix()).isEqualTo("deferx:staging:orders");
        assertThat(target.queueKey()).isEqualTo("deferx:staging:orders:queue");
        assertThat(target.wakeChannel()).isEqualTo("deferx:staging:orders:wake");
    }

    @Test
    void resolvePrefersExplicitPrefix() {
        DeferXProperties properties = new DeferXProperties();
        properties.getRedis().setPrefix("explicit");
        MockEnvironment environment = new MockEnvironment();
        environment.setProperty("spring.application.name", "orders");
        environment.setActiveProfiles("staging");
        assertThat(DeferXRedisTargets.resolve(properties, environment).prefix()).isEqualTo("explicit");
    }

    @Test
    void resolveFallsBackToSingleProfileAndApplicationName() {
        DeferXProperties properties = new DeferXProperties();
        MockEnvironment environment = new MockEnvironment();
        environment.setProperty("spring.application.name", "orders");
        environment.setActiveProfiles("staging");
        assertThat(DeferXRedisTargets.resolve(properties, environment).queueKey())
                .isEqualTo("deferx:staging:orders:queue");
    }

    @Test
    void resolveFailsWhenPrefixCannotBeDerived() {
        DeferXProperties properties = new DeferXProperties();
        MockEnvironment environment = new MockEnvironment();
        environment.setProperty("spring.application.name", "orders");
        environment.setActiveProfiles("blue", "green");
        assertThatThrownBy(() -> DeferXRedisTargets.resolve(properties, environment))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("deferx.redis.prefix");
    }

    @Test
    void providerRejectsNullFactory() {
        assertThatThrownBy(() -> DeferXRedisConnectionProvider.shared(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DeferXRedisConnectionProvider.managed(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void providerSharedDoesNotManageLifecycle() {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        DeferXRedisConnectionProvider provider = DeferXRedisConnectionProvider.shared(factory);
        assertThat(provider.connectionFactory()).isSameAs(factory);
        assertThat(provider.isManaged()).isFalse();
    }

    @Test
    void providerManagedOwnsLifecycle() {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        DeferXRedisConnectionProvider provider = DeferXRedisConnectionProvider.managed(factory);
        assertThat(provider.connectionFactory()).isSameAs(factory);
        assertThat(provider.isManaged()).isTrue();
    }

    @Test
    void resolveFactoryPrefersUniqueProviderOverBusinessFactories() {
        RedisConnectionFactory business = mock(RedisConnectionFactory.class);
        RedisConnectionFactory dedicated = mock(RedisConnectionFactory.class);
        try (GenericApplicationContext ctx = new GenericApplicationContext()) {
            ctx.registerBean("business", RedisConnectionFactory.class, () -> business);
            ctx.registerBean("provider", DeferXRedisConnectionProvider.class,
                    () -> DeferXRedisConnectionProvider.shared(dedicated));
            ctx.refresh();
            assertThat(SpringDataDeferXRedisSupport.resolveFactory(ctx)).isSameAs(dedicated);
        }
    }

    @Test
    void resolveFactoryRejectsTwoProvidersEvenIfPrimary() {
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.register(TwoProvidersWithPrimary.class);
            ctx.refresh();
            assertThatThrownBy(() -> SpringDataDeferXRedisSupport.resolveFactory(ctx))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("DeferXRedisConnectionProvider");
        }
    }

    @Test
    void resolveFactoryStillHonorsPrimaryAmongBusinessFactories() {
        RedisConnectionFactory primary = mock(RedisConnectionFactory.class);
        RedisConnectionFactory secondary = mock(RedisConnectionFactory.class);
        try (AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext()) {
            ctx.registerBean("primaryFactory", RedisConnectionFactory.class, () -> primary);
            ctx.getBeanDefinition("primaryFactory").setPrimary(true);
            ctx.registerBean("secondaryFactory", RedisConnectionFactory.class, () -> secondary);
            ctx.refresh();
            assertThat(SpringDataDeferXRedisSupport.resolveFactory(ctx)).isSameAs(primary);
        }
    }

    @Test
    void managedLifecycleRejectsFactoryThatIsAlreadyABean() {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class);
        try (GenericApplicationContext ctx = new GenericApplicationContext()) {
            ctx.registerBean("redisConnectionFactory", RedisConnectionFactory.class, () -> factory);
            ctx.registerBean("provider", DeferXRedisConnectionProvider.class,
                    () -> DeferXRedisConnectionProvider.managed(factory));
            ctx.refresh();
            assertThatThrownBy(() -> SpringDataDeferXRedisSupport.managedLifecycle(ctx))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("managed")
                    .hasMessageContaining("shared");
        }
    }

    @Test
    void managedLifecycleInitializesAndDestroysFactory() throws Exception {
        RedisConnectionFactory factory = mock(RedisConnectionFactory.class, withSettings()
                .extraInterfaces(InitializingBean.class, DisposableBean.class));
        var managed = DeferXManagedRedisConnectionFactory.manage(factory);
        verify((InitializingBean) factory).afterPropertiesSet();
        assertThat(managed).isNotInstanceOf(SmartLifecycle.class);
        assertThat(managed).isInstanceOf(DisposableBean.class);
        managed.destroy();
        verify((DisposableBean) factory).destroy();
        managed.destroy();
        verify((DisposableBean) factory).destroy();
    }

    @Test
    void inactiveHolderDestroyIsNoOp() {
        assertThatCode(() -> DeferXManagedRedisConnectionFactory.inactive().destroy())
                .doesNotThrowAnyException();
    }

    @Test
    void isContainerBeanDoesNotInstantiateLazyFactory() {
        RedisConnectionFactory other = mock(RedisConnectionFactory.class);
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        RootBeanDefinition definition = new RootBeanDefinition();
        definition.setBeanClass(RedisConnectionFactory.class);
        definition.setInstanceSupplier(() -> {
            throw new AssertionError("lazy RedisConnectionFactory 不得被强制实例化");
        });
        definition.setLazyInit(true);
        beans.registerBeanDefinition("lazyFactory", definition);
        assertThat(SpringDataDeferXRedisSupport.isContainerBean(beans, other)).isFalse();
        assertThat(beans.containsSingleton("lazyFactory")).isFalse();
    }

    @Test
    void uniqueFactoryRejectsCoexistingProvider() {
        try (GenericApplicationContext ctx = new GenericApplicationContext()) {
            ctx.registerBean("factory", DeferXRedisAcceleratorFactory.class, () -> target -> new MemoryAccelerator());
            ctx.registerBean("provider", DeferXRedisConnectionProvider.class,
                    () -> DeferXRedisConnectionProvider.shared(mock(RedisConnectionFactory.class)));
            ctx.refresh();
            assertThatThrownBy(() -> DeferXRedisSpiSupport.uniqueFactory(ctx))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("不能同时注册");
        }
    }

    @Test
    void createAcceleratorRejectsNull() {
        DeferXRedisAcceleratorFactory factory = target -> null;
        assertThatThrownBy(() -> DeferXRedisSpiSupport.createAccelerator(
                factory, DeferXRedisTarget.of("p")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null");
    }

    @Test
    @Timeout(5)
    void subscribeRetriesOnlyWhileSubscribeWakeThrows() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean closed = new AtomicBoolean();
        CountDownLatch subscribed = new CountDownLatch(1);
        DeferXRedisAccelerator accelerator = new MemoryAccelerator() {
            @Override
            public AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed) {
                if (attempts.incrementAndGet() < 2) {
                    throw new IllegalStateException("暂时连不上");
                }
                onSubscribed.run();
                return () -> closed.set(true);
            }
        };
        SpiDeferXWakeSubscription subscription = new SpiDeferXWakeSubscription(
                accelerator, () -> { }, subscribed::countDown);
        subscription.start();
        assertThat(subscribed.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(attempts.get()).isEqualTo(2);
        subscription.stop();
        assertThat(closed).isTrue();
        assertThat(subscription.isRunning()).isFalse();
    }

    @Test
    @Timeout(5)
    void subscribeWakeCallbacksSwallowExceptions() throws Exception {
        AtomicBoolean closed = new AtomicBoolean();
        CountDownLatch subscribed = new CountDownLatch(1);
        AtomicReference<Runnable> wake = new AtomicReference<>();
        DeferXRedisAccelerator accelerator = new MemoryAccelerator() {
            @Override
            public AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed) {
                wake.set(onWake);
                onSubscribed.run();
                return () -> closed.set(true);
            }
        };
        AtomicInteger calls = new AtomicInteger();
        SpiDeferXWakeSubscription subscription = new SpiDeferXWakeSubscription(
                accelerator,
                () -> {
                    calls.incrementAndGet();
                    throw new IllegalStateException("回调炸了");
                },
                subscribed::countDown);
        subscription.start();
        assertThat(subscribed.await(3, TimeUnit.SECONDS)).isTrue();
        assertThatCode(() -> wake.get().run()).doesNotThrowAnyException();
        assertThat(calls.get()).isEqualTo(1);
        assertThat(subscription.isRunning()).isTrue();
        subscription.stop();
        assertThat(closed).isTrue();
    }

    @Test
    @Timeout(5)
    void subscribeWakeNullHandleRetriesUntilStop() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        DeferXRedisAccelerator accelerator = new MemoryAccelerator() {
            @Override
            public AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed) {
                attempts.incrementAndGet();
                return null;
            }
        };
        SpiDeferXWakeSubscription subscription = new SpiDeferXWakeSubscription(
                accelerator, () -> { }, () -> { });
        subscription.start();
        long deadline = System.currentTimeMillis() + 3500;
        while (attempts.get() < 2 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50L);
        }
        assertThat(attempts.get()).isGreaterThanOrEqualTo(2);
        subscription.stop();
        assertThat(subscription.isRunning()).isFalse();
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

    private static class MemoryAccelerator implements DeferXRedisAccelerator {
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
