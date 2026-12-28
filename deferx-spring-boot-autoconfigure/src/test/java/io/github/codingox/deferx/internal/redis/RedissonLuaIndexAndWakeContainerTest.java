package io.github.codingox.deferx.internal.redis;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.spring.data.connection.RedissonConnectionFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 真实 Redis 6.2 + {@link RedissonConnectionFactory} 下的 {@link LuaDeferXRedisIndex}
 * 全量操作与 {@link RedissonDeferXWakeSubscription} 原生 RTopic 唤醒 L2 容器测试。
 */
@Tag("container")
@Timeout(180)
class RedissonLuaIndexAndWakeContainerTest {

    private static final String REDIS_IMAGE =
            "docker.io/library/redis:6.2@sha256:c1198c5ef10fbd0fefe26662bf27eec3fec17dbae77b025e1a45aeb6b9a4f231";

    private static GenericContainer<?> redis;
    private static RedissonClient redissonClient;
    private static RedissonConnectionFactory connectionFactory;

    @BeforeAll
    static void startContainer() {
        redis = new GenericContainer<>(DockerImageName.parse(REDIS_IMAGE)).withExposedPorts(6379);
        redis.start();

        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://" + redis.getHost() + ":" + redis.getMappedPort(6379))
                .setConnectionMinimumIdleSize(1)
                .setConnectionPoolSize(4)
                .setSubscriptionConnectionMinimumIdleSize(1)
                .setSubscriptionConnectionPoolSize(2)
                .setConnectTimeout(1500)
                .setTimeout(1500)
                .setRetryAttempts(1)
                .setRetryInterval(200);
        redissonClient = Redisson.create(config);
        connectionFactory = new RedissonConnectionFactory(redissonClient);
    }

    @AfterAll
    static void stopContainer() {
        if (redissonClient != null) {
            redissonClient.shutdown();
        }
        if (redis != null) {
            redis.stop();
        }
    }

    @Test
    void luaIndexOperationsAndNativeRTopicWakeWorkWithRedissonConnectionFactory() throws Exception {
        String prefix = "deferx:redisson:lua:" + UUID.randomUUID();
        AtomicInteger wakeCount = new AtomicInteger();
        CountDownLatch firstWake = new CountDownLatch(1);
        CountDownLatch secondWake = new CountDownLatch(2);
        CountDownLatch subscribedReady = new CountDownLatch(1);

        try (var index = new LuaDeferXRedisIndex(connectionFactory, prefix)) {
            DeferXWakeSubscription subscription = DeferXRedisWakeSubscriptionFactory.create(
                    connectionFactory,
                    index.wakeChannel(),
                    () -> {
                        wakeCount.incrementAndGet();
                        firstWake.countDown();
                        secondWake.countDown();
                    },
                    subscribedReady::countDown
            );
            assertThat(subscription)
                    .as("RedissonConnectionFactory 应分流至 RedissonDeferXWakeSubscription")
                    .isInstanceOf(RedissonDeferXWakeSubscription.class);

            subscription.start();
            try {
                assertThat(subscribedReady.await(5, TimeUnit.SECONDS)).isTrue();

                // 1. 空队列：headEpochMillis 为 null，popDue 空列表解析正常
                assertThat(index.headEpochMillis()).isNull();
                assertThat(index.popDue(System.currentTimeMillis(), 10)).isEmpty();

                long baseMillis = 1_800_000_000_000L;
                UUID middleId = UUID.randomUUID();
                UUID lateId = UUID.randomUUID();
                UUID earlyId = UUID.randomUUID();

                // 2. 首条入队：Lua PUBLISH 触发原生 RTopic 唤醒，headEpochMillis 精度无损
                index.enqueue(middleId, baseMillis + 20_000L);
                assertThat(firstWake.await(5, TimeUnit.SECONDS))
                        .as("空队列首次入队应经 Lua PUBLISH 触发原生 RTopic 唤醒")
                        .isTrue();
                assertThat(index.headEpochMillis()).isEqualTo(baseMillis + 20_000L);

                // 3. 晚于当前队头入队：不发布唤醒，队头保持不变
                int wakesBeforeLate = wakeCount.get();
                index.enqueue(lateId, baseMillis + 50_000L);
                Thread.sleep(150);
                assertThat(wakeCount.get()).isEqualTo(wakesBeforeLate);
                assertThat(index.headEpochMillis()).isEqualTo(baseMillis + 20_000L);

                // 4. 更早任务入队：刷新队头并经 Lua PUBLISH 再次触发原生 RTopic 唤醒
                index.enqueue(earlyId, baseMillis + 5_000L);
                assertThat(secondWake.await(5, TimeUnit.SECONDS))
                        .as("更早队头入队应再次触发原生 RTopic 唤醒")
                        .isTrue();
                assertThat(index.headEpochMillis()).isEqualTo(baseMillis + 5_000L);

                // 5. remove 精确移除非队头成员
                index.remove(lateId);

                // 6. popDue 多 UUID 返回值在 RedissonConnection 下经 asString 精确解码且按 score 排序
                List<UUID> popped = index.popDue(baseMillis + 25_000L, 10);
                assertThat(popped).containsExactly(earlyId, middleId);

                // 7. 弹出与移除后队列重新为空
                assertThat(index.headEpochMillis()).isNull();
                assertThat(index.popDue(baseMillis + 100_000L, 10)).isEmpty();
            } finally {
                subscription.stop();
            }
        }
    }
}
