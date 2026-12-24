package io.github.codingox.deferx.internal.redis;

import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Redis 6.2 兼容 Lua 实现：命令保持 5.0 写法（{@code ZRANGEBYSCORE}，不用 {@code ZRANGE ... BYSCORE}）。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class LuaDeferXRedisIndex implements DeferXRedisIndex, AutoCloseable {

    private static final long DISCOVERY_BUDGET_MS = 150;
    private static final long MUTATION_BUDGET_MS = 500;

    // 仅将 ZSET 键放入 KEYS；Pub/Sub 频道名放入 ARGV，避免 Cluster/分片代理误报 CROSSSLOT
    private static final String ENQUEUE_LUA = """
            local key = KEYS[1]
            local member = ARGV[1]
            local score = tonumber(ARGV[2])
            local channel = ARGV[3]
            local old = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
            redis.call('ZADD', key, score, member)
            local publish = false
            if #old == 0 then
              publish = true
            elseif score < tonumber(old[2]) then
              publish = true
            end
            if publish then
              redis.call('PUBLISH', channel, member)
            end
            return 1
            """;

    private static final String POP_LUA = """
            local key = KEYS[1]
            local cutoff = ARGV[1]
            local batch = tonumber(ARGV[2])
            local members = redis.call('ZRANGEBYSCORE', key, '-inf', cutoff, 'LIMIT', 0, batch)
            if #members == 0 then
              return {}
            end
            redis.call('ZREM', key, unpack(members))
            return members
            """;

    private static final String REMOVE_LUA = """
            redis.call('ZREM', KEYS[1], ARGV[1])
            return 1
            """;

    private final StringRedisTemplate template;
    private final String queueKey;
    private final String wakeChannel;
    private final DefaultRedisScript<Long> enqueueScript;
    private final DefaultRedisScript<List> popScript;
    private final DefaultRedisScript<Long> removeScript;
    private final ThreadPoolExecutor discovery = newLane("deferx-redis-discovery", 1);
    private final ThreadPoolExecutor mutation = newLane("deferx-redis-mutation", 16);

    public LuaDeferXRedisIndex(RedisConnectionFactory factory, String prefix) {
        if (prefix == null || prefix.isBlank()) {
            throw new IllegalStateException("deferx.redis.enabled=true 时必须配置有效的 deferx.redis.prefix");
        }
        this.queueKey = prefix + ":queue";
        this.wakeChannel = prefix + ":wake";
        StringRedisTemplate redisTemplate = new StringRedisTemplate();
        redisTemplate.setConnectionFactory(factory);
        redisTemplate.afterPropertiesSet();
        this.template = redisTemplate;

        DefaultRedisScript<Long> enqueue = new DefaultRedisScript<>();
        enqueue.setScriptText(ENQUEUE_LUA);
        enqueue.setResultType(Long.class);
        this.enqueueScript = enqueue;

        DefaultRedisScript<List> pop = new DefaultRedisScript<>();
        pop.setScriptText(POP_LUA);
        pop.setResultType(List.class);
        this.popScript = pop;

        DefaultRedisScript<Long> remove = new DefaultRedisScript<>();
        remove.setScriptText(REMOVE_LUA);
        remove.setResultType(Long.class);
        this.removeScript = remove;
    }

    @Override
    public void enqueue(UUID taskId, long executeAtEpochMillis) {
        execute(mutation, MUTATION_BUDGET_MS, () -> template.execute(
                enqueueScript,
                List.of(queueKey),
                taskId.toString(),
                Long.toString(executeAtEpochMillis),
                wakeChannel
        ));
    }

    @Override
    public List<UUID> popDue(long cutoffEpochMillis, int batch) {
        if (batch <= 0) {
            return List.of();
        }
        List<?> raw = execute(discovery, DISCOVERY_BUDGET_MS, () -> template.execute(
                popScript,
                List.of(queueKey),
                Long.toString(cutoffEpochMillis),
                Integer.toString(batch)
        ));
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<UUID> ids = new ArrayList<>(raw.size());
        for (Object member : raw) {
            ids.add(UUID.fromString(asString(member)));
        }
        return ids;
    }

    @Override
    public Long headEpochMillis() {
        var head = execute(discovery, DISCOVERY_BUDGET_MS,
                () -> template.opsForZSet().rangeWithScores(queueKey, 0, 0));
        return head == null || head.isEmpty() ? null : head.iterator().next().getScore().longValue();
    }

    private static ThreadPoolExecutor newLane(String name, int queueCapacity) {
        return new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(queueCapacity), task -> {
                    Thread thread = new Thread(task, name);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private static <T> T execute(ThreadPoolExecutor lane, long budgetMs, Callable<T> command) {
        // 客户端超时由业务连接工厂决定，不得成为 DB Worker 或提交后调用方的等待时间。
        FutureTask<T> task = new FutureTask<>(command);
        lane.execute(task);
        try {
            return task.get(budgetMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("DeferX Redis 命令等待被中断", ex);
        } catch (TimeoutException ex) {
            throw new IllegalStateException("DeferX Redis 命令超过等待预算", ex);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("DeferX Redis 命令失败", ex.getCause());
        } finally {
            // 清掉尚未执行的调用；已发出的 Lua 仍可能完成，DB 裁决旧线索并补偿缺索引。
            if (task.cancel(false)) {
                lane.remove(task);
            }
        }
    }

    @Override
    public void close() {
        discovery.shutdownNow();
        mutation.shutdownNow();
    }

    public String wakeChannel() {
        return wakeChannel;
    }

    @Override
    public void remove(UUID taskId) {
        execute(mutation, MUTATION_BUDGET_MS,
                () -> template.execute(removeScript, List.of(queueKey), taskId.toString()));
    }

    private static String asString(Object raw) {
        if (raw instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        return String.valueOf(raw);
    }
}
