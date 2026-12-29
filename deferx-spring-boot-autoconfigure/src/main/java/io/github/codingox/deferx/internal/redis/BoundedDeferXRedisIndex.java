package io.github.codingox.deferx.internal.redis;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Redis 索引有界执行通道：发现 1 线程 / 150ms，写入 默认 4 线程 / 256 队列 / 500ms。
 *
 * <p>同时包裹 {@link LuaDeferXRedisIndex} 与 Tier 1 {@code DeferXRedisAccelerator} 适配器，
 * 避免原生 SPI 把超时与排队责任推给接入方。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public final class BoundedDeferXRedisIndex implements DeferXRedisIndex, AutoCloseable {

    static final long DISCOVERY_BUDGET_MS = 150;
    static final long MUTATION_BUDGET_MS = 500;
    static final int MUTATION_WORKERS = 4;
    static final int MUTATION_QUEUE_CAPACITY = 256;

    private final DeferXRedisIndex delegate;
    private final ThreadPoolExecutor discovery = newLane("deferx-redis-discovery", 1, 1);
    private final ThreadPoolExecutor mutation;

    public BoundedDeferXRedisIndex(DeferXRedisIndex delegate) {
        this(delegate, MUTATION_WORKERS, MUTATION_QUEUE_CAPACITY);
    }

    BoundedDeferXRedisIndex(DeferXRedisIndex delegate, int mutationWorkers, int mutationQueueCapacity) {
        if (delegate == null) {
            throw new IllegalArgumentException("Redis 索引委托不能为 null");
        }
        if (mutationWorkers < 1) {
            throw new IllegalArgumentException("mutationWorkers 必须大于等于 1，当前: " + mutationWorkers);
        }
        if (mutationQueueCapacity < 1) {
            throw new IllegalArgumentException("mutationQueueCapacity 必须大于等于 1，当前: " + mutationQueueCapacity);
        }
        this.delegate = delegate;
        this.mutation = newLane("deferx-redis-mutation", mutationWorkers, mutationQueueCapacity);
    }

    @Override
    public void enqueue(UUID taskId, long executeAtEpochMillis) {
        execute(mutation, MUTATION_BUDGET_MS, () -> {
            delegate.enqueue(taskId, executeAtEpochMillis);
            return null;
        });
    }

    @Override
    public List<UUID> popDue(long cutoffEpochMillis, int batch) {
        if (batch <= 0) {
            return List.of();
        }
        return execute(discovery, DISCOVERY_BUDGET_MS, () -> delegate.popDue(cutoffEpochMillis, batch));
    }

    @Override
    public Long headEpochMillis() {
        return execute(discovery, DISCOVERY_BUDGET_MS, delegate::headEpochMillis);
    }

    @Override
    public void remove(UUID taskId) {
        execute(mutation, MUTATION_BUDGET_MS, () -> {
            delegate.remove(taskId);
            return null;
        });
    }

    @Override
    public void close() {
        discovery.shutdownNow();
        mutation.shutdownNow();
        awaitTerminationQuietly(discovery);
        awaitTerminationQuietly(mutation);
        if (delegate instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (RuntimeException ex) {
                throw ex;
            } catch (Exception ex) {
                throw new IllegalStateException("DeferX Redis 索引关闭失败", ex);
            }
        }
    }

    private static ThreadPoolExecutor newLane(String name, int workers, int queueCapacity) {
        AtomicInteger seq = new AtomicInteger();
        long keepAliveSeconds = workers > 1 ? 60L : 0L;
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
                workers,
                workers,
                keepAliveSeconds,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                task -> {
                    String threadName = workers > 1 ? name + "-" + seq.incrementAndGet() : name;
                    Thread thread = new Thread(task, threadName);
                    thread.setDaemon(true);
                    return thread;
                });
        if (workers > 1) {
            // 多通道场景下允许空闲线程超时回收，兼顾高并发吞吐与低流量资源占用
            executor.allowCoreThreadTimeOut(true);
        }
        return executor;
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
            // 清掉尚未执行的调用；已发出的命令仍可能完成，DB 裁决旧线索并补偿缺索引。
            if (task.cancel(false)) {
                lane.remove(task);
            }
        }
    }

    /**
     * 有界等待通道线程退出，避免 shutdownNow 后立刻关下游导致在途命令打向已关连接。
     */
    private static void awaitTerminationQuietly(ExecutorService executor) {
        try {
            executor.awaitTermination(200, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
