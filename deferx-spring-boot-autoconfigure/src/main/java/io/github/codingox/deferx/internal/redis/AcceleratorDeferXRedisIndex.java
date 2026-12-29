package io.github.codingox.deferx.internal.redis;

import io.github.codingox.deferx.autoconfigure.DeferXRedisAccelerator;

import java.util.List;
import java.util.UUID;

/**
 * 把公开 {@link DeferXRedisAccelerator} 接到内部 {@link DeferXRedisIndex} 接缝。
 *
 * <p>超时与排队由外层 {@link BoundedDeferXRedisIndex} 负责，本类只做原语转发。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
final class AcceleratorDeferXRedisIndex implements DeferXRedisIndex {

    private final DeferXRedisAccelerator accelerator;

    AcceleratorDeferXRedisIndex(DeferXRedisAccelerator accelerator) {
        if (accelerator == null) {
            throw new IllegalArgumentException("DeferXRedisAccelerator 不能为 null");
        }
        this.accelerator = accelerator;
    }

    @Override
    public void enqueue(UUID taskId, long executeAtEpochMillis) {
        accelerator.enqueue(taskId, executeAtEpochMillis);
    }

    @Override
    public List<UUID> popDue(long cutoffEpochMillis, int batch) {
        if (batch <= 0) {
            return List.of();
        }
        List<UUID> due = accelerator.popDue(cutoffEpochMillis, batch);
        return due == null ? List.of() : due;
    }

    @Override
    public Long headEpochMillis() {
        return accelerator.headEpochMillis();
    }

    @Override
    public void remove(UUID taskId) {
        accelerator.remove(taskId);
    }
}
