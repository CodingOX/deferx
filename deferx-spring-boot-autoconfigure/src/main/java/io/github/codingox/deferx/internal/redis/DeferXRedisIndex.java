package io.github.codingox.deferx.internal.redis;

import java.util.List;
import java.util.UUID;

/**
 * Redis 到期索引接缝：接口本身不引用 Spring Data Redis 类型，避免纯 DB 类路径加载失败。
 *
 * <p>成员为 taskId 的 canonical UUID 字符串（{@code UUID.toString()}），分值为 {@code execute_at} 的 epoch 毫秒。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public interface DeferXRedisIndex {

    /**
     * DB 提交后写入 ZSET；仅队头提前或从空变非空时 PUBLISH 唤醒频道。
     */
    void enqueue(UUID taskId, long executeAtEpochMillis);

    /**
     * 短 Lua：{@code ZRANGEBYSCORE} 非空才 {@code ZREM}，返回已移除的成员。
     */
    List<UUID> popDue(long cutoffEpochMillis, int batch);

    default Long headEpochMillis() {
        return null;
    }

    /**
     * 成功取消后从 ZSET 移除成员；不发布唤醒。
     */
    void remove(UUID taskId);
}
