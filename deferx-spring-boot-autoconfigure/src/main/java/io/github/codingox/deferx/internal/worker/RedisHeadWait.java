package io.github.codingox.deferx.internal.worker;

/**
 * Redis 非空队头等待观测记录（测试可见内部值对象）：记录进入空闲等待时的队头到期时间戳与扫描前订阅确认数。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
public record RedisHeadWait(long score, int subscriptionAcks) {
}
