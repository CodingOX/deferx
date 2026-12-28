package io.github.codingox.deferx.internal.redis;

import org.springframework.context.SmartLifecycle;

/**
 * 内部 Redis 唤醒频道订阅生命周期抽象，屏蔽 Spring Data Pub/Sub 与 Redisson 原生 RTopic 实现差异。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
public interface DeferXWakeSubscription extends SmartLifecycle {
}
