package io.github.codingox.deferx.demo.redisun;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

/**
 * 示范用到期唤醒事件。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@DeferXType("demo.redisun.wake")
public record WakeEvent(@DeferXKey String key) {
}
