package io.github.codingox.deferx.bench;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;

/**
 * 有键压测任务事件（验证活跃唯一键与改期/取消语义）。
 *
 * @param taskKey             活跃业务唯一标识
 * @param batchId             压测批次标识
 * @param seq                 批次内序号
 * @param createdAtMs         提交时刻（UTC 毫秒时间戳）
 * @param expectedExecuteAtMs 预期执行时刻（UTC 毫秒时间戳）
 * @param forceNonRetryable   为 {@code true} 时监听直接抛出不可重试异常以触发最终失败
 * @author CodingOX
 * @since 2026-12-26
 */
@DeferXType("bench.task")
public record BenchTaskEvent(
        @DeferXKey String taskKey,
        String batchId,
        long seq,
        long createdAtMs,
        long expectedExecuteAtMs,
        boolean forceNonRetryable
) {
}
