package io.github.codingox.deferx;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * 最终失败最小脱敏通知事件（仅在 DB 确认提交 {@code FAILED} 终态后构造）。
 *
 * <p>刻意不包含 {@code payload}、{@code businessKey}、{@code remark}、
 * {@code claimToken} 或原始异常对象，避免回调实现误打印敏感信息。</p>
 *
 * @param taskId 任务唯一 ID
 * @param eventType 稳定事件类型名称（来自 {@link DeferXType}）
 * @param attempts 已消耗的领取次数
 * @param maxAttempts 创建时固定的最大领取次数
 * @param category 最终失败主分类
 * @param subReason 最终失败低基数子原因
 * @param lastError 已脱敏并限长的失败摘要，不含原始异常消息或堆栈，可为 {@code null}
 * @param finishedAt DB 写入终态的时间
 * @author CodingOX
 * @since 2026-12-25
 */
public record DeferXTerminalFailureEvent(
        UUID taskId,
        String eventType,
        int attempts,
        int maxAttempts,
        TerminalFailureCategory category,
        TerminalFailureSubReason subReason,
        String lastError,
        Instant finishedAt
) {

    /**
     * 校验非空字段与非负领取次数约束。
     *
     * @param taskId 任务唯一 ID
     * @param eventType 稳定事件类型名称（来自 {@link DeferXType}）
     * @param attempts 已消耗的领取次数
     * @param maxAttempts 创建时固定的最大领取次数
     * @param category 最终失败主分类
     * @param subReason 最终失败低基数子原因
     * @param lastError 已脱敏并限长的失败摘要，不含原始异常消息或堆栈，可为 {@code null}
     * @param finishedAt DB 写入终态的时间
     */
    public DeferXTerminalFailureEvent {
        Objects.requireNonNull(taskId, "taskId 不能为空");
        Objects.requireNonNull(eventType, "eventType 不能为空");
        Objects.requireNonNull(category, "category 不能为空");
        Objects.requireNonNull(subReason, "subReason 不能为空");
        Objects.requireNonNull(finishedAt, "finishedAt 不能为空");
        if (attempts < 0) {
            throw new IllegalArgumentException("attempts 不能为负数: " + attempts);
        }
        if (maxAttempts < 0) {
            throw new IllegalArgumentException("maxAttempts 不能为负数: " + maxAttempts);
        }
    }
}
