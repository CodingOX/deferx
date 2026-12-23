package io.github.codingox.deferx;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * 活跃任务快照。
 *
 * <p>仅反映查询时的活跃任务安排，不保留执行权，也不保证后续改期或取消一定成功；
 * 不暴露任务载荷、租约时间或领取标识（{@code claimToken}）。</p>
 *
 * @param taskId      任务 ID
 * @param status      活跃任务状态
 * @param scheduledAt 业务计划时间
 * @param executeAt   下一次可领取时间
 * @param attempts    已消耗的执行尝试次数
 * @param maxAttempts 最大尝试次数
 * @param remark      可选任务备注
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public record DeferXSnapshot(
        UUID taskId,
        ActiveTaskStatus status,
        Instant scheduledAt,
        Instant executeAt,
        int attempts,
        int maxAttempts,
        Optional<String> remark) {
}
