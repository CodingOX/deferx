package io.github.codingox.deferx;

import java.util.UUID;

/**
 * 监听方法执行时的只读上下文。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public interface DeferXContext {

    /**
     * 跨重试稳定的任务唯一 ID，可用于同任务重试的业务副作用幂等去重。
     *
     * <p>与 {@link ScheduleResult.Created#taskId()}、{@link DeferXSnapshot#taskId()} 及
     * {@link DeferXTerminalFailureEvent#taskId()} 为同一标识，区别于内部每轮领取更换的领取标识（{@code claimToken}）。</p>
     *
     * @return 任务 ID
     */
    UUID taskId();

    /**
     * 当前尝试序号（从 1 开始递增）。
     *
     * @return 当前尝试次数
     */
    int attempt();

    /**
     * 本任务允许的最大尝试次数。
     *
     * @return 最大尝试次数
     */
    int maxAttempts();
}
