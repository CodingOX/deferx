package io.github.codingox.deferx.autoconfigure;

import java.util.List;
import java.util.UUID;

/**
 * 原生/自定义 Redis 加速实现契约（零 Spring Data Redis 依赖）。
 *
 * <p>DeferX 外层统一提供有界命令等待预算、异常隔离、Worker 熔断退避及 DB 兜底。
 * 实现必须线程安全：发现线程与 afterCommit 写路径会并发调用
 * {@link #enqueue} / {@link #remove} / {@link #popDue} / {@link #headEpochMillis}。</p>
 *
 * @author CodingOX
 * @since 2026-12-29
 */
public interface DeferXRedisAccelerator extends AutoCloseable {

    /**
     * DB 提交后写入到期索引；仅当队列从空变非空或新分值早于原队头时，向 wakeChannel 发布唤醒消息。
     *
     * @param taskId               任务唯一 ID
     * @param executeAtEpochMillis 计划执行时间（epoch 毫秒）
     */
    void enqueue(UUID taskId, long executeAtEpochMillis);

    /**
     * 原子查询并移除分值 {@code <= cutoffEpochMillis} 的至多 {@code batch} 个成员；
     * 未到期成员不得移除，无到期成员返回空列表。
     *
     * @param cutoffEpochMillis 到期截止时间（epoch 毫秒）
     * @param batch             本批最大弹出条数
     * @return 已弹出任务的 ID 列表
     */
    List<UUID> popDue(long cutoffEpochMillis, int batch);

    /**
     * 读取当前 ZSET 队头最小分值（epoch 毫秒）；队列为空返回 {@code null}。
     *
     * @return 队头 epoch 毫秒，队空返回 {@code null}
     */
    Long headEpochMillis();

    /**
     * 从 ZSET 移除指定任务成员；成员不存在时幂等返回。
     *
     * @param taskId 任务唯一 ID
     */
    void remove(UUID taskId);

    /**
     * 启动唤醒频道订阅（仅 {@code deferx.worker.enabled=true} 时由 DeferX 后台生命周期线程调用）。
     *
     * <p>契约：
     * <ol>
     *   <li>收到频道消息时回调 {@code onWake.run()}；</li>
     *   <li>首次订阅成功以及断线重连后重新订阅成功时回调 {@code onSubscribed.run()}，
     *       以便 DeferX 解除退避并主动重查队头；</li>
     *   <li>{@code subscribeWake} 是一次订阅尝试：成功返回句柄，失败抛 {@link RuntimeException}。
     *       只有抛异常时 DeferX 才每 1s 重试调用，不阻断启动。句柄返回后的断线重连由实现方在句柄
     *       生命周期内完成，并在重新订阅成功时回调 {@code onSubscribed}。DeferX 不再对已返回的句柄
     *       套第二圈 {@code subscribeWake}。禁止在返回句柄前做无退避空转建连；</li>
     *   <li>返回的句柄在应用关停时由 DeferX 调用 {@link AutoCloseable#close()} 退订。</li>
     * </ol>
     *
     * @param onWake       收到唤醒消息时的回调
     * @param onSubscribed 订阅就绪（含重连后再次就绪）时的回调
     * @return 退订句柄
     */
    AutoCloseable subscribeWake(Runnable onWake, Runnable onSubscribed);

    /**
     * 释放加速实现持有的私有连接/资源（在 DeferX Worker、订阅与索引通道全部关闭后调用）。
     * 若复用外部共享客户端，保持空实现即可。
     */
    @Override
    default void close() {
    }
}
