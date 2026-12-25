package io.github.codingox.deferx;

/**
 * 最终失败的「尽力而为（at-most-once）」通知回调 SPI。
 *
 * <p>使用契约与边界：</p>
 * <ul>
 *   <li>仅在 DB 确认 {@code COMMITTED} 写入 {@code status=4 (FAILED)} 终态<strong>之后</strong>触发；
 *       等待重试、失权被拒、连接获取失败、锁超时及提交结果未知均不触发。</li>
 *   <li>在 Worker 收尾线程<strong>同步调用</strong>，框架不内置异步队列或额外线程池；
 *       外部 IO、阻塞与异步化完全由实现方自行负责（阻塞会延迟执行槽释放及同批收尾）。</li>
 *   <li>可靠性为 <strong>at-most-once（尽力通知，不保必达）</strong>：DB 提交后进程立即崩溃或回调抛出异常
 *       均可能导致漏通知，精确事实始终以 DB {@code status=4} 为准。</li>
 *   <li>回调抛出的 {@link RuntimeException} 会被框架隔离并记录脱敏告警日志，不会回滚终态或阻断后续通知器。</li>
 * </ul>
 *
 * @author CodingOX
 * @since 2026-12-25
 */
@FunctionalInterface
public interface DeferXTerminalFailureNotifier {

    /**
     * 当任务已确认提交最终失败终态时触发。
     *
     * @param event 最小脱敏最终失败事件
     */
    void onTerminalFailure(DeferXTerminalFailureEvent event);
}
