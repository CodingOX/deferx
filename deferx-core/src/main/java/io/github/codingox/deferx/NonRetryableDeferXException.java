package io.github.codingox.deferx;

/**
 * 表示不可重试的延迟任务执行异常。
 *
 * <p>监听方法抛出此异常时，任务直接进入最终失败终态，不再自动重试。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public class NonRetryableDeferXException extends RuntimeException {

    /**
     * 使用指定说明创建不可重试异常。
     *
     * @param message 错误说明
     */
    public NonRetryableDeferXException(String message) {
        super(message);
    }

    /**
     * 使用指定说明与原因创建不可重试异常。
     *
     * @param message 错误说明
     * @param cause   原始原因异常
     */
    public NonRetryableDeferXException(String message, Throwable cause) {
        super(message, cause);
    }
}
