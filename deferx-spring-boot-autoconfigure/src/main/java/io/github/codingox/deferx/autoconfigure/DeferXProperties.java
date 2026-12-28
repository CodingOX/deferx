package io.github.codingox.deferx.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;

/**
 * DeferX V1 公开配置属性（精确对应权威配置清单中的 19 项，不额外增加公开项）。
 *
 * <p>前缀固定为 {@code deferx}，对应环境变量前缀 {@code DEFERX_}。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@ConfigurationProperties(prefix = "deferx")
public class DeferXProperties {

    /**
     * 全局开关，默认开启；设为 {@code false} 时优先于全部子开关。
     */
    private boolean enabled = true;

    private final Redis redis = new Redis();
    private final Worker worker = new Worker();
    private final Execution execution = new Execution();
    private final Retry retry = new Retry();
    private final Cleanup cleanup = new Cleanup();

    /**
     * 返回全局开关状态。
     *
     * @return 开启时返回 {@code true}
     */
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * 设置全局开关。
     *
     * @param enabled 是否启用 DeferX
     */
    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * 返回 Redis 加速配置。
     *
     * @return Redis 配置对象
     */
    public Redis getRedis() {
        return redis;
    }

    /**
     * 返回 Worker 调度配置。
     *
     * @return Worker 配置对象
     */
    public Worker getWorker() {
        return worker;
    }

    /**
     * 返回任务执行与租约配置。
     *
     * @return 执行与租约配置对象
     */
    public Execution getExecution() {
        return execution;
    }

    /**
     * 返回全局默认重试配置。
     *
     * @return 重试配置对象
     */
    public Retry getRetry() {
        return retry;
    }

    /**
     * 返回终态历史自动清理配置。
     *
     * @return 清理配置对象
     */
    public Cleanup getCleanup() {
        return cleanup;
    }

    /**
     * Redis 加速配置（2 项）。
     */
    public static class Redis {
        private boolean enabled = false;
        private String prefix;

        /**
         * 返回是否启用 Redis 低延迟唤醒。
         *
         * @return 启用时返回 {@code true}
         */
        public boolean isEnabled() {
            return enabled;
        }

        /**
         * 设置是否启用 Redis 低延迟唤醒。
         *
         * @param enabled 是否启用
         */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * 返回 Redis 键与频道隔离前缀。
         *
         * @return 前缀字符串
         */
        public String getPrefix() {
            return prefix;
        }

        /**
         * 设置 Redis 键与频道隔离前缀。
         *
         * @param prefix 按应用与环境隔离的前缀
         */
        public void setPrefix(String prefix) {
            this.prefix = prefix;
        }
    }

    /**
     * Worker 调度配置（5 项）。
     */
    public static class Worker {
        private boolean enabled = true;
        private int concurrency = 4;
        /**
         * 未显式配置时按运行模式取默认值：纯 DB 或 Redis 离线 1s，Redis 正常 10s。
         */
        private Duration scanInterval;
        private Duration recoveryInterval = Duration.ofSeconds(5);
        private Duration shutdownTimeout = Duration.ofSeconds(20);

        /**
         * 返回是否启用 Worker。
         *
         * @return 启用时返回 {@code true}
         */
        public boolean isEnabled() {
            return enabled;
        }

        /**
         * 设置是否启用 Worker。
         *
         * @param enabled 是否启用
         */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * 返回单实例最大并发在途任务数。
         *
         * @return 并发度
         */
        public int getConcurrency() {
            return concurrency;
        }

        /**
         * 设置单实例最大并发在途任务数。
         *
         * @param concurrency 并发度（需大于 0）
         */
        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        /**
         * 返回 DB 扫描周期，未设置时按运行模式取默认值。
         *
         * @return 扫描周期
         */
        public Duration getScanInterval() {
            return scanInterval;
        }

        /**
         * 设置 DB 扫描周期。
         *
         * @param scanInterval 正时长
         */
        public void setScanInterval(Duration scanInterval) {
            this.scanInterval = scanInterval;
        }

        /**
         * 返回过期租约恢复周期。
         *
         * @return 恢复周期
         */
        public Duration getRecoveryInterval() {
            return recoveryInterval;
        }

        /**
         * 设置过期租约恢复周期。
         *
         * @param recoveryInterval 恢复周期（至少 1ms）
         */
        public void setRecoveryInterval(Duration recoveryInterval) {
            this.recoveryInterval = recoveryInterval;
        }

        /**
         * 返回优雅关停等待在途任务收尾的超时时间。
         *
         * @return 关停超时
         */
        public Duration getShutdownTimeout() {
            return shutdownTimeout;
        }

        /**
         * 设置优雅关停超时时间。
         *
         * @param shutdownTimeout 非负时长
         */
        public void setShutdownTimeout(Duration shutdownTimeout) {
            this.shutdownTimeout = shutdownTimeout;
        }
    }

    /**
     * 任务执行与租约配置（3 项）。
     */
    public static class Execution {
        private Duration leaseDuration = Duration.ofSeconds(30);
        private Duration renewInterval = Duration.ofSeconds(10);
        private Duration maxDuration = Duration.ofMinutes(5);

        /**
         * 返回单次领取租约时长。
         *
         * @return 租约时长
         */
        public Duration getLeaseDuration() {
            return leaseDuration;
        }

        /**
         * 设置单次领取租约时长。
         *
         * @param leaseDuration 正时长
         */
        public void setLeaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
        }

        /**
         * 返回执行期续租间隔。
         *
         * @return 续租间隔
         */
        public Duration getRenewInterval() {
            return renewInterval;
        }

        /**
         * 设置执行期续租间隔。
         *
         * @param renewInterval 正时长且小于租约时长
         */
        public void setRenewInterval(Duration renewInterval) {
            this.renewInterval = renewInterval;
        }

        /**
         * 返回单次执行续租保护总时长上限。
         *
         * @return 最长执行保护时长
         */
        public Duration getMaxDuration() {
            return maxDuration;
        }

        /**
         * 设置单次执行续租保护总时长上限。
         *
         * @param maxDuration 正时长且不小于租约时长
         */
        public void setMaxDuration(Duration maxDuration) {
            this.maxDuration = maxDuration;
        }
    }

    /**
     * 全局默认重试配置（3 项）。
     */
    public static class Retry {
        private int maxAttempts = 5;
        private Duration initialBackoff = Duration.ofSeconds(10);
        private Duration maxBackoff = Duration.ofMinutes(1);

        /**
         * 返回全局默认最大领取次数。
         *
         * @return 最大领取次数
         */
        public int getMaxAttempts() {
            return maxAttempts;
        }

        /**
         * 设置全局默认最大领取次数。
         *
         * @param maxAttempts 正整数
         */
        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        /**
         * 返回全局默认初始退避时长。
         *
         * @return 初始退避时长
         */
        public Duration getInitialBackoff() {
            return initialBackoff;
        }

        /**
         * 设置全局默认初始退避时长。
         *
         * @param initialBackoff 正时长
         */
        public void setInitialBackoff(Duration initialBackoff) {
            this.initialBackoff = initialBackoff;
        }

        /**
         * 返回全局默认最大退避时长。
         *
         * @return 最大退避时长
         */
        public Duration getMaxBackoff() {
            return maxBackoff;
        }

        /**
         * 设置全局默认最大退避时长。
         *
         * @param maxBackoff 正时长且不小于初始退避时长
         */
        public void setMaxBackoff(Duration maxBackoff) {
            this.maxBackoff = maxBackoff;
        }
    }

    /**
     * 终态历史自动清理配置（5 项）。
     */
    public static class Cleanup {
        private boolean enabled = true;
        private Duration interval = Duration.ofHours(1);
        private Duration successRetention = Duration.ofDays(30);
        private Duration cancelledRetention = Duration.ofDays(30);
        /**
         * 最终失败保留期，支持时长文本（如 {@code 30d}）或 {@code never} 永久保留。
         */
        private String failedRetention = "30d";

        /**
         * 返回是否启用终态自动清理。
         *
         * @return 启用时返回 {@code true}
         */
        public boolean isEnabled() {
            return enabled;
        }

        /**
         * 设置是否启用终态自动清理。
         *
         * @param enabled 是否启用
         */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * 返回终态清理扫描间隔。
         *
         * @return 清理间隔
         */
        public Duration getInterval() {
            return interval;
        }

        /**
         * 设置终态清理扫描间隔。
         *
         * @param interval 至少 1ms
         */
        public void setInterval(Duration interval) {
            this.interval = interval;
        }

        /**
         * 返回成功终态保留期。
         *
         * @return 成功保留期
         */
        public Duration getSuccessRetention() {
            return successRetention;
        }

        /**
         * 设置成功终态保留期。
         *
         * @param successRetention 至少 1ms
         */
        public void setSuccessRetention(Duration successRetention) {
            this.successRetention = successRetention;
        }

        /**
         * 返回取消终态保留期。
         *
         * @return 取消保留期
         */
        public Duration getCancelledRetention() {
            return cancelledRetention;
        }

        /**
         * 设置取消终态保留期。
         *
         * @param cancelledRetention 至少 1ms
         */
        public void setCancelledRetention(Duration cancelledRetention) {
            this.cancelledRetention = cancelledRetention;
        }

        /**
         * 返回最终失败保留期配置文本。
         *
         * @return 时长文本或 {@code never}
         */
        public String getFailedRetention() {
            return failedRetention;
        }

        /**
         * 设置最终失败保留期配置文本。
         *
         * @param failedRetention 时长文本（如 {@code 30d}）或 {@code never}
         */
        public void setFailedRetention(String failedRetention) {
            this.failedRetention = failedRetention;
        }
    }
}
