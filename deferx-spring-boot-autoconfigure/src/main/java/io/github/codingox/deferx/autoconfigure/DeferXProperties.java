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

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Redis getRedis() {
        return redis;
    }

    public Worker getWorker() {
        return worker;
    }

    public Execution getExecution() {
        return execution;
    }

    public Retry getRetry() {
        return retry;
    }

    public Cleanup getCleanup() {
        return cleanup;
    }

    /**
     * Redis 加速配置（2 项）。
     */
    public static class Redis {
        private boolean enabled = false;
        private String prefix;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public String getPrefix() {
            return prefix;
        }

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

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }

        public Duration getScanInterval() {
            return scanInterval;
        }

        public void setScanInterval(Duration scanInterval) {
            this.scanInterval = scanInterval;
        }

        public Duration getRecoveryInterval() {
            return recoveryInterval;
        }

        public void setRecoveryInterval(Duration recoveryInterval) {
            this.recoveryInterval = recoveryInterval;
        }

        public Duration getShutdownTimeout() {
            return shutdownTimeout;
        }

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

        public Duration getLeaseDuration() {
            return leaseDuration;
        }

        public void setLeaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
        }

        public Duration getRenewInterval() {
            return renewInterval;
        }

        public void setRenewInterval(Duration renewInterval) {
            this.renewInterval = renewInterval;
        }

        public Duration getMaxDuration() {
            return maxDuration;
        }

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

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public Duration getInitialBackoff() {
            return initialBackoff;
        }

        public void setInitialBackoff(Duration initialBackoff) {
            this.initialBackoff = initialBackoff;
        }

        public Duration getMaxBackoff() {
            return maxBackoff;
        }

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

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(Duration interval) {
            this.interval = interval;
        }

        public Duration getSuccessRetention() {
            return successRetention;
        }

        public void setSuccessRetention(Duration successRetention) {
            this.successRetention = successRetention;
        }

        public Duration getCancelledRetention() {
            return cancelledRetention;
        }

        public void setCancelledRetention(Duration cancelledRetention) {
            this.cancelledRetention = cancelledRetention;
        }

        public String getFailedRetention() {
            return failedRetention;
        }

        public void setFailedRetention(String failedRetention) {
            this.failedRetention = failedRetention;
        }
    }
}
