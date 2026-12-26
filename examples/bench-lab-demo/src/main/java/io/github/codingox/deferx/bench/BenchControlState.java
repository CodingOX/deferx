package io.github.codingox.deferx.bench;

import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.util.UUID;

/**
 * 压测运行期控制状态（线程安全，支持通过 HTTP 接口动态调整故障注入与延迟）。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@Component
public class BenchControlState {

    public static final long MAX_LISTENER_DELAY_MS = 60_000L;

    private final String instanceId;
    private ControlSnapshot snapshot = new ControlSnapshot(0L, 0, 0, true);

    public BenchControlState() {
        this.instanceId = resolveInstanceId();
    }

    public String instanceId() {
        return instanceId;
    }

    public synchronized ControlSnapshot snapshot() {
        return snapshot;
    }

    /**
     * 更新控制参数；所有字段均进行边界校验，非法参数抛出 {@link IllegalArgumentException}。
     *
     * @param listenerDelayMs            监听模拟处理耗时（0..60000 毫秒）
     * @param transientFailureRatePct    可重试瞬时故障比例（0..100）
     * @param nonRetryableFailureRatePct 不可重试故障比例（0..100）
     * @param idempotentLedgerEnabled    是否开启幂等台账写入
     * @return 更新后的不可变快照
     */
    public synchronized ControlSnapshot update(
            Long listenerDelayMs,
            Integer transientFailureRatePct,
            Integer nonRetryableFailureRatePct,
            Boolean idempotentLedgerEnabled) {
        long nextDelay = listenerDelayMs != null ? listenerDelayMs : snapshot.listenerDelayMs();
        int nextTransient = transientFailureRatePct != null
                ? transientFailureRatePct : snapshot.transientFailureRatePct();
        int nextNonRetryable = nonRetryableFailureRatePct != null
                ? nonRetryableFailureRatePct : snapshot.nonRetryableFailureRatePct();
        boolean nextLedger = idempotentLedgerEnabled != null
                ? idempotentLedgerEnabled : snapshot.idempotentLedgerEnabled();

        if (nextDelay < 0L || nextDelay > MAX_LISTENER_DELAY_MS) {
            throw new IllegalArgumentException(
                    "listenerDelayMs 必须在 0.." + MAX_LISTENER_DELAY_MS + " 之间，实际: " + nextDelay);
        }
        if (nextTransient < 0 || nextTransient > 100) {
            throw new IllegalArgumentException(
                    "transientFailureRatePct 必须在 0..100 之间，实际: " + nextTransient);
        }
        if (nextNonRetryable < 0 || nextNonRetryable > 100) {
            throw new IllegalArgumentException(
                    "nonRetryableFailureRatePct 必须在 0..100 之间，实际: " + nextNonRetryable);
        }
        if (nextTransient + nextNonRetryable > 100) {
            throw new IllegalArgumentException(
                    "transientFailureRatePct 与 nonRetryableFailureRatePct 之和不能超过 100");
        }

        this.snapshot = new ControlSnapshot(nextDelay, nextTransient, nextNonRetryable, nextLedger);
        return this.snapshot;
    }

    private static String resolveInstanceId() {
        String envInstance = System.getenv("BENCH_INSTANCE_ID");
        if (envInstance != null && !envInstance.isBlank()) {
            return envInstance.trim();
        }
        String hostname = System.getenv("HOSTNAME");
        if (hostname != null && !hostname.isBlank()) {
            return hostname.trim();
        }
        try {
            String localHost = InetAddress.getLocalHost().getHostName();
            if (localHost != null && !localHost.isBlank()) {
                return localHost.trim();
            }
        } catch (Exception ignored) {
            // 无主机名解析环境时回退为随机短码
        }
        return "bench-" + UUID.randomUUID().toString().substring(0, 8);
    }

    /**
     * 运行期控制参数只读快照。
     */
    public record ControlSnapshot(
            long listenerDelayMs,
            int transientFailureRatePct,
            int nonRetryableFailureRatePct,
            boolean idempotentLedgerEnabled
    ) {
    }
}
