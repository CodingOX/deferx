package io.github.codingox.deferx.internal.worker;

import io.github.codingox.deferx.NonRetryableDeferXException;
import io.github.codingox.deferx.TerminalFailureCategory;
import io.github.codingox.deferx.TerminalFailureSubReason;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.worker.WorkerFailurePolicy.FailureDecision;
import io.github.codingox.deferx.internal.worker.WorkerFailurePolicy.FailureDecision.Retry;
import io.github.codingox.deferx.internal.worker.WorkerFailurePolicy.FailureDecision.TerminalFail;
import io.github.codingox.deferx.internal.worker.WorkerLeaseStore.RecoveryDecision;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link WorkerFailurePolicy} 纯内存行为单测：
 * 统一验证监听异常、载荷解码失败、路由缺失、租约过期恢复四条路径的额度/分类/退避/脱敏裁决。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class WorkerFailurePolicyUnitTest {

    private static final Duration GLOBAL_INITIAL = Duration.ofSeconds(2);
    private static final Duration GLOBAL_MAX = Duration.ofSeconds(30);

    @Test
    void shouldDecideOrdinaryListenerFailureRetryAndExhaustionUsingListenerOverlayBackoff() throws Exception {
        DeferXEventMetadata metadata = metadata("ORDER_CLOSE", Duration.ofSeconds(5), Duration.ofSeconds(20));
        DeferXEventRegistry registry = registryWith(metadata);
        WorkerFailurePolicy policy = new WorkerFailurePolicy(registry, GLOBAL_INITIAL, GLOBAL_MAX);

        FailureDecision first = policy.decideListenerFailure(metadata, 1, 3, new IllegalStateException("secret=123"));
        assertThat(first).isInstanceOfSatisfying(Retry.class, retry -> {
            assertThat(retry.backoff()).isEqualTo(Duration.ofSeconds(5));
            assertThat(retry.lastError()).isEqualTo("LISTENER:IllegalStateException");
        });

        FailureDecision second = policy.decideListenerFailure(metadata, 2, 3, new IllegalStateException("secret=456"));
        assertThat(second).isInstanceOfSatisfying(Retry.class, retry ->
                assertThat(retry.backoff()).isEqualTo(Duration.ofSeconds(10)));

        FailureDecision exhausted = policy.decideListenerFailure(metadata, 3, 3, new IllegalStateException("secret=789"));
        assertThat(exhausted).isInstanceOfSatisfying(TerminalFail.class, fail -> {
            assertThat(fail.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(fail.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);
            assertThat(fail.lastError()).isEqualTo("LISTENER:IllegalStateException");
        });
    }

    @Test
    void shouldClassifyDirectAndWrappedNonRetryableImmediatelyAndHandleCauseCyclesSafely() throws Exception {
        DeferXEventMetadata metadata = metadata("ORDER_CLOSE", Duration.ofSeconds(1), Duration.ofSeconds(10));
        WorkerFailurePolicy policy = new WorkerFailurePolicy(registryWith(metadata), GLOBAL_INITIAL, GLOBAL_MAX);

        // 直接抛出与被代理包装的 NonRetryableDeferXException 即使额度未尽也立即进入 NON_RETRYABLE 最终失败
        RuntimeException wrapped = new RuntimeException("proxy-wrap", new NonRetryableDeferXException("sensitive-msg"));
        FailureDecision nonRetryable = policy.decideListenerFailure(metadata, 1, 5, wrapped);
        assertThat(nonRetryable).isInstanceOfSatisfying(TerminalFail.class, fail -> {
            assertThat(fail.category()).isEqualTo(TerminalFailureCategory.NON_RETRYABLE);
            assertThat(fail.subReason()).isEqualTo(TerminalFailureSubReason.LISTENER);
            assertThat(fail.lastError()).isEqualTo("LISTENER:RuntimeException");
        });

        // cause 链成环且覆写会抛错的 equals/hashCode：必须按引用去重退出循环并回退普通额度裁决
        RuntimeException a = new ThrowingEqualsException("a");
        RuntimeException b = new ThrowingEqualsException("b");
        a.initCause(b);
        b.initCause(a);
        FailureDecision cyclicRetry = policy.decideListenerFailure(metadata, 1, 3, a);
        assertThat(cyclicRetry).isInstanceOfSatisfying(Retry.class, retry -> {
            assertThat(retry.backoff()).isEqualTo(Duration.ofSeconds(1));
            assertThat(retry.lastError()).isEqualTo("LISTENER:ThrowingEqualsException");
        });

        // 即使额度已满，显式不可重试异常仍优先归类为 NON_RETRYABLE 而非 ATTEMPTS_EXHAUSTED
        FailureDecision priority = policy.decideListenerFailure(
                metadata, 3, 3, new NonRetryableDeferXException("explicit"));
        assertThat(priority).isInstanceOfSatisfying(TerminalFail.class, fail ->
                assertThat(fail.category()).isEqualTo(TerminalFailureCategory.NON_RETRYABLE));
    }

    @Test
    void shouldDecideDecodeAndRoutingFailuresWithoutCheckingNonRetryableChain() throws Exception {
        DeferXEventMetadata metadata = metadata("ORDER_CLOSE", Duration.ofSeconds(4), Duration.ofSeconds(16));
        WorkerFailurePolicy policy = new WorkerFailurePolicy(registryWith(metadata), GLOBAL_INITIAL, GLOBAL_MAX);

        // 解码失败不进入监听也不检查 NonRetryable，按当前监听 overlay 退避；耗尽时归类为 DECODE
        FailureDecision decodeRetry = policy.decideDecodeFailure(
                metadata, 1, 2, new NonRetryableDeferXException("wrapped-decode"));
        assertThat(decodeRetry).isInstanceOfSatisfying(Retry.class, retry -> {
            assertThat(retry.backoff()).isEqualTo(Duration.ofSeconds(4));
            assertThat(retry.lastError()).isEqualTo("DECODE:NonRetryableDeferXException");
        });

        FailureDecision decodeExhausted = policy.decideDecodeFailure(
                metadata, 2, 2, new IllegalArgumentException("bad json"));
        assertThat(decodeExhausted).isInstanceOfSatisfying(TerminalFail.class, fail -> {
            assertThat(fail.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(fail.subReason()).isEqualTo(TerminalFailureSubReason.DECODE);
            assertThat(fail.lastError()).isEqualTo("DECODE:IllegalArgumentException");
        });

        // 路由缺失始终使用全局默认退避；耗尽时归类为 ROUTE_MISSING
        FailureDecision routeRetry = policy.decideRoutingFailure(1, 2);
        assertThat(routeRetry).isInstanceOfSatisfying(Retry.class, retry -> {
            assertThat(retry.backoff()).isEqualTo(GLOBAL_INITIAL);
            assertThat(retry.lastError()).isEqualTo("ROUTE:missing");
        });

        FailureDecision routeExhausted = policy.decideRoutingFailure(2, 2);
        assertThat(routeExhausted).isInstanceOfSatisfying(TerminalFail.class, fail -> {
            assertThat(fail.category()).isEqualTo(TerminalFailureCategory.ATTEMPTS_EXHAUSTED);
            assertThat(fail.subReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
            assertThat(fail.lastError()).isEqualTo("ROUTE:missing");
        });
    }

    @Test
    void shouldDecideExpiredLeaseRecoveryForRoutedAndUnroutedEventTypes() throws Exception {
        DeferXEventMetadata metadata = metadata("ORDER_CLOSE", Duration.ofSeconds(3), Duration.ofSeconds(12));
        WorkerFailurePolicy policy = new WorkerFailurePolicy(registryWith(metadata), GLOBAL_INITIAL, GLOBAL_MAX);

        // 有路由：使用该路由 overlay 退避并记 LEASE:expired
        RecoveryDecision routedRetry = policy.decideRecovery("ORDER_CLOSE", 2, 4);
        assertThat(routedRetry.terminalFailed()).isFalse();
        assertThat(routedRetry.retryBackoff()).isEqualTo(Duration.ofSeconds(6));
        assertThat(routedRetry.lastError()).isEqualTo("LEASE:expired");

        RecoveryDecision routedFail = policy.decideRecovery("ORDER_CLOSE", 4, 4);
        assertThat(routedFail.terminalFailed()).isTrue();
        assertThat(routedFail.terminalSubReason()).isEqualTo(TerminalFailureSubReason.LEASE_EXPIRED);
        assertThat(routedFail.lastError()).isEqualTo("LEASE:expired");

        // 无路由：使用全局退避并记 ROUTE:missing
        RecoveryDecision missingRetry = policy.decideRecovery("UNKNOWN_EVENT", 2, 3);
        assertThat(missingRetry.terminalFailed()).isFalse();
        assertThat(missingRetry.retryBackoff()).isEqualTo(Duration.ofSeconds(4));
        assertThat(missingRetry.lastError()).isEqualTo("ROUTE:missing");

        RecoveryDecision missingFail = policy.decideRecovery("UNKNOWN_EVENT", 3, 3);
        assertThat(missingFail.terminalFailed()).isTrue();
        assertThat(missingFail.terminalSubReason()).isEqualTo(TerminalFailureSubReason.ROUTE_MISSING);
        assertThat(missingFail.lastError()).isEqualTo("ROUTE:missing");
    }

    @Test
    void shouldDoubleBeforeRoundingSubMillisecondBackoffAndCapWithoutOverflow() throws Exception {
        Duration half = Duration.ofNanos(500_000);
        Duration minute = Duration.ofMinutes(1);
        WorkerFailurePolicy policy = new WorkerFailurePolicy(new DeferXEventRegistry(), half, minute);

        assertThat(retryBackoff(policy.decideRoutingFailure(1, 10))).isEqualTo(Duration.ofMillis(1));
        assertThat(retryBackoff(policy.decideRoutingFailure(2, 10)))
                .as("0.5ms × 2 = 1ms，不得截断为零")
                .isEqualTo(Duration.ofMillis(1));
        assertThat(retryBackoff(policy.decideRoutingFailure(3, 10)))
                .as("0.5ms × 4 = 2ms")
                .isEqualTo(Duration.ofMillis(2));
        assertThat(retryBackoff(policy.decideRoutingFailure(Integer.MAX_VALUE - 1, Integer.MAX_VALUE)))
                .as("极大尝试次数不得溢出，应封顶至 maxBackoff")
                .isEqualTo(minute);

        // 先封顶 1.5ms，再向上取整到 2ms
        DeferXEventMetadata cappedMeta = metadata("CAP_EVENT", Duration.ofNanos(750_000), Duration.ofNanos(1_500_000));
        assertThat(retryBackoff(policy.decideListenerFailure(cappedMeta, 3, 10, new RuntimeException("x"))))
                .isEqualTo(Duration.ofMillis(2));

        // 0 退避保持 0；initial > max 时自动以 initial 为上限
        DeferXEventMetadata zeroMeta = metadata("ZERO_EVENT", Duration.ZERO, Duration.ofSeconds(5));
        assertThat(retryBackoff(policy.decideListenerFailure(zeroMeta, 2, 10, new RuntimeException("x"))))
                .isEqualTo(Duration.ZERO);
        DeferXEventMetadata invertedMeta = metadata("INV_EVENT", Duration.ofSeconds(10), Duration.ofSeconds(2));
        assertThat(retryBackoff(policy.decideListenerFailure(invertedMeta, 2, 10, new RuntimeException("x"))))
                .isEqualTo(Duration.ofSeconds(10));
    }

    @Test
    void shouldSanitizeLastErrorWithoutLeakingMessageOrSplittingSurrogates() throws Exception {
        DeferXEventMetadata metadata = metadata("ORDER_CLOSE", Duration.ofSeconds(1), Duration.ofSeconds(10));
        WorkerFailurePolicy policy = new WorkerFailurePolicy(registryWith(metadata), GLOBAL_INITIAL, GLOBAL_MAX);

        // 匿名子类 getSimpleName() 为空时回退 Unknown，且绝不泄露异常消息
        RuntimeException anonymous = new RuntimeException("token=SECRET_XYZ") {
        };
        FailureDecision anonDecision = policy.decideListenerFailure(metadata, 1, 3, anonymous);
        assertThat(anonDecision.lastError()).isEqualTo("LISTENER:Unknown");

        // null 异常安全回退 Unknown
        FailureDecision nullDecision = policy.decideListenerFailure(metadata, 1, 3, null);
        assertThat(nullDecision.lastError()).isEqualTo("LISTENER:Unknown");

        // NUL 字符转义 + 超长代理对按 Unicode 码点截断至 1000（不拆开高低代理对）
        String escaped = WorkerFailurePolicy.sanitizeRaw("A\u0000B");
        assertThat(escaped).isEqualTo("A\\u0000B");

        String emoji = "\uD83D\uDE80";
        String overlong = emoji.repeat(1005);
        String truncated = WorkerFailurePolicy.sanitizeRaw(overlong);
        assertThat(truncated.codePointCount(0, truncated.length())).isEqualTo(1000);
        assertThat(Character.isHighSurrogate(truncated.charAt(truncated.length() - 1))).isFalse();
    }

    private static Duration retryBackoff(FailureDecision decision) {
        assertThat(decision).isInstanceOf(Retry.class);
        return ((Retry) decision).backoff();
    }

    private static DeferXEventRegistry registryWith(DeferXEventMetadata metadata) {
        DeferXEventRegistry registry = new DeferXEventRegistry();
        registry.register(metadata);
        return registry;
    }

    private static DeferXEventMetadata metadata(String eventType, Duration initial, Duration max) throws Exception {
        return new DeferXEventMetadata(
                eventType,
                DummyEvent.class,
                null,
                new DummyListener(),
                "dummyListener",
                DummyListener.class.getMethod("onEvent", DummyEvent.class),
                false,
                3,
                initial,
                max);
    }

    private record DummyEvent(String id) {
    }

    static final class DummyListener {
        public void onEvent(DummyEvent event) {
        }
    }

    private static final class ThrowingEqualsException extends RuntimeException {
        private ThrowingEqualsException(String message) {
            super(message);
        }

        @Override
        public boolean equals(Object obj) {
            throw new AssertionError("不得调用业务异常 equals");
        }

        @Override
        public int hashCode() {
            throw new AssertionError("不得调用业务异常 hashCode");
        }
    }
}
