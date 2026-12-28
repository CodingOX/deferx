package io.github.codingox.deferx;

import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * deferx-core 公开最终失败通知 SPI 契约单测（ADR-0019）。
 *
 * @author CodingOX
 * @since 2026-12-25
 */
class TerminalFailureSpiContractTest {

    @Test
    void shouldExposePublicEnumsAndFunctionalNotifierContract() {
        assertThat(TerminalFailureCategory.values()).containsExactly(
                TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                TerminalFailureCategory.LEASE_EXPIRED_EXHAUSTED);
        assertThat(TerminalFailureSubReason.values()).containsExactly(
                TerminalFailureSubReason.LISTENER,
                TerminalFailureSubReason.DECODE,
                TerminalFailureSubReason.ROUTE_MISSING,
                TerminalFailureSubReason.LEASE_EXPIRED);
        assertThat(DeferXTerminalFailureNotifier.class.isAnnotationPresent(FunctionalInterface.class)).isTrue();

        AtomicReference<DeferXTerminalFailureEvent> received = new AtomicReference<>();
        DeferXTerminalFailureNotifier notifier = received::set;
        UUID taskId = UUID.randomUUID();
        Instant finishedAt = Instant.parse("2026-12-25T07:00:00Z");
        DeferXTerminalFailureEvent event = new DeferXTerminalFailureEvent(
                taskId,
                "ORDER_TIMEOUT",
                3,
                3,
                TerminalFailureCategory.ATTEMPTS_EXHAUSTED,
                TerminalFailureSubReason.LISTENER,
                "LISTENER:IllegalStateException",
                finishedAt);

        notifier.onTerminalFailure(event);

        assertThat(received.get()).isEqualTo(event);
    }

    @Test
    void shouldRejectNullRequiredFieldsAndNegativeCountsAndExcludeSensitiveFields() {
        UUID taskId = UUID.randomUUID();
        Instant now = Instant.parse("2026-12-25T07:00:00Z");

        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                null, "EVT", 1, 1, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, null, 1, 1, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, "EVT", 1, 1, null,
                TerminalFailureSubReason.LISTENER, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, "EVT", 1, 1, TerminalFailureCategory.NON_RETRYABLE,
                null, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, "EVT", 1, 1, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, "EVT", -1, 1, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, now))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new DeferXTerminalFailureEvent(
                taskId, "EVT", 1, -1, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, now))
                .isInstanceOf(IllegalArgumentException.class);

        // 允许 lastError 为 null
        DeferXTerminalFailureEvent nullErr = new DeferXTerminalFailureEvent(
                taskId, "EVT", 0, 0, TerminalFailureCategory.NON_RETRYABLE,
                TerminalFailureSubReason.LISTENER, null, now);
        assertThat(nullErr.lastError()).isNull();

        Set<String> forbidden = Set.of("payload", "businesskey", "remark", "claimtoken", "exception");
        List<String> componentNames = Arrays.stream(DeferXTerminalFailureEvent.class.getRecordComponents())
                .map(RecordComponent::getName)
                .map(n -> n.toLowerCase(Locale.ROOT))
                .toList();
        assertThat(componentNames)
                .contains("lasterror")
                .doesNotContain("sanitizedlasterror")
                .noneMatch(forbidden::contains);

        // DeferXSnapshot 与 DeferXTerminalFailureEvent 统一使用可空 String，不包 Optional
        DeferXSnapshot nullRemark = new DeferXSnapshot(
                taskId, ActiveTaskStatus.PENDING, now, now, 0, 3, null);
        assertThat(nullRemark.remark()).isNull();
        assertThat(Arrays.stream(DeferXContext.class.getMethods())
                .map(java.lang.reflect.Method::getName)
                .toList())
                .contains("taskId", "attempt", "maxAttempts")
                .doesNotContain("executionId");
    }
}
