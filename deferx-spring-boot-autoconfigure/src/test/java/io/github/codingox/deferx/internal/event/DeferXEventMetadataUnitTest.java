package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link DeferXEventMetadata} 与 {@link DeferXEventCodec} 契约深化行为单测：
 * 验证业务标识提取/查找类型校验、单参/带上下文监听代理调用与异常解包，以及基于元数据的 C1 编解码。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
class DeferXEventMetadataUnitTest {

    @Test
    void shouldExtractAndEncodeBusinessKeyAndRejectNullOrMismatchedLookupTypes() throws Exception {
        SampleListener listener = new SampleListener();
        DeferXEventMetadata uuidMeta = DeferXEventMetadata.bind(
                "UUID_EVENT", UuidEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onUuid", UuidEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));

        UUID id = UUID.fromString("A1B2C3D4-E5F6-4789-ABCD-0123456789EF");
        assertThat(uuidMeta.hasKey()).isTrue();
        assertThat(uuidMeta.extractBusinessKey(new UuidEvent(id))).isEqualTo(id.toString().toLowerCase());
        assertThat(uuidMeta.encodeLookupKey(id)).isEqualTo(id.toString().toLowerCase());

        assertThatThrownBy(() -> uuidMeta.extractBusinessKey(new UuidEvent(null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("UUID_EVENT")
                .hasMessageContaining("bizId");

        assertThatThrownBy(() -> uuidMeta.encodeLookupKey(id.toString()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventType=UUID_EVENT")
                .hasMessageContaining("expected=UUID")
                .hasMessageContaining("actual=java.lang.String");

        DeferXEventMetadata keylessMeta = DeferXEventMetadata.bind(
                "KEYLESS_EVENT", KeylessEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onKeyless", KeylessEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        assertThat(keylessMeta.hasKey()).isFalse();
        assertThat(keylessMeta.extractBusinessKey(new KeylessEvent("v"))).isNull();
        assertThatThrownBy(() -> keylessMeta.encodeLookupKey("any"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("KEYLESS_EVENT")
                .hasMessageContaining("@DeferXKey");
    }

    @Test
    void shouldInvokeSingleArgAndContextAwareListenersAndUnwrapBusinessThrowable() throws Exception {
        AtomicReference<String> singleCaptured = new AtomicReference<>();
        AtomicReference<String> ctxCaptured = new AtomicReference<>();
        SampleListener listener = new SampleListener(singleCaptured, ctxCaptured);

        DeferXEventMetadata singleMeta = DeferXEventMetadata.bind(
                "KEYLESS_EVENT", KeylessEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onKeyless", KeylessEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        assertThat(singleMeta.invokeListener(new KeylessEvent("hello"), stubContext())).isNull();
        assertThat(singleCaptured.get()).isEqualTo("hello");

        DeferXEventMetadata ctxMeta = DeferXEventMetadata.bind(
                "CTX_EVENT", KeylessEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onKeylessWithContext", KeylessEvent.class, DeferXContext.class), true,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        DeferXContext ctx = stubContext();
        assertThat(ctxMeta.invokeListener(new KeylessEvent("world"), ctx)).isNull();
        assertThat(ctxCaptured.get()).isEqualTo("world#" + ctx.attempt() + "/" + ctx.maxAttempts());

        // 业务受检异常与运行时异常均应解包 InvocationTargetException 返回原始原因
        DeferXEventMetadata failingMeta = DeferXEventMetadata.bind(
                "FAIL_EVENT", KeylessEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onCheckedFailure", KeylessEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        Throwable failure = failingMeta.invokeListener(new KeylessEvent("boom"), ctx);
        assertThat(failure)
                .isInstanceOf(SampleCheckedException.class)
                .hasMessage("checked-boom");

        // 包私有类上的 public 监听方法应允许跨包正常调用
        AtomicReference<String> pkgCaptured = new AtomicReference<>();
        PackagePrivateBean pkgBean = new PackagePrivateBean(pkgCaptured);
        DeferXEventMetadata pkgMeta = DeferXEventMetadata.bind(
                "PKG_EVENT", KeylessEvent.class, pkgBean, "packagePrivateBean",
                PackagePrivateBean.class.getMethod("onEvent", KeylessEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        assertThat(pkgMeta.invokeListener(new KeylessEvent("pkg-ok"), ctx)).isNull();
        assertThat(pkgCaptured.get()).isEqualTo("pkg-ok");

        // 不可访问的 private 方法仍应抛出 IllegalStateException
        Method privateMethod = PrivateTarget.class.getDeclaredMethod("hidden", KeylessEvent.class);
        DeferXEventMetadata illegalMeta = DeferXEventMetadata.bind(
                "HIDDEN_EVENT", KeylessEvent.class, new PrivateTarget(), "privateTarget",
                privateMethod, false, 3, Duration.ofSeconds(1), Duration.ofSeconds(10));
        assertThatThrownBy(() -> illegalMeta.invokeListener(new KeylessEvent("x"), ctx))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("无法调用 DeferX 监听方法");
    }

    @Test
    void shouldEncodeAndDecodeViaEventMetadataWithC1KeyConsistencyCheck() throws Exception {
        DeferXEventCodec codec = new DeferXEventCodec();
        SampleListener listener = new SampleListener();
        DeferXEventMetadata meta = DeferXEventMetadata.bind(
                "LONG_EVENT", LongKeyEvent.class, listener, "sampleListener",
                SampleListener.class.getMethod("onLong", LongKeyEvent.class), false,
                3, Duration.ofSeconds(1), Duration.ofSeconds(10));

        String json = codec.encode(new LongKeyEvent(10001L), meta);
        Object decoded = codec.decode(json, meta, "10001");
        assertThat(decoded).isEqualTo(new LongKeyEvent(10001L));

        assertThatThrownBy(() -> codec.decode(json, meta, "99999"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
    }

    private static DeferXContext stubContext() {
        UUID taskId = UUID.randomUUID();
        return new DeferXContext() {
            @Override
            public UUID taskId() {
                return taskId;
            }

            @Override
            public int attempt() {
                return 2;
            }

            @Override
            public int maxAttempts() {
                return 5;
            }
        };
    }

    @DeferXType("UUID_EVENT")
    record UuidEvent(@DeferXKey UUID bizId) {
    }

    @DeferXType("LONG_EVENT")
    record LongKeyEvent(@DeferXKey long orderId) {
    }

    @DeferXType("KEYLESS_EVENT")
    record KeylessEvent(String value) {
    }

    static final class SampleCheckedException extends Exception {
        SampleCheckedException(String message) {
            super(message);
        }
    }

    public static class SampleListener {
        private final AtomicReference<String> singleCaptured;
        private final AtomicReference<String> ctxCaptured;

        SampleListener() {
            this(new AtomicReference<>(), new AtomicReference<>());
        }

        SampleListener(AtomicReference<String> singleCaptured, AtomicReference<String> ctxCaptured) {
            this.singleCaptured = singleCaptured;
            this.ctxCaptured = ctxCaptured;
        }

        public void onUuid(UuidEvent event) {
        }

        public void onLong(LongKeyEvent event) {
        }

        public void onKeyless(KeylessEvent event) {
            singleCaptured.set(event.value());
        }

        public void onKeylessWithContext(KeylessEvent event, DeferXContext context) {
            ctxCaptured.set(event.value() + "#" + context.attempt() + "/" + context.maxAttempts());
        }

        public void onCheckedFailure(KeylessEvent event) throws SampleCheckedException {
            throw new SampleCheckedException("checked-boom");
        }
    }

    static final class PackagePrivateBean {
        private final AtomicReference<String> captured;

        PackagePrivateBean(AtomicReference<String> captured) {
            this.captured = captured;
        }

        public void onEvent(KeylessEvent event) {
            captured.set(event.value());
        }
    }

    private static final class PrivateTarget {
        private void hidden(KeylessEvent event) {
        }
    }
}
