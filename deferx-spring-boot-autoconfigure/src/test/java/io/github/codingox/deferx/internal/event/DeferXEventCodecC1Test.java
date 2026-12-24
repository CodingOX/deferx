package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C1 编解码契约：可选字段双向可读，业务标识按 JSON 存在性与任务行精确复核。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXEventCodecC1Test {

    private final DeferXEventCodec codec = new DeferXEventCodec();
    private final DeferXKeyDescriptor orderKey = keyDescriptor(OldOrder.class);
    private final DeferXKeyDescriptor nameKey = keyDescriptor(NamedEvent.class);

    @Test
    void shouldReadOldPayloadIntoNewTypeWithMissingOptionalField() {
        String oldJson = codec.encode(new OldOrder(10001L), orderKey);
        DeferXKeyDescriptor newKey = keyDescriptor(NewOrder.class);

        NewOrder decoded = (NewOrder) codec.decode(oldJson, NewOrder.class, newKey, "10001");

        assertThat(decoded.orderId()).isEqualTo(10001L);
        assertThat(decoded.channel()).isNull();
    }

    @Test
    void shouldReadNewPayloadIntoOldTypeIgnoringUnknownOptionalField() {
        DeferXKeyDescriptor newKey = keyDescriptor(NewOrder.class);
        String newJson = codec.encode(new NewOrder(10001L, "app"), newKey);

        OldOrder decoded = (OldOrder) codec.decode(newJson, OldOrder.class, orderKey, "10001");

        assertThat(decoded.orderId()).isEqualTo(10001L);
        assertThat(newJson).contains("\"channel\"");
    }

    @Test
    void shouldAcceptIntegerZeroAsPersistedBusinessKey() {
        String json = codec.encode(new OldOrder(0L), orderKey);

        OldOrder decoded = (OldOrder) codec.decode(json, OldOrder.class, orderKey, "0");

        assertThat(decoded.orderId()).isZero();
        assertThat(json).contains("\"orderId\":0");
    }

    @Test
    void shouldAcceptEmptyStringAsPersistedBusinessKey() {
        String json = codec.encode(new NamedEvent(""), nameKey);

        NamedEvent decoded = (NamedEvent) codec.decode(json, NamedEvent.class, nameKey, "");

        assertThat(decoded.name()).isEmpty();
    }

    @Test
    void shouldRejectMissingKeyPropertyBeforeListenerShapeIsTrusted() {
        assertThatThrownBy(() -> codec.decode("{}", OldOrder.class, orderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void shouldRejectNullKeyPropertyEvenWhenPersistedKeyExists() {
        assertThatThrownBy(() ->
                codec.decode("{\"orderId\":null}", OldOrder.class, orderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void shouldRejectDecodedKeyThatDoesNotMatchPersistedBusinessKey() {
        String json = codec.encode(new OldOrder(10001L), orderKey);

        assertThatThrownBy(() -> codec.decode(json, OldOrder.class, orderKey, "10002"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("business_key");
    }

    @Test
    void shouldRejectWebSnakeCasePropertyNameAsPersistenceContract() {
        assertThatThrownBy(() ->
                codec.decode("{\"order_id\":10001}", OldOrder.class, orderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void shouldSkipKeyCheckWhenEventDeclaresNoBusinessKey() {
        String json = "{\"value\":\"ok\"}";

        KeylessEvent decoded = (KeylessEvent) codec.decode(json, KeylessEvent.class, null, null);

        assertThat(decoded.value()).isEqualTo("ok");
    }

    private static DeferXKeyDescriptor keyDescriptor(Class<?> eventClass) {
        for (RecordComponent component : eventClass.getRecordComponents()) {
            if (component.getAnnotation(DeferXKey.class) != null) {
                return DeferXKeyDescriptor.forRecordComponent(
                        component, DeferXKeyType.resolveSupported(component.getType()));
            }
        }
        throw new IllegalStateException("测试事件缺少 @DeferXKey: " + eventClass.getName());
    }

    @DeferXType("ORDER_TIMEOUT")
    record OldOrder(@DeferXKey long orderId) {
    }

    @DeferXType("ORDER_TIMEOUT")
    record NewOrder(@DeferXKey long orderId, String channel) {
    }

    @DeferXType("NAMED")
    record NamedEvent(@DeferXKey String name) {
    }

    @DeferXType("KEYLESS")
    record KeylessEvent(String value) {
    }
}
