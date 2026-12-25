package io.github.codingox.deferx.internal.event;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.RecordComponent;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * C1 编解码契约：可选字段双向可读，业务标识按 JSON 存在性、标量类型与任务行精确复核，并脱敏报错。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
class DeferXEventCodecC1Test {

    private final DeferXEventCodec codec = new DeferXEventCodec();
    private final DeferXKeyDescriptor orderKey = keyDescriptor(OldOrder.class);
    private final DeferXKeyDescriptor nameKey = keyDescriptor(NamedEvent.class);
    private final DeferXKeyDescriptor boxedOrderKey = keyDescriptor(BoxedOrder.class);
    private final DeferXKeyDescriptor intKey = keyDescriptor(IntOrder.class);
    private final DeferXKeyDescriptor uuidKey = keyDescriptor(UuidOrder.class);
    private final DeferXKeyDescriptor pojoOrderKey = fieldKeyDescriptor(MutableOrderPojo.class, "orderId");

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
                .hasMessageContaining("business_key")
                .hasMessageNotContaining("10001")
                .hasMessageNotContaining("10002");
    }

    @Test
    void shouldSanitizeSensitiveStringKeysWhenBusinessKeyMismatchOccurs() {
        String json = codec.encode(new NamedEvent("secret-decoded-key"), nameKey);

        assertThatThrownBy(() -> codec.decode(json, NamedEvent.class, nameKey, "secret-persisted-key"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("business_key")
                .hasMessageNotContaining("secret-persisted-key")
                .hasMessageNotContaining("secret-decoded-key");
    }

    @Test
    void shouldRejectPersistedBusinessKeyWhenEventDeclaresNoBusinessKey() {
        assertThatThrownBy(() ->
                codec.decode("{\"orderId\":10001}", KeylessOrder.class, null, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("business_key")
                .hasMessageNotContaining("10001");
    }

    @Test
    void shouldRejectNullPersistedBusinessKeyWhenEventDeclaresBusinessKey() {
        String json = codec.encode(new OldOrder(10001L), orderKey);

        assertThatThrownBy(() -> codec.decode(json, OldOrder.class, orderKey, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("business_key")
                .hasMessageNotContaining("10001");
    }

    @Test
    void shouldRejectJsonStringCoercedIntoLongBusinessKey() {
        assertThatThrownBy(() ->
                codec.decode("{\"orderId\":\"10001\"}", OldOrder.class, orderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId")
                .hasMessageNotContaining("10001");
    }

    @Test
    void shouldRejectJsonNumberCoercedIntoStringBusinessKey() {
        assertThatThrownBy(() ->
                codec.decode("{\"name\":10001}", NamedEvent.class, nameKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("name")
                .hasMessageNotContaining("10001");
    }

    @Test
    void shouldRejectJsonFloatCoercedIntoLongBusinessKey() {
        assertThatThrownBy(() ->
                codec.decode("{\"orderId\":10001.0}", OldOrder.class, orderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId")
                .hasMessageNotContaining("10001");
    }

    @Test
    void shouldAcceptIntAndUuidBusinessKeysAndRejectTypeDrift() {
        UUID id = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        String intJson = codec.encode(new IntOrder(42), intKey);
        IntOrder decodedInt = (IntOrder) codec.decode(intJson, IntOrder.class, intKey, "42");
        assertThat(decodedInt.code()).isEqualTo(42);

        String uuidJson = codec.encode(new UuidOrder(id), uuidKey);
        UuidOrder decodedUuid = (UuidOrder) codec.decode(uuidJson, UuidOrder.class, uuidKey, id.toString());
        assertThat(decodedUuid.bizId()).isEqualTo(id);

        assertThatThrownBy(() ->
                codec.decode("{\"code\":\"42\"}", IntOrder.class, intKey, "42"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("code");
        assertThatThrownBy(() ->
                codec.decode("{\"code\":42.0}", IntOrder.class, intKey, "42"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("code");
        assertThatThrownBy(() ->
                codec.decode("{\"bizId\":123}", UuidOrder.class, uuidKey, "123"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("bizId");
    }

    @Test
    void shouldRejectMissingKeyPropertyOnStringKeyEvent() {
        assertThatThrownBy(() -> codec.decode("{}", NamedEvent.class, nameKey, ""))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("name");
    }

    @Test
    void shouldRejectNullKeyPropertyOnStringKeyEvent() {
        assertThatThrownBy(() -> codec.decode("{\"name\":null}", NamedEvent.class, nameKey, ""))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("name");
    }

    @Test
    void shouldRejectMissingKeyPropertyOnBoxedLongKeyEvent() {
        assertThatThrownBy(() -> codec.decode("{}", BoxedOrder.class, boxedOrderKey, "10001"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
    }

    @Test
    void shouldRejectMissingKeyPropertyOnPojoWithDefaultZeroKey() {
        assertThatThrownBy(() -> codec.decode("{}", MutableOrderPojo.class, pojoOrderKey, "0"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("orderId");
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

    private static DeferXKeyDescriptor fieldKeyDescriptor(Class<?> eventClass, String fieldName) {
        try {
            Field field = eventClass.getDeclaredField(fieldName);
            return DeferXKeyDescriptor.forField(field, DeferXKeyType.resolveSupported(field.getType()));
        } catch (NoSuchFieldException ex) {
            throw new IllegalStateException("测试事件缺少字段: " + fieldName, ex);
        }
    }

    @DeferXType("ORDER_TIMEOUT")
    record OldOrder(@DeferXKey long orderId) {
    }

    @DeferXType("ORDER_TIMEOUT")
    record NewOrder(@DeferXKey long orderId, String channel) {
    }

    @DeferXType("ORDER_TIMEOUT")
    record KeylessOrder(long orderId) {
    }

    @DeferXType("BOXED_ORDER")
    record BoxedOrder(@DeferXKey Long orderId) {
    }

    @DeferXType("INT_ORDER")
    record IntOrder(@DeferXKey int code) {
    }

    @DeferXType("UUID_ORDER")
    record UuidOrder(@DeferXKey UUID bizId) {
    }

    @DeferXType("POJO_ORDER")
    static final class MutableOrderPojo {
        @DeferXKey
        public long orderId;
    }

    @DeferXType("NAMED")
    record NamedEvent(@DeferXKey String name) {
    }

    @DeferXType("KEYLESS")
    record KeylessEvent(String value) {
    }
}
