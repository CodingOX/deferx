package io.github.codingox.deferx.demo.kotlin

import com.fasterxml.jackson.annotation.JsonCreator
import com.fasterxml.jackson.annotation.JsonProperty
import io.github.codingox.deferx.DeferXKey
import io.github.codingox.deferx.DeferXType
import java.time.Instant

/** 下单渠道，用于验证枚举载荷可被 Starter 私有 mapper 精确重建。 */
enum class OrderChannel {
    APP,
    WEB,
    CALL_CENTER,
}

/** 订单行：嵌套 data class、整数数量与以「分」为单位的 Long 金额。 */
data class OrderLine @JsonCreator constructor(
    @param:JsonProperty("sku") val sku: String,
    @param:JsonProperty("quantity") val quantity: Int,
    @param:JsonProperty("unitPriceInCents") val unitPriceInCents: Long,
)

/** 收货地址：嵌套 data class 与中文字符串。 */
data class ShippingAddress @JsonCreator constructor(
    @param:JsonProperty("province") val province: String,
    @param:JsonProperty("city") val city: String,
    @param:JsonProperty("postalCode") val postalCode: String,
)

/**
 * 订单超时延迟事件（Kotlin data class）。
 *
 * <p>Starter 的 {@code DeferXEventCodec} 使用独立私有 Jackson ObjectMapper（只注册 JavaTimeModule，
 * 不是应用上下文里的 ObjectMapper，也不会自动发现 KotlinModule）。因此这里采用最小显式注解方案：</p>
 * <ul>
 *   <li>{@code @JsonCreator} + {@code @param:JsonProperty}：告诉私有 mapper 如何用 Kotlin 主构造器重建 data class；</li>
 *   <li>{@code @field:DeferXKey}：把业务标识注解明确放到与 JSON 属性同名的 backing field 上，
 *       供 Starter 的字段反射提取与活跃唯一键使用；</li>
 *   <li>不引入 jackson-module-kotlin，也不注册/替换任何 ObjectMapper Bean；</li>
 *   <li>金额统一以「分」为单位的 Long 传输，避免 BigDecimal 经 JSON 树重建后尾随零标度被规范化（如 1299.50 → 1299.5）导致 Kotlin data class equals 失真。</li>
 * </ul>
 */
@DeferXType("demo.kotlin.order.timeout")
data class OrderTimeoutEvent @JsonCreator constructor(
    @param:JsonProperty("orderNo") @field:DeferXKey val orderNo: String,
    @param:JsonProperty("amountInCents") val amountInCents: Long,
    @param:JsonProperty("currency") val currency: String,
    @param:JsonProperty("channel") val channel: OrderChannel,
    @param:JsonProperty("occurredAt") val occurredAt: Instant,
    @param:JsonProperty("expiresAt") val expiresAt: Instant,
    @param:JsonProperty("lines") val lines: List<OrderLine>,
    @param:JsonProperty("shippingAddress") val shippingAddress: ShippingAddress,
    @param:JsonProperty("tags") val tags: List<String>,
    @param:JsonProperty("customerNote") val customerNote: String?,
)
