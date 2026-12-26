package io.github.codingox.deferx.demo.kotlin

import com.fasterxml.jackson.annotation.JsonCreator
import com.fasterxml.jackson.annotation.JsonProperty
import io.github.codingox.deferx.DeferXKey
import io.github.codingox.deferx.DeferXType
import java.time.Instant
import java.util.UUID

/**
 * 库存预占释放延迟事件（Kotlin data class，UUID 业务标识）。
 *
 * <p>与 [OrderTimeoutEvent] 同样的最小显式注解方案：{@code @JsonCreator + @param:JsonProperty}
 * 供 Starter 私有 Jackson mapper 通过主构造器重建；{@code @field:DeferXKey} 把 UUID 业务标识放到
 * backing field 上，供 Starter 按 UUID 规范化编码（小写文本）并做活跃唯一去重。</p>
 */
@DeferXType("demo.kotlin.inventory.release")
data class InventoryReleaseEvent @JsonCreator constructor(
    @param:JsonProperty("reservationId") @field:DeferXKey val reservationId: UUID,
    @param:JsonProperty("sku") val sku: String,
    @param:JsonProperty("quantity") val quantity: Int,
    @param:JsonProperty("releaseAt") val releaseAt: Instant,
    @param:JsonProperty("warehouseCodes") val warehouseCodes: List<String>,
    @param:JsonProperty("reason") val reason: String?,
)
