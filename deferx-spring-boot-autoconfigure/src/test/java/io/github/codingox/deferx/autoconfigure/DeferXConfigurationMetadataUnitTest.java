package io.github.codingox.deferx.autoconfigure;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 校验 Spring Boot 配置元数据生成产物严格覆盖 V1 全部 19 项公开配置，
 * 且包含完整简体中文描述与 {@code deferx.cleanup.failed-retention} 候选值提示。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
class DeferXConfigurationMetadataUnitTest {

    private static final String METADATA_RESOURCE = "META-INF/spring-configuration-metadata.json";

    private static final Set<String> APPROVED_PROPERTIES = new TreeSet<>(Set.of(
            "deferx.enabled",
            "deferx.redis.enabled",
            "deferx.redis.prefix",
            "deferx.worker.enabled",
            "deferx.worker.concurrency",
            "deferx.worker.scan-interval",
            "deferx.worker.recovery-interval",
            "deferx.worker.shutdown-timeout",
            "deferx.execution.lease-duration",
            "deferx.execution.renew-interval",
            "deferx.execution.max-duration",
            "deferx.retry.max-attempts",
            "deferx.retry.initial-backoff",
            "deferx.retry.max-backoff",
            "deferx.cleanup.enabled",
            "deferx.cleanup.interval",
            "deferx.cleanup.success-retention",
            "deferx.cleanup.cancelled-retention",
            "deferx.cleanup.failed-retention"
    ));

    @Test
    void shouldGenerateExactNineteenPropertiesWithDescriptionsAndHints() throws Exception {
        ObjectMapper objectMapper = new ObjectMapper();
        JsonNode root;
        try (InputStream in = DeferXConfigurationMetadataUnitTest.class
                .getClassLoader()
                .getResourceAsStream(METADATA_RESOURCE)) {
            assertThat(in)
                    .as("编译产物中必须存在 %s", METADATA_RESOURCE)
                    .isNotNull();
            root = objectMapper.readTree(in);
        }

        // 严格核验 properties 数量与键名集合，防止多出第 20 项或遗漏字段
        JsonNode propertiesNode = root.path("properties");
        assertThat(propertiesNode.isArray()).isTrue();
        Map<String, JsonNode> propertyByName = new HashMap<>();
        for (JsonNode prop : propertiesNode) {
            String name = prop.path("name").asText();
            assertThat(propertyByName.put(name, prop))
                    .as("配置元数据中不得出现重复键名: %s", name)
                    .isNull();
        }
        assertThat(propertyByName.keySet())
                .as("配置元数据键名必须严格等于已批准的 19 项公开配置")
                .isEqualTo(APPROVED_PROPERTIES);
        assertThat(propertyByName).hasSize(19);

        // 核验每项均具备非空描述，且 scan-interval 说明按运行模式取默认值
        for (Map.Entry<String, JsonNode> entry : propertyByName.entrySet()) {
            String description = entry.getValue().path("description").asText("");
            assertThat(description)
                    .as("配置项 %s 必须包含非空 description", entry.getKey())
                    .isNotBlank();
        }
        assertThat(propertyByName.get("deferx.worker.scan-interval").path("description").asText())
                .contains("1s")
                .contains("10s");

        // 核验 failed-retention 的 hints 包含 never 候选值
        JsonNode hintsNode = root.path("hints");
        assertThat(hintsNode.isArray()).isTrue();
        Set<String> failedRetentionHints = new HashSet<>();
        for (JsonNode hint : hintsNode) {
            if ("deferx.cleanup.failed-retention".equals(hint.path("name").asText())) {
                for (JsonNode valueNode : hint.path("values")) {
                    failedRetentionHints.add(valueNode.path("value").asText());
                }
            }
        }
        assertThat(failedRetentionHints)
                .as("deferx.cleanup.failed-retention hints 必须包含 never 候选值")
                .contains("never", "30d", "90d");
    }
}
