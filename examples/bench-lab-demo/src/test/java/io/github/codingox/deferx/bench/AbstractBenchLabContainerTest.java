package io.github.codingox.deferx.bench;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.support.EncodedResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * 压测靶场双库端到端容器测试基类（真实随机端口 Web 容器 + {@code db-only} Profile）。
 *
 * @author CodingOX
 * @since 2026-12-26
 */
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "bench.allow-reset=true",
                "management.prometheus.metrics.export.enabled=true",
                "deferx.worker.enabled=true",
                "deferx.worker.concurrency=4",
                "deferx.worker.scan-interval=150ms",
                "deferx.worker.recovery-interval=500ms",
                "deferx.worker.shutdown-timeout=5s",
                "deferx.execution.lease-duration=10s",
                "deferx.execution.renew-interval=2s",
                "deferx.execution.max-duration=30s",
                "deferx.cleanup.enabled=false"
        }
)
@ActiveProfiles("db-only")
@Timeout(180)
abstract class AbstractBenchLabContainerTest {

    private static final String REPO_ROOT_PROPERTY = "deferx.repo.root";

    @Autowired
    private TestRestTemplate restTemplate;

    protected abstract String expectedDialect();

    protected static void initAuthoritativeSchema(
            JdbcDatabaseContainer<?> container,
            boolean isMySql,
            String ddlRelativePath) {
        Path ddlPath = resolveDdlPath(ddlRelativePath);
        try (Connection conn = DriverManager.getConnection(
                container.getJdbcUrl(), container.getUsername(), container.getPassword())) {
            if (!tableExists(conn, isMySql, "deferx_task")) {
                EncodedResource resource = new EncodedResource(new FileSystemResource(ddlPath), StandardCharsets.UTF_8);
                ScriptUtils.executeSqlScript(conn, resource);
            }
        } catch (SQLException ex) {
            throw new IllegalStateException("初始化权威 DDL 失败: " + ddlPath, ex);
        }
    }

    private static boolean tableExists(Connection conn, boolean isMySql, String tableName) throws SQLException {
        DatabaseMetaData meta = conn.getMetaData();
        String schema = isMySql ? null : "public";
        try (ResultSet rs = meta.getTables(conn.getCatalog(), schema, tableName, new String[]{"TABLE"})) {
            return rs.next();
        }
    }

    private static Path resolveDdlPath(String ddlRelativePath) {
        String configuredRoot = System.getProperty(REPO_ROOT_PROPERTY);
        if (configuredRoot != null && !configuredRoot.isBlank()) {
            Path candidate = Path.of(configuredRoot).toAbsolutePath().normalize().resolve(ddlRelativePath);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            throw new IllegalStateException("未在 " + REPO_ROOT_PROPERTY + " 下找到权威 DDL: " + candidate);
        }
        Path current = Path.of("").toAbsolutePath().normalize();
        while (current != null) {
            Path candidate = current.resolve(ddlRelativePath);
            if (Files.isRegularFile(candidate)) {
                return candidate;
            }
            current = current.getParent();
        }
        throw new IllegalStateException("未找到权威 DDL: " + ddlRelativePath);
    }

    @Test
    void endToEndInjectStatsPrometheusControlAndReset() throws Exception {
        // 先验证控制参数更新、读取与非法值 400 校验
        ResponseEntity<JsonNode> badControl = restTemplate.postForEntity(
                "/api/bench/control",
                jsonEntity(Map.of("transientFailureRatePct", 120)),
                JsonNode.class
        );
        assertThat(badControl.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        ResponseEntity<JsonNode> badSumControl = restTemplate.postForEntity(
                "/api/bench/control",
                jsonEntity(Map.of("transientFailureRatePct", 60, "nonRetryableFailureRatePct", 50)),
                JsonNode.class
        );
        assertThat(badSumControl.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

        ResponseEntity<JsonNode> updatedControl = restTemplate.postForEntity(
                "/api/bench/control",
                jsonEntity(Map.of(
                        "listenerDelayMs", 15,
                        "transientFailureRatePct", 0,
                        "nonRetryableFailureRatePct", 0,
                        "idempotentLedgerEnabled", true
                )),
                JsonNode.class
        );
        assertThat(updatedControl.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(updatedControl.getBody()).isNotNull();
        assertThat(updatedControl.getBody().get("listenerDelayMs").asLong()).isEqualTo(15L);

        ResponseEntity<JsonNode> readControl = restTemplate.getForEntity("/api/bench/control", JsonNode.class);
        assertThat(readControl.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(readControl.getBody()).isNotNull();
        assertThat(readControl.getBody().get("listenerDelayMs").asLong()).isEqualTo(15L);
        assertThat(readControl.getBody().get("idempotentLedgerEnabled").asBoolean()).isTrue();

        // 注入 10 条有键任务（8 条正常 + 2 条强制不可重试）与 2 条无键正常任务
        ResponseEntity<JsonNode> keyedInject = restTemplate.postForEntity(
                "/api/bench/inject",
                jsonEntity(Map.of(
                        "batchId", "e2e-keyed",
                        "count", 10,
                        "keyed", true,
                        "delayMs", 0,
                        "spreadMs", 0,
                        "concurrency", 4,
                        "forceNonRetryableCount", 2
                )),
                JsonNode.class
        );
        assertThat(keyedInject.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(keyedInject.getBody()).isNotNull();
        assertThat(keyedInject.getBody().get("created").asInt()).isEqualTo(10);
        assertThat(keyedInject.getBody().get("alreadyExists").asInt()).isZero();
        assertThat(keyedInject.getBody().get("failed").asInt()).isZero();

        ResponseEntity<JsonNode> keylessInject = restTemplate.postForEntity(
                "/api/bench/inject",
                jsonEntity(Map.of(
                        "batchId", "e2e-keyless",
                        "count", 2,
                        "keyed", false,
                        "delayMs", 0,
                        "spreadMs", 0,
                        "concurrency", 2,
                        "forceNonRetryableCount", 0
                )),
                JsonNode.class
        );
        assertThat(keylessInject.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(keylessInject.getBody()).isNotNull();
        assertThat(keylessInject.getBody().get("created").asInt()).isEqualTo(2);
        assertThat(keylessInject.getBody().get("failed").asInt()).isZero();

        // 等待全部 12 条到达终态，且异步最终失败通知完成记录
        awaitUntil(() -> {
            JsonNode stats = getStats();
            return stats.get("success").asLong() == 10L
                    && stats.get("failed").asLong() == 2L
                    && stats.get("notifiedTerminalFailures").get("totalCount").asLong() >= 2L;
        }, 25_000L, "等待全部任务进入终态并完成最终失败异步通知");

        JsonNode stats = getStats();
        assertThat(stats.get("success").asLong()).isEqualTo(10L);
        assertThat(stats.get("failed").asLong()).isEqualTo(2L);
        assertThat(stats.get("ledgerCount").asLong()).isEqualTo(10L);
        assertThat(stats.get("dueBacklogCount").asLong()).isZero();
        assertThat(stats.get("total").asLong()).isEqualTo(12L);
        assertThat(stats.get("dbDialect").asText()).isEqualTo(expectedDialect());
        assertThat(stats.get("redisEnabled").asBoolean()).isFalse();

        JsonNode notified = stats.get("notifiedTerminalFailures");
        assertThat(notified.get("totalCount").asLong()).isGreaterThanOrEqualTo(2L);
        assertThat(notified.get("droppedCount").asLong()).isZero();
        JsonNode recentEvents = notified.get("recentEvents");
        assertThat(recentEvents.isArray()).isTrue();
        assertThat(recentEvents.size()).isGreaterThanOrEqualTo(2);
        String recentJson = recentEvents.toString();
        // 确保通知摘要不含业务载荷、业务键或 claimToken
        assertThat(recentJson)
                .doesNotContain("e2e-keyed")
                .doesNotContain("e2e-keyless")
                .doesNotContain("businessKey")
                .doesNotContain("payload")
                .doesNotContain("claimToken");

        // 校验 Prometheus 端点包含全部关键 DeferX 与靶场指标
        ResponseEntity<String> promResp = restTemplate.getForEntity("/actuator/prometheus", String.class);
        assertThat(promResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        String promBody = promResp.getBody();
        assertThat(promBody)
                .isNotNull()
                .contains("deferx_worker_discovery_total")
                .contains("deferx_worker_claim_total")
                .contains("deferx_task_success_total")
                .contains("deferx_task_scheduled_to_finished_seconds")
                .contains("deferx_task_terminal_failed_total")
                .contains("bench_terminal_failure_notified_total");

        // 复位靶场并验证表与内存统计均清空
        ResponseEntity<JsonNode> resetResp = restTemplate.exchange(
                "/api/bench/reset",
                HttpMethod.DELETE,
                HttpEntity.EMPTY,
                JsonNode.class
        );
        assertThat(resetResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode afterReset = getStats();
        assertThat(afterReset.get("total").asLong()).isZero();
        assertThat(afterReset.get("ledgerCount").asLong()).isZero();
        assertThat(afterReset.get("dueBacklogCount").asLong()).isZero();
        assertThat(afterReset.get("notifiedTerminalFailures").get("totalCount").asLong()).isZero();
    }

    private JsonNode getStats() {
        ResponseEntity<JsonNode> resp = restTemplate.getForEntity("/api/bench/stats", JsonNode.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(resp.getBody()).isNotNull();
        return resp.getBody();
    }

    private static HttpEntity<Map<String, Object>> jsonEntity(Map<String, Object> body) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        return new HttpEntity<>(body, headers);
    }

    private static void awaitUntil(BooleanSupplier condition, long timeoutMs, String desc) throws InterruptedException {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100L);
        }
        fail("等待超时 (" + timeoutMs + "ms): " + desc);
    }
}
