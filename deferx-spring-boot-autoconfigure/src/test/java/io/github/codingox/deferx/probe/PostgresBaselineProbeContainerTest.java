package io.github.codingox.deferx.probe;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * PostgreSQL 15 基础探针（仅验证环境、权威 DDL 与双副本夹具，不计 Worker/V1 验收）。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class PostgresBaselineProbeContainerTest {

    private static final List<String> EXPECTED_COLUMNS = List.of(
            "id", "event_type", "business_key", "active_key", "payload", "remark",
            "status", "scheduled_at", "execute_at", "attempts", "max_attempts",
            "claim_token", "claimed_at", "lease_until", "execution_deadline",
            "last_error", "created_at", "updated_at", "finished_at"
    );

    private static final String INSERT_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                status, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    private static PostgreSQLContainer<?> container;
    private static Path authoritativeDdlPath;
    private static BaselineDatabaseContainers.DatabaseMetadataSnapshot metadata;
    private static JdbcTemplate jdbcTemplate;

    @BeforeAll
    @Timeout(180)
    static void startContainerAndLoadAuthoritativeDdl() throws SQLException {
        authoritativeDdlPath = AuthoritativeDdlLoader.resolvePostgresDdlPath();
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();

        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(),
                container.getUsername(),
                container.getPassword()
        );
        dataSource.setDriverClassName(container.getDriverClassName());
        jdbcTemplate = new JdbcTemplate(dataSource);

        try (Connection connection = dataSource.getConnection()) {
            metadata = BaselineDatabaseContainers.inspect(container, connection, "SELECT version()");
            AuthoritativeDdlLoader.execute(connection, authoritativeDdlPath);
        }

        System.out.println(metadata.formatForLog("PostgreSQL", authoritativeDdlPath.toString()));
    }

    @AfterAll
    static void stopContainer() {
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void truncateTable() {
        jdbcTemplate.execute("TRUNCATE TABLE deferx_task");
    }

    @Test
    void shouldMatchPostgres15BaselineAndDbClockSupport() {
        assertThat(metadata.serverVersion()).contains("PostgreSQL 15.");
        assertThat(metadata.driverName()).isNotBlank();
        assertThat(metadata.driverVersion()).isNotBlank();
        assertThat(metadata.platform()).isIn(List.of("linux/amd64", "linux/arm64"));
        assertThat(metadata.repoDigests()).isNotEmpty();

        String serverEncoding = jdbcTemplate.queryForObject("SHOW server_encoding", String.class);
        OffsetDateTime dbNow = jdbcTemplate.queryForObject(
                "SELECT date_trunc('milliseconds', clock_timestamp())", OffsetDateTime.class);

        assertThat(dbNow).isNotNull();
        Instant dbInstant = dbNow.toInstant();

        System.out.printf(
                "[PostgreSQL 运行参数] server_encoding=%s | db_clock_ms=%s%n",
                serverEncoding, dbInstant
        );

        assertThat(serverEncoding).isEqualTo("UTF8");
        assertThat(Duration.between(dbInstant, Instant.now()).abs()).isLessThan(Duration.ofMinutes(2));
    }

    @Test
    void shouldMatchAuthoritativeSchemaColumnsConstraintsAndIndexes() {
        List<String> actualColumns = jdbcTemplate.queryForList(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = current_schema() AND table_name = 'deferx_task'
                ORDER BY ordinal_position
                """,
                String.class
        );
        assertThat(actualColumns).containsExactlyElementsOf(EXPECTED_COLUMNS);

        // 核验主键、唯一约束与 3 个命名 CHECK 约束
        Map<String, String> constraintTypes = new LinkedHashMap<>();
        jdbcTemplate.query(
                """
                SELECT c.conname, c.contype
                FROM pg_constraint c
                JOIN pg_class t ON t.oid = c.conrelid
                JOIN pg_namespace n ON n.oid = t.relnamespace
                WHERE n.nspname = current_schema() AND t.relname = 'deferx_task'
                ORDER BY c.conname
                """,
                rs -> {
                    constraintTypes.put(rs.getString("conname"), rs.getString("contype"));
                }
        );

        assertThat(constraintTypes).containsValue("p");
        assertThat(constraintTypes.get("uk_deferx_task_active")).isEqualTo("u");
        assertThat(constraintTypes.get("ck_deferx_task_attempts")).isEqualTo("c");
        assertThat(constraintTypes.get("ck_deferx_task_active")).isEqualTo("c");
        assertThat(constraintTypes.get("ck_deferx_task_lease")).isEqualTo("c");

        // 核验唯一索引与 3 个普通二级索引及其列顺序
        Map<String, String> indexDefs = new LinkedHashMap<>();
        jdbcTemplate.query(
                """
                SELECT indexname, indexdef
                FROM pg_indexes
                WHERE schemaname = current_schema() AND tablename = 'deferx_task'
                ORDER BY indexname
                """,
                rs -> {
                    indexDefs.put(rs.getString("indexname"), rs.getString("indexdef"));
                }
        );

        assertThat(indexDefs).containsKeys(
                "uk_deferx_task_active",
                "idx_deferx_task_execute",
                "idx_deferx_task_lease",
                "idx_deferx_task_finished"
        );
        assertThat(indexDefs.get("uk_deferx_task_active"))
                .contains("UNIQUE INDEX")
                .contains("(event_type, active_key)");
        assertThat(indexDefs.get("idx_deferx_task_execute"))
                .contains("(status, execute_at, id)");
        assertThat(indexDefs.get("idx_deferx_task_lease"))
                .contains("(status, lease_until, id)");
        assertThat(indexDefs.get("idx_deferx_task_finished"))
                .contains("(status, finished_at, id)");
    }

    @Test
    void shouldIsolateUncommittedRowsAndExposeCommittedRowsAcrossTwoConnections() throws Exception {
        UUID committedTaskId = UUID.randomUUID();
        byte[] eventType = "order.timeout".getBytes(StandardCharsets.UTF_8);
        String businessKey = "order-commit-1";
        byte[] activeKey = businessKey.getBytes(StandardCharsets.UTF_8);
        String payload = "{\"orderId\":\"order-commit-1\"}";
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        CountDownLatch insertedNotCommitted = new CountDownLatch(1);
        CountDownLatch allowCommit = new CountDownLatch(1);

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Connection connA = openConnection(); Connection connB = openConnection()) {
            connA.setAutoCommit(false);

            Future<?> writer = executor.submit(() -> {
                insertMinimalRow(connA, committedTaskId, eventType, businessKey, activeKey, payload, now);
                insertedNotCommitted.countDown();
                DualReplicaTestHarness.awaitLatch(allowCommit, Duration.ofSeconds(10), "等待释放提交栅栏");
                connA.commit();
                return null;
            });

            try {
                DualReplicaTestHarness.awaitLatch(insertedNotCommitted, Duration.ofSeconds(10), "等待事务 A 插入");
                assertThat(countById(connB, committedTaskId)).isZero();

                allowCommit.countDown();
                writer.get(10, TimeUnit.SECONDS);
            } finally {
                // 任何断言失败时先释放栅栏并回收 writer，避免关闭连接时写线程仍在阻塞
                allowCommit.countDown();
                if (!writer.isDone()) {
                    writer.cancel(true);
                }
                executor.shutdownNow();
                executor.awaitTermination(5, TimeUnit.SECONDS);
            }

            assertThat(countById(connB, committedTaskId)).isEqualTo(1);
            assertCommittedRowFields(connB, committedTaskId, eventType, businessKey, activeKey, payload, now);

            // 验证事务回滚对独立连接不可见
            UUID rollbackTaskId = UUID.randomUUID();
            String rollbackKey = "order-rollback-1";
            insertMinimalRow(connA, rollbackTaskId, eventType, rollbackKey,
                    rollbackKey.getBytes(StandardCharsets.UTF_8), "{\"orderId\":\"order-rollback-1\"}", now);
            assertThat(countById(connA, rollbackTaskId)).isEqualTo(1);
            assertThat(countById(connB, rollbackTaskId)).isZero();
            connA.rollback();
            assertThat(countById(connB, rollbackTaskId)).isZero();
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void shouldSupportIndependentDualReplicaHarnessLifecycleAndVisibility() {
        try (DualReplicaTestHarness harness = new DualReplicaTestHarness(
                container.getJdbcUrl(),
                container.getUsername(),
                container.getPassword(),
                container.getDriverClassName()
        )) {
            DualReplicaTestHarness.ReplicaHandle replicaA = harness.startReplicaA();
            DualReplicaTestHarness.ReplicaHandle replicaB = harness.startReplicaB();

            assertThat(replicaA.dataSource()).isNotSameAs(replicaB.dataSource());
            assertThat(replicaA.dataSource()).isNotSameAs(harness.getObserverDataSource());
            assertThat(replicaA.dataSource().getPoolName()).isNotEqualTo(replicaB.dataSource().getPoolName());
            assertThat(replicaA.dataSource().getPoolName()).isNotEqualTo(harness.getObserverDataSource().getPoolName());

            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            UUID committedId = UUID.randomUUID();
            byte[] eventType = "probe.dual".getBytes(StandardCharsets.UTF_8);
            String committedKey = "dual-commit-1";

            TransactionTemplate txA = replicaA.transactionTemplate();
            txA.executeWithoutResult(status -> {
                insertWithJdbcTemplate(replicaA.jdbcTemplate(), committedId, eventType, committedKey,
                        committedKey.getBytes(StandardCharsets.UTF_8), "{\"ok\":true}", now);
                harness.getObservationLog().record("replica-a", "inserted-uncommitted", committedKey);
            });
            harness.getObservationLog().record("replica-a", "committed", committedKey);

            assertThat(countById(replicaB.jdbcTemplate(), committedId)).isEqualTo(1);
            assertThat(countById(harness.getObserverJdbcTemplate(), committedId)).isEqualTo(1);
            harness.getObservationLog().record("replica-b", "observed-committed", committedKey);

            UUID rollbackId = UUID.randomUUID();
            String rollbackKey = "dual-rollback-1";
            txA.executeWithoutResult(status -> {
                insertWithJdbcTemplate(replicaA.jdbcTemplate(), rollbackId, eventType, rollbackKey,
                        rollbackKey.getBytes(StandardCharsets.UTF_8), "{\"ok\":false}", now);
                status.setRollbackOnly();
            });
            harness.getObservationLog().record("replica-a", "rolled-back", rollbackKey);

            assertThat(countById(replicaB.jdbcTemplate(), rollbackId)).isZero();
            assertThat(countById(harness.getObserverJdbcTemplate(), rollbackId)).isZero();

            // 独立关停 replica-a，不应影响 replica-b 与观测连接池
            harness.stopReplicaA();
            assertThat(replicaA.isActive()).isFalse();
            assertThat(replicaA.dataSource().isClosed()).isTrue();
            assertThat(replicaB.isActive()).isTrue();
            assertThat(countById(replicaB.jdbcTemplate(), committedId)).isEqualTo(1);
            assertThat(countById(harness.getObserverJdbcTemplate(), committedId)).isEqualTo(1);
            harness.getObservationLog().record("replica-b", "queried-after-replica-a-stop", committedKey);

            List<DualReplicaTestHarness.ObservationEvent> events = harness.getObservationLog().snapshot();
            assertThat(events).hasSizeGreaterThanOrEqualTo(8);
            for (int i = 1; i < events.size(); i++) {
                assertThat(events.get(i).sequence()).isGreaterThan(events.get(i - 1).sequence());
                assertThat(events.get(i).elapsedNanos()).isGreaterThanOrEqualTo(events.get(i - 1).elapsedNanos());
            }
        }
    }

    private Connection openConnection() throws SQLException {
        return DriverManager.getConnection(
                container.getJdbcUrl(),
                container.getUsername(),
                container.getPassword()
        );
    }

    private static void insertMinimalRow(
            Connection connection,
            UUID id,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            Instant now) throws SQLException {
        OffsetDateTime utc = OffsetDateTime.ofInstant(now, ZoneOffset.UTC);
        try (PreparedStatement ps = connection.prepareStatement(INSERT_SQL)) {
            ps.setObject(1, id);
            ps.setBytes(2, eventType);
            ps.setString(3, businessKey);
            ps.setBytes(4, activeKey);
            ps.setString(5, payload);
            ps.setString(6, "probe");
            ps.setShort(7, (short) 0);
            ps.setObject(8, utc);
            ps.setObject(9, utc);
            ps.setInt(10, 0);
            ps.setInt(11, 5);
            ps.setObject(12, utc);
            ps.setObject(13, utc);
            ps.executeUpdate();
        }
    }

    private static void insertWithJdbcTemplate(
            JdbcTemplate template,
            UUID id,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            Instant now) {
        OffsetDateTime utc = OffsetDateTime.ofInstant(now, ZoneOffset.UTC);
        template.update(
                INSERT_SQL,
                id, eventType, businessKey, activeKey, payload, "probe",
                (short) 0, utc, utc, 0, 5, utc, utc
        );
    }

    private static int countById(Connection connection, UUID id) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT COUNT(*) FROM deferx_task WHERE id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static int countById(JdbcTemplate template, UUID id) {
        Integer count = template.queryForObject("SELECT COUNT(*) FROM deferx_task WHERE id = ?", Integer.class, id);
        return count != null ? count : 0;
    }

    private static void assertCommittedRowFields(
            Connection connection,
            UUID id,
            byte[] expectedEventType,
            String expectedBusinessKey,
            byte[] expectedActiveKey,
            String expectedPayload,
            Instant expectedTime) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement(
                "SELECT event_type, business_key, active_key, payload, status, attempts, max_attempts, scheduled_at, finished_at FROM deferx_task WHERE id = ?")) {
            ps.setObject(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBytes("event_type")).isEqualTo(expectedEventType);
                assertThat(rs.getString("business_key")).isEqualTo(expectedBusinessKey);
                assertThat(rs.getBytes("active_key")).isEqualTo(expectedActiveKey);
                assertThat(rs.getString("payload")).isEqualTo(expectedPayload);
                assertThat(rs.getShort("status")).isZero();
                assertThat(rs.getInt("attempts")).isZero();
                assertThat(rs.getInt("max_attempts")).isEqualTo(5);
                assertThat(rs.getObject("scheduled_at", OffsetDateTime.class).toInstant()).isEqualTo(expectedTime);
                assertThat(rs.getObject("finished_at")).isNull();
            }
        }
    }
}
