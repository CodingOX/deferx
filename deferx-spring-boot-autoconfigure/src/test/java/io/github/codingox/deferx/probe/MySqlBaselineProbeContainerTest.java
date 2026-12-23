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
import org.testcontainers.containers.MySQLContainer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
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
 * MySQL 5.7.44 / InnoDB 基础探针（仅验证环境、权威 DDL 与双副本夹具，不计 Worker/V1 验收）。
 *
 * @author CodingOX
 * @since 2026-12-23
 */
@Tag("container")
@Timeout(60)
class MySqlBaselineProbeContainerTest {

    private static final List<String> EXPECTED_COLUMNS = List.of(
            "id", "event_type", "business_key", "active_key", "payload", "remark",
            "status", "scheduled_at", "execute_at", "attempts", "max_attempts",
            "claim_token", "claimed_at", "lease_until", "execution_deadline",
            "last_error", "created_at", "updated_at", "finished_at"
    );

    private static final String INSERT_SQL = """
            INSERT INTO deferx_task (
                id, event_type, business_key, active_key, payload, remark,
                `status`, scheduled_at, execute_at, attempts, max_attempts,
                claim_token, claimed_at, lease_until, execution_deadline,
                last_error, created_at, updated_at, finished_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
            """;

    private static MySQLContainer<?> container;
    private static Path authoritativeDdlPath;
    private static BaselineDatabaseContainers.DatabaseMetadataSnapshot metadata;
    private static JdbcTemplate jdbcTemplate;

    @BeforeAll
    @Timeout(240)
    static void startContainerAndLoadAuthoritativeDdl() throws SQLException {
        authoritativeDdlPath = AuthoritativeDdlLoader.resolveMySqlDdlPath();
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(),
                container.getUsername(),
                container.getPassword()
        );
        dataSource.setDriverClassName(container.getDriverClassName());
        jdbcTemplate = new JdbcTemplate(dataSource);

        try (Connection connection = dataSource.getConnection()) {
            metadata = BaselineDatabaseContainers.inspect(container, connection, "SELECT VERSION()");
            AuthoritativeDdlLoader.execute(connection, authoritativeDdlPath);
        }

        System.out.println(metadata.formatForLog("MySQL", authoritativeDdlPath.toString()));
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
    void shouldMatchMySql57BaselineAndUtcTimestampSupport() {
        assertThat(metadata.serverVersion()).startsWith("5.7.44");
        assertThat(metadata.driverName()).isNotBlank();
        assertThat(metadata.driverVersion()).isNotBlank();
        assertThat(metadata.platform()).isEqualTo("linux/amd64");
        assertThat(metadata.repoDigests()).isNotEmpty();

        String charsetServer = jdbcTemplate.queryForObject("SELECT @@character_set_server", String.class);
        String sqlMode = jdbcTemplate.queryForObject("SELECT @@sql_mode", String.class);
        String sessionTimeZone = jdbcTemplate.queryForObject("SELECT @@session.time_zone", String.class);
        Timestamp utcNow = jdbcTemplate.queryForObject("SELECT UTC_TIMESTAMP(3)", Timestamp.class);
        String engine = jdbcTemplate.queryForObject(
                "SELECT ENGINE FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'deferx_task'",
                String.class);

        assertThat(sessionTimeZone).isEqualTo("+00:00");
        assertThat(utcNow).isNotNull();
        Instant utcInstant = utcNow.toInstant();

        System.out.printf(
                "[MySQL 运行参数] charset_server=%s | sql_mode=%s | session_time_zone=%s | engine=%s | utc_timestamp=%s%n",
                charsetServer, sqlMode, sessionTimeZone, engine, utcInstant
        );

        assertThat(charsetServer).isEqualToIgnoringCase("utf8mb4");
        assertThat(sqlMode).contains("STRICT_TRANS_TABLES");
        assertThat(engine).isEqualToIgnoringCase("InnoDB");
        assertThat(Duration.between(utcInstant, Instant.now()).abs()).isLessThan(Duration.ofMinutes(2));
    }

    @Test
    void shouldMatchAuthoritativeSchemaColumnsAndIndexes() {
        List<String> actualColumns = jdbcTemplate.queryForList(
                """
                SELECT COLUMN_NAME
                FROM information_schema.columns
                WHERE table_schema = DATABASE() AND table_name = 'deferx_task'
                ORDER BY ORDINAL_POSITION
                """,
                String.class
        );
        assertThat(actualColumns).containsExactlyElementsOf(EXPECTED_COLUMNS);

        Map<String, IndexDef> indexes = loadIndexes();
        assertThat(indexes).containsKeys(
                "PRIMARY",
                "uk_deferx_task_active",
                "idx_deferx_task_execute",
                "idx_deferx_task_lease",
                "idx_deferx_task_finished"
        );
        assertThat(indexes.get("PRIMARY")).isEqualTo(new IndexDef(true, List.of("id")));
        assertThat(indexes.get("uk_deferx_task_active"))
                .isEqualTo(new IndexDef(true, List.of("event_type", "active_key")));
        assertThat(indexes.get("idx_deferx_task_execute"))
                .isEqualTo(new IndexDef(false, List.of("status", "execute_at", "id")));
        assertThat(indexes.get("idx_deferx_task_lease"))
                .isEqualTo(new IndexDef(false, List.of("status", "lease_until", "id")));
        assertThat(indexes.get("idx_deferx_task_finished"))
                .isEqualTo(new IndexDef(false, List.of("status", "finished_at", "id")));
    }

    @Test
    void shouldIsolateUncommittedRowsAndExposeCommittedRowsAcrossTwoConnections() throws Exception {
        UUID committedTaskId = UUID.randomUUID();
        byte[] committedIdBytes = uuidToBytes(committedTaskId);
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
                insertMinimalRow(connA, committedIdBytes, eventType, businessKey, activeKey, payload, now);
                insertedNotCommitted.countDown();
                DualReplicaTestHarness.awaitLatch(allowCommit, Duration.ofSeconds(10), "等待释放提交栅栏");
                connA.commit();
                return null;
            });

            try {
                DualReplicaTestHarness.awaitLatch(insertedNotCommitted, Duration.ofSeconds(10), "等待事务 A 插入");
                assertThat(countById(connB, committedIdBytes)).isZero();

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

            assertThat(countById(connB, committedIdBytes)).isEqualTo(1);
            assertCommittedRowFields(connB, committedIdBytes, eventType, businessKey, activeKey, payload, now);

            // 验证事务回滚对独立连接不可见
            UUID rollbackTaskId = UUID.randomUUID();
            byte[] rollbackIdBytes = uuidToBytes(rollbackTaskId);
            String rollbackKey = "order-rollback-1";
            insertMinimalRow(connA, rollbackIdBytes, eventType, rollbackKey,
                    rollbackKey.getBytes(StandardCharsets.UTF_8), "{\"orderId\":\"order-rollback-1\"}", now);
            assertThat(countById(connA, rollbackIdBytes)).isEqualTo(1);
            assertThat(countById(connB, rollbackIdBytes)).isZero();
            connA.rollback();
            assertThat(countById(connB, rollbackIdBytes)).isZero();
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
            byte[] committedId = uuidToBytes(UUID.randomUUID());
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

            byte[] rollbackId = uuidToBytes(UUID.randomUUID());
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

    private Map<String, IndexDef> loadIndexes() {
        Map<String, List<String>> colsByIndex = new LinkedHashMap<>();
        Map<String, Boolean> uniqueByIndex = new LinkedHashMap<>();
        jdbcTemplate.query(
                """
                SELECT INDEX_NAME, NON_UNIQUE, COLUMN_NAME
                FROM information_schema.statistics
                WHERE table_schema = DATABASE() AND table_name = 'deferx_task'
                ORDER BY INDEX_NAME, SEQ_IN_INDEX
                """,
                rs -> {
                    String name = rs.getString("INDEX_NAME");
                    boolean unique = rs.getInt("NON_UNIQUE") == 0;
                    String column = rs.getString("COLUMN_NAME");
                    uniqueByIndex.putIfAbsent(name, unique);
                    colsByIndex.computeIfAbsent(name, k -> new ArrayList<>()).add(column);
                }
        );

        Map<String, IndexDef> result = new LinkedHashMap<>();
        colsByIndex.forEach((name, cols) -> result.put(name, new IndexDef(uniqueByIndex.get(name), cols)));
        return result;
    }

    private Connection openConnection() throws SQLException {
        return java.sql.DriverManager.getConnection(
                container.getJdbcUrl(),
                container.getUsername(),
                container.getPassword()
        );
    }

    private static void insertMinimalRow(
            Connection connection,
            byte[] idBytes,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            Instant now) throws SQLException {
        Timestamp ts = Timestamp.from(now);
        try (PreparedStatement ps = connection.prepareStatement(INSERT_SQL)) {
            ps.setBytes(1, idBytes);
            ps.setBytes(2, eventType);
            ps.setString(3, businessKey);
            ps.setBytes(4, activeKey);
            ps.setString(5, payload);
            ps.setString(6, "probe");
            ps.setShort(7, (short) 0);
            ps.setTimestamp(8, ts);
            ps.setTimestamp(9, ts);
            ps.setInt(10, 0);
            ps.setInt(11, 5);
            ps.setTimestamp(12, ts);
            ps.setTimestamp(13, ts);
            ps.executeUpdate();
        }
    }

    private static void insertWithJdbcTemplate(
            JdbcTemplate template,
            byte[] idBytes,
            byte[] eventType,
            String businessKey,
            byte[] activeKey,
            String payload,
            Instant now) {
        Timestamp ts = Timestamp.from(now);
        template.update(
                INSERT_SQL,
                idBytes, eventType, businessKey, activeKey, payload, "probe",
                (short) 0, ts, ts, 0, 5, ts, ts
        );
    }

    private static int countById(Connection connection, byte[] idBytes) throws SQLException {
        try (PreparedStatement ps = connection.prepareStatement("SELECT COUNT(*) FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, idBytes);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getInt(1);
            }
        }
    }

    private static int countById(JdbcTemplate template, byte[] idBytes) {
        Integer count = template.queryForObject("SELECT COUNT(*) FROM deferx_task WHERE id = ?", Integer.class, (Object) idBytes);
        return count != null ? count : 0;
    }

    private static void assertCommittedRowFields(
            Connection connection,
            byte[] idBytes,
            byte[] expectedEventType,
            String expectedBusinessKey,
            byte[] expectedActiveKey,
            String expectedPayload,
            Instant expectedTime) throws SQLException {
        String expectedScheduledAtRaw = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'000'")
                .withZone(ZoneOffset.UTC)
                .format(expectedTime);
        try (PreparedStatement ps = connection.prepareStatement(
                "SELECT event_type, business_key, active_key, payload, `status`, attempts, max_attempts, scheduled_at, DATE_FORMAT(scheduled_at, '%Y-%m-%dT%H:%i:%s.%f') AS scheduled_at_raw, finished_at FROM deferx_task WHERE id = ?")) {
            ps.setBytes(1, idBytes);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).isTrue();
                assertThat(rs.getBytes("event_type")).isEqualTo(expectedEventType);
                assertThat(rs.getString("business_key")).isEqualTo(expectedBusinessKey);
                assertThat(rs.getBytes("active_key")).isEqualTo(expectedActiveKey);
                assertThat(rs.getString("payload")).isEqualTo(expectedPayload);
                assertThat(rs.getShort("status")).isZero();
                assertThat(rs.getInt("attempts")).isZero();
                assertThat(rs.getInt("max_attempts")).isEqualTo(5);
                assertThat(rs.getTimestamp("scheduled_at").toInstant()).isEqualTo(expectedTime);
                // 直接核验服务端原始 UTC 字面量，避免同连接 JDBC 时区转换相互抵消
                assertThat(rs.getString("scheduled_at_raw")).isEqualTo(expectedScheduledAtRaw);
                assertThat(rs.getTimestamp("finished_at")).isNull();
            }
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buffer = ByteBuffer.allocate(16);
        buffer.putLong(uuid.getMostSignificantBits());
        buffer.putLong(uuid.getLeastSignificantBits());
        return buffer.array();
    }

    private record IndexDef(boolean unique, List<String> columns) {
    }
}
