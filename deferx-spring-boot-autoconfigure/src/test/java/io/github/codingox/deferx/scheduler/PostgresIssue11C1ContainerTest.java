package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.DeferXKey;
import io.github.codingox.deferx.DeferXListener;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.DeferXType;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.probe.AuthoritativeDdlLoader;
import io.github.codingox.deferx.probe.BaselineDatabaseContainers;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration;
import org.springframework.boot.autoconfigure.data.redis.RedisRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.JdbcTemplateAutoConfiguration;
import org.springframework.boot.autoconfigure.sql.init.SqlInitializationAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * C1 消费端复核：PostgreSQL 15.20 纯 DB 路径下，匹配键进入监听并写 SUCCESS；错键不得进入监听；
 * 活跃期内同键去重 / 按键定位；缺可选字段的旧 JSON 仍可被新类型消费。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class PostgresIssue11C1ContainerTest {

    private static final short STATUS_PROCESSING = 1;
    private static final short STATUS_SUCCESS = 2;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);
    private static final Duration QUIET_WINDOW = Duration.ofSeconds(2);

    private static PostgreSQLContainer<?> container;
    private static DriverManagerDataSource dataSource;
    private static ConfigurableApplicationContext context;
    private static DeferXScheduler deferX;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newPostgresContainer();
        container.start();

        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT version()");
            System.out.println(snap.formatForLog("PG-Issue11-C1", AuthoritativeDdlLoader.POSTGRES_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolvePostgresDdlPath());
        }

        DbHolder.dataSource = dataSource;
        SpringApplication app = new SpringApplication(PostgresIssue11C1DemoApp.class);
        app.setWebApplicationType(WebApplicationType.NONE);
        context = app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=true",
                "--deferx.worker.scan-interval=200ms"
        );
        deferX = context.getBean(DeferXScheduler.class);
    }

    @AfterAll
    static void tearDown() {
        if (context != null) {
            context.close();
        }
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        ListenerProbe.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @Test
    void shouldEnterListenerAndWriteSuccessWhenDecodedKeyMatchesPersistedBusinessKey()
            throws SQLException, InterruptedException {
        ScheduleResult result = deferX.schedule(
                new KeyedEvent(10001L), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(result).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) result).taskId();

        assertThat(ListenerProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                .as("匹配键任务必须进入监听")
                .isTrue();
        awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);

        try (Connection observer = openIndependentConnection()) {
            TaskRow row = readTask(observer, taskId);
            assertThat(row.status()).isEqualTo(STATUS_SUCCESS);
            assertThat(row.attempts()).isEqualTo(1);
            assertThat(row.businessKey()).isEqualTo("10001");
        }
        assertThat(ListenerProbe.calls.get()).isEqualTo(1);
        assertThat(ListenerProbe.lastEvent).isNotNull();
        assertThat(ListenerProbe.lastEvent.orderId()).isEqualTo(10001L);
    }

    @Test
    void shouldFindByKeyAndRejectDuplicateWhileMatchingTaskIsStillActive()
            throws SQLException, InterruptedException {
        ListenerProbe.armHold();
        ScheduleResult first = deferX.schedule(
                new KeyedEvent(10001L, "v2"), Instant.parse("2020-01-01T00:00:00Z"));
        assertThat(first).isInstanceOf(ScheduleResult.Created.class);
        UUID taskId = ((ScheduleResult.Created) first).taskId();

        assertThat(ListenerProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                .as("匹配键任务必须进入监听后再核对接缝")
                .isTrue();

        DeferXSnapshot byKey = deferX.find(KeyedEvent.class, 10001L).orElseThrow();
        assertThat(byKey.taskId()).isEqualTo(taskId);
        assertThat(deferX.schedule(
                new KeyedEvent(10001L, "v2-dup"), Instant.parse("2020-01-01T00:00:00Z")))
                .isInstanceOf(ScheduleResult.AlreadyExists.class);
        assertThat(ListenerProbe.lastEvent).isNotNull();
        assertThat(ListenerProbe.lastEvent.orderId()).isEqualTo(10001L);
        assertThat(ListenerProbe.lastEvent.note()).isEqualTo("v2");

        ListenerProbe.releaseHold();
        awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);
        assertThat(ListenerProbe.calls.get()).isEqualTo(1);
    }

    @Test
    void shouldConsumeOldPayloadMissingOptionalFieldAndWriteSuccess()
            throws SQLException, InterruptedException {
        UUID taskId = UUID.randomUUID();
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insertTask = arrange.prepareStatement("""
                     INSERT INTO deferx_task (
                         id, event_type, business_key, active_key, payload, remark,
                         status, scheduled_at, execute_at, attempts, max_attempts,
                         claim_token, claimed_at, lease_until, execution_deadline,
                         last_error, created_at, updated_at, finished_at
                     ) VALUES (?, ?, ?, ?, ?, NULL, 0, ?, ?, 0, 5,
                               NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
                     """)) {
            java.time.OffsetDateTime past = java.time.OffsetDateTime.parse("2020-01-01T00:00:00Z");
            insertTask.setObject(1, taskId);
            insertTask.setBytes(2, "C1_KEYED".getBytes(StandardCharsets.UTF_8));
            insertTask.setString(3, "10001");
            insertTask.setBytes(4, "10001".getBytes(StandardCharsets.UTF_8));
            insertTask.setString(5, "{\"orderId\":10001}");
            insertTask.setObject(6, past);
            insertTask.setObject(7, past);
            insertTask.setObject(8, past);
            insertTask.setObject(9, past);
            insertTask.executeUpdate();
        }

        assertThat(ListenerProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                .as("缺可选字段的旧 JSON 必须仍能进入新监听")
                .isTrue();
        awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);
        assertThat(ListenerProbe.lastEvent).isNotNull();
        assertThat(ListenerProbe.lastEvent.orderId()).isEqualTo(10001L);
        assertThat(ListenerProbe.lastEvent.note()).isNull();
        assertThat(ListenerProbe.calls.get()).isEqualTo(1);
    }

    @Test
    void shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey()
            throws SQLException, InterruptedException {
        UUID taskId = UUID.randomUUID();
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insertTask = arrange.prepareStatement("""
                     INSERT INTO deferx_task (
                         id, event_type, business_key, active_key, payload, remark,
                         status, scheduled_at, execute_at, attempts, max_attempts,
                         claim_token, claimed_at, lease_until, execution_deadline,
                         last_error, created_at, updated_at, finished_at
                     ) VALUES (?, ?, ?, ?, ?, NULL, 0, ?, ?, 0, 5,
                               NULL, NULL, NULL, NULL, NULL, ?, ?, NULL)
                     """)) {
            java.time.OffsetDateTime past = java.time.OffsetDateTime.parse("2020-01-01T00:00:00Z");
            insertTask.setObject(1, taskId);
            insertTask.setBytes(2, "C1_KEYED".getBytes(StandardCharsets.UTF_8));
            insertTask.setString(3, "10002");
            insertTask.setBytes(4, "10002".getBytes(StandardCharsets.UTF_8));
            insertTask.setString(5, "{\"orderId\":10001}");
            insertTask.setObject(6, past);
            insertTask.setObject(7, past);
            insertTask.setObject(8, past);
            insertTask.setObject(9, past);
            insertTask.executeUpdate();
        }

        boolean entered = ListenerProbe.entered.await(QUIET_WINDOW.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(entered)
                .as("JSON 键 10001 与任务行 business_key=10002 不一致时不得进入监听")
                .isFalse();
        assertThat(ListenerProbe.calls.get()).isZero();

        try (Connection observer = openIndependentConnection()) {
            TaskRow row = readTask(observer, taskId);
            assertThat(row.status())
                    .as("错键任务应已被领取，失败发生在交接而非发现")
                    .isEqualTo(STATUS_PROCESSING);
            assertThat(row.attempts()).isEqualTo(1);
            assertThat(row.businessKey()).isEqualTo("10002");
        }
    }

    private static void awaitStatus(UUID taskId, short expected, Duration timeout) throws SQLException {
        long deadline = System.nanoTime() + timeout.toNanos();
        TaskRow last = null;
        while (System.nanoTime() < deadline) {
            try (Connection observer = openIndependentConnection()) {
                last = readTask(observer, taskId);
            }
            if (last.status() == expected) {
                return;
            }
            CountDownLatch tick = new CountDownLatch(1);
            try {
                tick.await(50, TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new AssertionError("等待状态被中断", ex);
            }
        }
        throw new AssertionError("等待 status=" + expected + " 超时（" + timeout + "） last=" + last);
    }

    private static Connection openIndependentConnection() throws SQLException {
        return DriverManager.getConnection(container.getJdbcUrl(), container.getUsername(), container.getPassword());
    }

    private static TaskRow readTask(Connection conn, UUID taskId) throws SQLException {
        String sql = "SELECT status, attempts, business_key FROM deferx_task WHERE id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setObject(1, taskId);
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return new TaskRow(rs.getShort("status"), rs.getInt("attempts"), rs.getString("business_key"));
            }
        }
    }

    record TaskRow(short status, int attempts, String businessKey) {
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class ListenerProbe {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch hold = new CountDownLatch(0);
        static volatile KeyedEvent lastEvent;
        static final AtomicInteger calls = new AtomicInteger();

        static void reset() {
            entered = new CountDownLatch(1);
            hold = new CountDownLatch(0);
            lastEvent = null;
            calls.set(0);
        }

        static void armHold() {
            hold = new CountDownLatch(1);
        }

        static void releaseHold() {
            hold.countDown();
        }
    }

    @DeferXType("C1_KEYED")
    record KeyedEvent(@DeferXKey long orderId, String note) {
        KeyedEvent(long orderId) {
            this(orderId, null);
        }
    }

    public static class KeyedListener {
        @DeferXListener
        public void onEvent(KeyedEvent event) {
            ListenerProbe.lastEvent = event;
            ListenerProbe.calls.incrementAndGet();
            ListenerProbe.entered.countDown();
            try {
                ListenerProbe.hold.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class PostgresIssue11C1DemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        KeyedListener keyedListener() {
            return new KeyedListener();
        }
    }
}
