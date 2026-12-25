package io.github.codingox.deferx.scheduler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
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
import org.testcontainers.containers.MySQLContainer;

import javax.sql.DataSource;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * C1 事件兼容发布与消费端复核：MySQL 5.7.44 纯 DB 路径，
 * 覆盖自定义 {@code SNAKE_CASE} Web {@link ObjectMapper} 隔离、新旧版本双向读写与跨版本 {@code find}/去重、
 * 合法 {@code 0}/空串端到端消费、错键/缺键/{@code null}/标量类型漂移及增删 {@code @DeferXKey} 反例拒收。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
@Tag("container")
@Timeout(60)
class MySqlIssue11C1ContainerTest {

    private static final short STATUS_SUCCESS = 2;
    private static final short STATUS_FAILED = 4;
    private static final Duration LISTENER_WAIT = Duration.ofSeconds(15);
    private static final Instant PAST_DUE = Instant.parse("2020-01-01T00:00:00Z");

    private static MySQLContainer<?> container;
    private static DriverManagerDataSource dataSource;

    @BeforeAll
    @Timeout(240)
    static void startUp() throws SQLException {
        container = BaselineDatabaseContainers.newMySqlContainer();
        container.start();

        dataSource = new DriverManagerDataSource(
                container.getJdbcUrl(), container.getUsername(), container.getPassword());
        dataSource.setDriverClassName(container.getDriverClassName());

        try (Connection conn = dataSource.getConnection()) {
            BaselineDatabaseContainers.DatabaseMetadataSnapshot snap =
                    BaselineDatabaseContainers.inspect(container, conn, "SELECT VERSION()");
            System.out.println(snap.formatForLog("MySQL-Issue11-C1", AuthoritativeDdlLoader.MYSQL_DDL_RELATIVE_PATH));
            AuthoritativeDdlLoader.execute(conn, AuthoritativeDdlLoader.resolveMySqlDdlPath());
        }

        DbHolder.dataSource = dataSource;
    }

    @AfterAll
    static void tearDown() {
        if (container != null) {
            container.stop();
        }
    }

    @BeforeEach
    void cleanTables() throws SQLException {
        OldVersionProbe.reset();
        NewVersionProbe.reset();
        StringKeyProbe.reset();
        KeylessProbe.reset();
        try (Connection conn = openIndependentConnection(); Statement stmt = conn.createStatement()) {
            stmt.execute("TRUNCATE TABLE deferx_task");
        }
    }

    @Test
    void shouldEnterListenerAndWriteSuccessWhenDecodedKeyMatchesPersistedBusinessKey()
            throws SQLException, InterruptedException {
        try (ConfigurableApplicationContext ctx = startApp(NewVersionDemoApp.class, true)) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            ScheduleResult result = deferX.schedule(new KeyedEvent(10001L), PAST_DUE);
            assertThat(result).isInstanceOf(ScheduleResult.Created.class);
            UUID taskId = ((ScheduleResult.Created) result).taskId();

            assertThat(NewVersionProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("匹配键任务必须进入监听")
                    .isTrue();
            awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);

            try (Connection observer = openIndependentConnection()) {
                TaskRow row = readTask(observer, taskId);
                assertThat(row.status()).isEqualTo(STATUS_SUCCESS);
                assertThat(row.attempts()).isEqualTo(1);
                assertThat(row.businessKey()).isEqualTo("10001");
                assertThat(row.payload())
                        .contains("\"orderId\":10001")
                        .doesNotContain("order_id");
            }
            assertThat(NewVersionProbe.calls.get()).isEqualTo(1);
            assertThat(NewVersionProbe.lastEvent).isNotNull();
            assertThat(NewVersionProbe.lastEvent.orderId()).isEqualTo(10001L);
        }
    }

    @Test
    void shouldConsumeOldPayloadAndSupportCrossVersionFindAndDedup()
            throws SQLException, InterruptedException {
        UUID taskId;
        try (ConfigurableApplicationContext oldCtx = startApp(OldVersionDemoApp.class, false)) {
            DeferXScheduler oldDeferX = oldCtx.getBean(DeferXScheduler.class);
            ScheduleResult created = oldDeferX.schedule(new OldKeyedEvent(10001L), PAST_DUE);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            taskId = ((ScheduleResult.Created) created).taskId();
        }

        try (Connection observer = openIndependentConnection()) {
            TaskRow written = readTask(observer, taskId);
            assertThat(written.payload())
                    .contains("\"orderId\":10001")
                    .doesNotContain("\"note\"")
                    .doesNotContain("order_id");
        }

        NewVersionProbe.armHold();
        try (ConfigurableApplicationContext newCtx = startApp(NewVersionDemoApp.class, true)) {
            DeferXScheduler newDeferX = newCtx.getBean(DeferXScheduler.class);
            assertThat(NewVersionProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("缺可选字段的旧 JSON 必须仍能进入新监听")
                    .isTrue();

            DeferXSnapshot byKey = newDeferX.find(KeyedEvent.class, 10001L).orElseThrow();
            assertThat(byKey.taskId()).isEqualTo(taskId);
            assertThat(newDeferX.schedule(new KeyedEvent(10001L, "v2-dup"), PAST_DUE))
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
            assertThat(NewVersionProbe.lastEvent).isNotNull();
            assertThat(NewVersionProbe.lastEvent.orderId()).isEqualTo(10001L);
            assertThat(NewVersionProbe.lastEvent.note()).isNull();

            NewVersionProbe.releaseHold();
            awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);
            try (Connection observer = openIndependentConnection()) {
                TaskRow row = readTask(observer, taskId);
                assertThat(row.attempts()).isEqualTo(1);
                assertThat(row.businessKey()).isEqualTo("10001");
            }
            assertThat(NewVersionProbe.calls.get()).isEqualTo(1);
        } finally {
            NewVersionProbe.releaseHold();
        }
    }

    @Test
    void shouldConsumeNewPayloadWithOldConsumerAndSupportCrossVersionFindAndDedup()
            throws SQLException, InterruptedException {
        UUID taskId;
        try (ConfigurableApplicationContext newCtx = startApp(NewVersionDemoApp.class, false)) {
            DeferXScheduler newDeferX = newCtx.getBean(DeferXScheduler.class);
            ScheduleResult created = newDeferX.schedule(new KeyedEvent(20001L, "app"), PAST_DUE);
            assertThat(created).isInstanceOf(ScheduleResult.Created.class);
            taskId = ((ScheduleResult.Created) created).taskId();
        }

        try (Connection observer = openIndependentConnection()) {
            TaskRow written = readTask(observer, taskId);
            assertThat(written.payload())
                    .contains("\"orderId\":20001")
                    .contains("\"note\":\"app\"")
                    .doesNotContain("order_id");
        }

        OldVersionProbe.armHold();
        try (ConfigurableApplicationContext oldCtx = startApp(OldVersionDemoApp.class, true)) {
            DeferXScheduler oldDeferX = oldCtx.getBean(DeferXScheduler.class);
            assertThat(OldVersionProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("多可选字段的新 JSON 必须仍能被旧监听忽略未知属性后消费")
                    .isTrue();

            DeferXSnapshot byKey = oldDeferX.find(OldKeyedEvent.class, 20001L).orElseThrow();
            assertThat(byKey.taskId()).isEqualTo(taskId);
            assertThat(oldDeferX.schedule(new OldKeyedEvent(20001L), PAST_DUE))
                    .isInstanceOf(ScheduleResult.AlreadyExists.class);
            assertThat(OldVersionProbe.lastEvent).isNotNull();
            assertThat(OldVersionProbe.lastEvent.orderId()).isEqualTo(20001L);

            OldVersionProbe.releaseHold();
            awaitStatus(taskId, STATUS_SUCCESS, LISTENER_WAIT);
            try (Connection observer = openIndependentConnection()) {
                TaskRow row = readTask(observer, taskId);
                assertThat(row.attempts()).isEqualTo(1);
                assertThat(row.businessKey()).isEqualTo("20001");
            }
            assertThat(OldVersionProbe.calls.get()).isEqualTo(1);
        } finally {
            OldVersionProbe.releaseHold();
        }
    }

    @Test
    void shouldConsumeZeroLongKeyAndEmptyStringKeyEndToEnd()
            throws SQLException, InterruptedException {
        try (ConfigurableApplicationContext ctx = startApp(NewVersionDemoApp.class, true)) {
            DeferXScheduler deferX = ctx.getBean(DeferXScheduler.class);
            UUID zeroTaskId = ((ScheduleResult.Created) deferX.schedule(new KeyedEvent(0L, "zero"), PAST_DUE)).taskId();
            UUID emptyTaskId = ((ScheduleResult.Created) deferX.schedule(new StringKeyEvent(""), PAST_DUE)).taskId();

            assertThat(NewVersionProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("合法整数 0 键必须进入监听")
                    .isTrue();
            assertThat(StringKeyProbe.entered.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS))
                    .as("合法空串键必须进入监听")
                    .isTrue();

            awaitStatus(zeroTaskId, STATUS_SUCCESS, LISTENER_WAIT);
            awaitStatus(emptyTaskId, STATUS_SUCCESS, LISTENER_WAIT);

            try (Connection observer = openIndependentConnection()) {
                TaskRow zeroRow = readTask(observer, zeroTaskId);
                assertThat(zeroRow.businessKey()).isEqualTo("0");
                assertThat(zeroRow.attempts()).isEqualTo(1);

                TaskRow emptyRow = readTask(observer, emptyTaskId);
                assertThat(emptyRow.businessKey()).isEmpty();
                assertThat(emptyRow.attempts()).isEqualTo(1);
            }
            assertThat(NewVersionProbe.calls.get()).isEqualTo(1);
            assertThat(NewVersionProbe.lastEvent.orderId()).isZero();
            assertThat(NewVersionProbe.lastEvent.note()).isEqualTo("zero");
            assertThat(StringKeyProbe.calls.get()).isEqualTo(1);
            assertThat(StringKeyProbe.lastEvent.name()).isEmpty();
        }
    }

    @Test
    void shouldNotEnterListenerWhenDecodedKeyDoesNotMatchPersistedBusinessKey()
            throws SQLException {
        UUID taskId = insertRawTask("C1_KEYED", "10002", "{\"orderId\":10001}", 1);

        try (ConfigurableApplicationContext ctx = startApp(NewVersionDemoApp.class, true)) {
            // #9 会按额度收敛解码失败；等独立连接看到最终回写，再证明未进入监听且报错已脱敏。
            awaitStatus(taskId, STATUS_FAILED, LISTENER_WAIT);
            assertThat(NewVersionProbe.calls.get()).as("business_key 不一致时不得进入监听").isZero();

            try (Connection observer = openIndependentConnection()) {
                TaskRow row = readTask(observer, taskId);
                assertThat(row.attempts()).isEqualTo(1);
                assertThat(row.businessKey()).isEqualTo("10002");
                assertThat(row.lastError())
                        .startsWith("DECODE:")
                        .doesNotContain("10001")
                        .doesNotContain("10002");
            }
        }
    }

    @Test
    void shouldNotEnterListenerWhenKeyIsMissingOrNullOrTypeMismatched()
            throws SQLException {
        UUID missingId = insertRawTask("C1_STRING_KEY", "k1", "{}", 1);
        UUID nullKeyId = insertRawTask("C1_STRING_KEY", "k2", "{\"name\":null}", 1);
        UUID typeDriftId = insertRawTask("C1_KEYED", "10001", "{\"orderId\":\"10001\"}", 1);

        try (ConfigurableApplicationContext ctx = startApp(NewVersionDemoApp.class, true)) {
            awaitStatus(missingId, STATUS_FAILED, LISTENER_WAIT);
            awaitStatus(nullKeyId, STATUS_FAILED, LISTENER_WAIT);
            awaitStatus(typeDriftId, STATUS_FAILED, LISTENER_WAIT);

            assertThat(StringKeyProbe.calls.get()).as("缺键或 null 键不得进入监听").isZero();
            assertThat(NewVersionProbe.calls.get()).as("标量类型漂移不得进入监听").isZero();

            try (Connection observer = openIndependentConnection()) {
                for (UUID id : new UUID[]{missingId, nullKeyId, typeDriftId}) {
                    TaskRow row = readTask(observer, id);
                    assertThat(row.attempts()).isEqualTo(1);
                    assertThat(row.lastError()).startsWith("DECODE:");
                }
            }
        }
    }

    @Test
    void shouldNotEnterListenerWhenKeyDeclarationIsAddedOrRemovedAcrossIncompatibleVersions()
            throws SQLException {
        // 增 @DeferXKey：旧任务无键（business_key 为 NULL），新监听声明了 @DeferXKey
        UUID addedKeyId = insertRawTask("C1_KEYED", null, "{\"orderId\":30001}", 1);
        // 删 @DeferXKey：旧任务有键（business_key=30002），新监听未声明 @DeferXKey
        UUID removedKeyId = insertRawTask("C1_KEYLESS", "30002", "{\"orderId\":30002}", 1);

        try (ConfigurableApplicationContext ctx = startApp(NewVersionDemoApp.class, true)) {
            awaitStatus(addedKeyId, STATUS_FAILED, LISTENER_WAIT);
            awaitStatus(removedKeyId, STATUS_FAILED, LISTENER_WAIT);

            assertThat(NewVersionProbe.calls.get()).as("增 @DeferXKey 反例不得进入监听").isZero();
            assertThat(KeylessProbe.calls.get()).as("删 @DeferXKey 反例不得进入监听").isZero();

            try (Connection observer = openIndependentConnection()) {
                TaskRow addedRow = readTask(observer, addedKeyId);
                assertThat(addedRow.attempts()).isEqualTo(1);
                assertThat(addedRow.lastError()).startsWith("DECODE:");

                TaskRow removedRow = readTask(observer, removedKeyId);
                assertThat(removedRow.attempts()).isEqualTo(1);
                assertThat(removedRow.lastError()).startsWith("DECODE:");
            }
        }
    }

    private static ConfigurableApplicationContext startApp(Class<?> appClass, boolean workerEnabled) {
        SpringApplication app = new SpringApplication(appClass);
        app.setWebApplicationType(WebApplicationType.NONE);
        return app.run(
                "--deferx.redis.enabled=false",
                "--deferx.worker.enabled=" + workerEnabled,
                "--deferx.worker.scan-interval=200ms"
        );
    }

    private static UUID insertRawTask(
            String eventType, String businessKey, String payload, int maxAttempts) throws SQLException {
        UUID taskId = UUID.randomUUID();
        try (Connection arrange = openIndependentConnection();
             PreparedStatement insertTask = arrange.prepareStatement("""
                     INSERT INTO deferx_task (
                         id, event_type, business_key, active_key, payload, remark,
                         `status`, scheduled_at, execute_at, attempts, max_attempts,
                         claim_token, claimed_at, lease_until, execution_deadline,
                         last_error, created_at, updated_at, finished_at
                     ) VALUES (?, ?, ?, ?, ?, NULL, 0, '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000',
                               0, ?, NULL, NULL, NULL, NULL, NULL,
                               '2020-01-01 00:00:00.000', '2020-01-01 00:00:00.000', NULL)
                     """)) {
            insertTask.setBytes(1, uuidToBytes(taskId));
            insertTask.setBytes(2, eventType.getBytes(StandardCharsets.UTF_8));
            if (businessKey == null) {
                insertTask.setNull(3, Types.VARCHAR);
                insertTask.setNull(4, Types.VARBINARY);
            } else {
                insertTask.setString(3, businessKey);
                insertTask.setBytes(4, businessKey.getBytes(StandardCharsets.UTF_8));
            }
            insertTask.setString(5, payload);
            insertTask.setInt(6, maxAttempts);
            insertTask.executeUpdate();
        }
        return taskId;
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
        String sql = "SELECT `status`, attempts, business_key, payload, last_error FROM deferx_task WHERE id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setBytes(1, uuidToBytes(taskId));
            try (ResultSet rs = ps.executeQuery()) {
                assertThat(rs.next()).as("独立连接应查到任务 %s", taskId).isTrue();
                return new TaskRow(
                        rs.getShort("status"),
                        rs.getInt("attempts"),
                        rs.getString("business_key"),
                        rs.getString("payload"),
                        rs.getString("last_error"));
            }
        }
    }

    private static byte[] uuidToBytes(UUID uuid) {
        ByteBuffer buf = ByteBuffer.allocate(16);
        buf.putLong(uuid.getMostSignificantBits());
        buf.putLong(uuid.getLeastSignificantBits());
        return buf.array();
    }

    record TaskRow(short status, int attempts, String businessKey, String payload, String lastError) {
    }

    static final class DbHolder {
        static DataSource dataSource;
    }

    static final class OldVersionProbe {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile CountDownLatch hold = new CountDownLatch(0);
        static volatile OldKeyedEvent lastEvent;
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

    static final class NewVersionProbe {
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

    static final class StringKeyProbe {
        static volatile CountDownLatch entered = new CountDownLatch(1);
        static volatile StringKeyEvent lastEvent;
        static final AtomicInteger calls = new AtomicInteger();

        static void reset() {
            entered = new CountDownLatch(1);
            lastEvent = null;
            calls.set(0);
        }
    }

    static final class KeylessProbe {
        static final AtomicInteger calls = new AtomicInteger();

        static void reset() {
            calls.set(0);
        }
    }

    @DeferXType("C1_KEYED")
    record OldKeyedEvent(@DeferXKey long orderId) {
    }

    @DeferXType("C1_KEYED")
    record KeyedEvent(@DeferXKey long orderId, String note) {
        KeyedEvent(long orderId) {
            this(orderId, null);
        }
    }

    @DeferXType("C1_STRING_KEY")
    record StringKeyEvent(@DeferXKey String name) {
    }

    @DeferXType("C1_KEYLESS")
    record KeylessEvent(long orderId) {
    }

    public static class OldKeyedListener {
        @DeferXListener
        public void onEvent(OldKeyedEvent event) {
            OldVersionProbe.lastEvent = event;
            OldVersionProbe.calls.incrementAndGet();
            OldVersionProbe.entered.countDown();
            try {
                OldVersionProbe.hold.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static class NewKeyedListener {
        @DeferXListener
        public void onEvent(KeyedEvent event) {
            NewVersionProbe.lastEvent = event;
            NewVersionProbe.calls.incrementAndGet();
            NewVersionProbe.entered.countDown();
            try {
                NewVersionProbe.hold.await(LISTENER_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }

    public static class StringKeyListener {
        @DeferXListener
        public void onEvent(StringKeyEvent event) {
            StringKeyProbe.lastEvent = event;
            StringKeyProbe.calls.incrementAndGet();
            StringKeyProbe.entered.countDown();
        }
    }

    public static class KeylessListener {
        @DeferXListener
        public void onEvent(KeylessEvent event) {
            KeylessProbe.calls.incrementAndGet();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class OldVersionDemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        ObjectMapper webObjectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        }

        @Bean
        OldKeyedListener oldKeyedListener() {
            return new OldKeyedListener();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration(exclude = {
            DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
            JdbcTemplateAutoConfiguration.class, RedisAutoConfiguration.class,
            RedisRepositoriesAutoConfiguration.class, SqlInitializationAutoConfiguration.class
    })
    static class NewVersionDemoApp {
        @Bean
        DataSource dataSource() {
            return DbHolder.dataSource;
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource ds) {
            return new DataSourceTransactionManager(ds);
        }

        @Bean
        ObjectMapper webObjectMapper() {
            return new ObjectMapper().setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        }

        @Bean
        NewKeyedListener newKeyedListener() {
            return new NewKeyedListener();
        }

        @Bean
        StringKeyListener stringKeyListener() {
            return new StringKeyListener();
        }

        @Bean
        KeylessListener keylessListener() {
            return new KeylessListener();
        }
    }
}
