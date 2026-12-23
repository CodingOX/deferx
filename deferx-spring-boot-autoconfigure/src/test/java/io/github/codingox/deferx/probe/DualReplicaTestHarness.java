package io.github.codingox.deferx.probe;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 双副本独立启动与观测夹具（零 Worker / 零调度行为）。
 *
 * <p>维护两个完全独立的 Spring 容器（replica-a、replica-b），各自拥有独立的
 * {@link HikariDataSource}、事务管理器与 {@link JdbcTemplate}；同时提供独立于
 * 两个副本的事务外观测连接池及基于 {@link System#nanoTime()} 的有序事件日志。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class DualReplicaTestHarness implements AutoCloseable {

    private final String jdbcUrl;
    private final String username;
    private final String password;
    private final String driverClassName;

    private final HikariDataSource observerDataSource;
    private final JdbcTemplate observerJdbcTemplate;
    private final ProbeObservationLog observationLog = new ProbeObservationLog();

    private volatile ReplicaHandle replicaA;
    private volatile ReplicaHandle replicaB;

    public DualReplicaTestHarness(String jdbcUrl, String username, String password, String driverClassName) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.driverClassName = driverClassName;
        this.observerDataSource = createDataSource("deferx-probe-observer", 2);
        this.observerJdbcTemplate = new JdbcTemplate(this.observerDataSource);
        this.observationLog.record("harness", "observer-ready", this.observerDataSource.getPoolName());
    }

    /**
     * 独立启动 replica-a 上下文与连接池。
     */
    public ReplicaHandle startReplicaA() {
        if (this.replicaA != null && this.replicaA.isActive()) {
            throw new IllegalStateException("replica-a 已经启动");
        }
        this.replicaA = startReplica("replica-a", "deferx-probe-replica-a");
        return this.replicaA;
    }

    /**
     * 独立启动 replica-b 上下文与连接池。
     */
    public ReplicaHandle startReplicaB() {
        if (this.replicaB != null && this.replicaB.isActive()) {
            throw new IllegalStateException("replica-b 已经启动");
        }
        this.replicaB = startReplica("replica-b", "deferx-probe-replica-b");
        return this.replicaB;
    }

    /**
     * 独立关闭 replica-a，不影响 replica-b 与观测连接池。
     */
    public void stopReplicaA() {
        stopReplica(this.replicaA);
    }

    /**
     * 独立关闭 replica-b，不影响 replica-a 与观测连接池。
     */
    public void stopReplicaB() {
        stopReplica(this.replicaB);
    }

    public HikariDataSource getObserverDataSource() {
        return observerDataSource;
    }

    public JdbcTemplate getObserverJdbcTemplate() {
        return observerJdbcTemplate;
    }

    public ProbeObservationLog getObservationLog() {
        return observationLog;
    }

    /**
     * 有界同步栅栏等待辅助，禁止使用固定 Thread.sleep 判定并发时序。
     */
    public static void awaitLatch(CountDownLatch latch, Duration timeout, String description) {
        try {
            if (!latch.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("等待同步栅栏超时（" + timeout + "）: " + description);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("等待同步栅栏被中断: " + description, ex);
        }
    }

    @Override
    public void close() {
        // 严格按启动逆序关闭，保证资源释放确定且互不掩盖异常
        RuntimeException firstFailure = null;
        try {
            stopReplica(this.replicaB);
        } catch (RuntimeException ex) {
            firstFailure = ex;
        }
        try {
            stopReplica(this.replicaA);
        } catch (RuntimeException ex) {
            if (firstFailure == null) {
                firstFailure = ex;
            } else {
                firstFailure.addSuppressed(ex);
            }
        }
        try {
            if (!this.observerDataSource.isClosed()) {
                this.observerDataSource.close();
                this.observationLog.record("harness", "observer-stopped", this.observerDataSource.getPoolName());
            }
        } catch (RuntimeException ex) {
            if (firstFailure == null) {
                firstFailure = ex;
            } else {
                firstFailure.addSuppressed(ex);
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private ReplicaHandle startReplica(String replicaName, String poolName) {
        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.setId(replicaName);
        HikariDataSource dataSource = createDataSource(poolName, 4);
        ReplicaHandle handle;
        try {
            context.registerBean("dataSource", HikariDataSource.class, () -> dataSource);
            context.registerBean("transactionManager", DataSourceTransactionManager.class,
                    () -> new DataSourceTransactionManager(context.getBean(HikariDataSource.class)));
            context.registerBean("transactionTemplate", TransactionTemplate.class,
                    () -> new TransactionTemplate(context.getBean(DataSourceTransactionManager.class)));
            context.registerBean("jdbcTemplate", JdbcTemplate.class,
                    () -> new JdbcTemplate(context.getBean(HikariDataSource.class)));
            context.refresh();

            handle = new ReplicaHandle(
                    replicaName,
                    context,
                    context.getBean(HikariDataSource.class),
                    context.getBean(DataSourceTransactionManager.class),
                    context.getBean(TransactionTemplate.class),
                    context.getBean(JdbcTemplate.class)
            );
        } catch (RuntimeException | Error ex) {
            // refresh 或取 Bean 失败时兜底回收上下文与连接池，避免泄露
            try {
                context.close();
            } catch (RuntimeException | Error closeEx) {
                ex.addSuppressed(closeEx);
            }
            try {
                if (!dataSource.isClosed()) {
                    dataSource.close();
                }
            } catch (RuntimeException | Error closeEx) {
                ex.addSuppressed(closeEx);
            }
            throw ex;
        }
        observationLog.record(replicaName, "started", poolName);
        return handle;
    }

    private void stopReplica(ReplicaHandle handle) {
        if (handle != null && handle.isActive()) {
            handle.context().close();
            observationLog.record(handle.name(), "stopped", handle.dataSource().getPoolName());
        }
    }

    private HikariDataSource createDataSource(String poolName, int maxPoolSize) {
        HikariConfig config = new HikariConfig();
        config.setPoolName(poolName);
        config.setJdbcUrl(this.jdbcUrl);
        config.setUsername(this.username);
        config.setPassword(this.password);
        config.setDriverClassName(this.driverClassName);
        config.setMaximumPoolSize(maxPoolSize);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(10_000L);
        return new HikariDataSource(config);
    }

    /**
     * 单个独立副本的上下文与数据库访问句柄。
     */
    public record ReplicaHandle(
            String name,
            AnnotationConfigApplicationContext context,
            HikariDataSource dataSource,
            DataSourceTransactionManager transactionManager,
            TransactionTemplate transactionTemplate,
            JdbcTemplate jdbcTemplate
    ) {
        public boolean isActive() {
            return context.isActive();
        }
    }

    /**
     * 线程安全的单调时钟有序观测事件记录器。
     */
    public static final class ProbeObservationLog {

        private final long originNanoTime = System.nanoTime();
        private final AtomicLong sequence = new AtomicLong();
        private final List<ObservationEvent> events = new ArrayList<>();

        public ObservationEvent record(String actor, String label, String detail) {
            // 采样单调时钟与分配序号放入同一临界区，保证并发写入下序号与耗时严格有序
            synchronized (this.events) {
                long now = System.nanoTime();
                long seq = sequence.incrementAndGet();
                ObservationEvent event = new ObservationEvent(seq, now, now - originNanoTime, actor, label, detail);
                this.events.add(event);
                return event;
            }
        }

        public List<ObservationEvent> snapshot() {
            synchronized (this.events) {
                return Collections.unmodifiableList(new ArrayList<>(this.events));
            }
        }
    }

    /**
     * 单条有序观测事件。
     */
    public record ObservationEvent(
            long sequence,
            long nanoTime,
            long elapsedNanos,
            String actor,
            String label,
            String detail
    ) {
    }
}
