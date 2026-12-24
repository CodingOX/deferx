package io.github.codingox.deferx.scheduler.support;

import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.Statement;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 测试专用 {@link DataSource} 包装器：按特征 SQL 精准命中目标操作的 {@code commit()}，
 * 一次性注入「已提交丢确认」或「未提交断连接」故障，绝不误伤无关事务。
 *
 * <p>继承 {@link DelegatingDataSource} 以便 {@code DeferXDbTimeouts.inspectConnectionTimeout}
 * 能透过本包装器读取底层真实连接池超时；同一实例注入 {@code DataSource} 与
 * {@code DataSourceTransactionManager}，不破坏 Spring {@code DataSourceUtils} 事务绑定。</p>
 *
 * @author CodingOX
 * @since 2026-12-24
 */
public final class CommitFaultDataSource extends DelegatingDataSource {

    public enum FaultOp {
        CLAIM,
        RENEW,
        COMPLETE_SUCCESS,
        COMPLETE_RETRY_PENDING,
        COMPLETE_TERMINAL_FAILED
    }

    public enum FaultMode {
        /** 先真实提交再抛 08006 连接异常（模拟已提交但确认丢失）。 */
        COMMITTED_ACK_LOST,
        /** 先真实回滚再抛 08006 连接异常（模拟未提交前连接断开）。 */
        UNCOMMITTED_DROPPED
    }

    public record ArmedFault(
            FaultOp targetOp,
            FaultMode mode,
            CountDownLatch injected,
            AtomicReference<Long> injectedAtNanos) {
    }

    private final AtomicReference<ArmedFault> armed = new AtomicReference<>();

    public CommitFaultDataSource(DataSource targetDataSource) {
        super(targetDataSource);
    }

    /**
     * 装填一次性的提交故障；仅当对应操作执行过特征 UPDATE 且进入 {@code commit()} 时原子消费一次。
     */
    public ArmedFault armOneShot(FaultOp targetOp, FaultMode mode) {
        ArmedFault fault = new ArmedFault(
                targetOp, mode, new CountDownLatch(1), new AtomicReference<>());
        armed.set(fault);
        return fault;
    }

    public void clear() {
        armed.set(null);
    }

    @Override
    public Connection getConnection() throws SQLException {
        return wrapConnection(obtainTargetDataSource().getConnection());
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return wrapConnection(obtainTargetDataSource().getConnection(username, password));
    }

    private Connection wrapConnection(Connection realConn) {
        return (Connection) Proxy.newProxyInstance(
                CommitFaultDataSource.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                new FaultInjectingConnectionHandler(realConn));
    }

    private Statement wrapStatement(Statement realStmt, ConnectionState state) {
        return (Statement) Proxy.newProxyInstance(
                CommitFaultDataSource.class.getClassLoader(),
                new Class<?>[]{Statement.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("equals".equals(name)) {
                        return proxy == args[0];
                    }
                    if ("hashCode".equals(name)) {
                        return System.identityHashCode(proxy);
                    }
                    if ("toString".equals(name)) {
                        return "CommitFaultStatement(" + realStmt + ")";
                    }
                    if (name.startsWith("execute") && args != null && args.length > 0 && args[0] instanceof String sql) {
                        FaultOp op = classifySql(sql);
                        if (op != null) {
                            state.pendingOp = op;
                        }
                    }
                    try {
                        return method.invoke(realStmt, args);
                    } catch (InvocationTargetException ex) {
                        throw ex.getTargetException();
                    }
                });
    }

    /**
     * 严格按 {@code DeferXTaskRepository} 的特征 UPDATE 识别操作，过滤掉 SELECT、INSERT 与业务表写入。
     */
    static FaultOp classifySql(String sql) {
        if (sql == null) {
            return null;
        }
        String normalized = sql.toLowerCase(Locale.ROOT)
                .replace("`", "")
                .replaceAll("\\s+", " ")
                .trim();
        if (!normalized.contains("update deferx_task set ")) {
            return null;
        }
        if (normalized.contains("status = 1, attempts = ?, claim_token = ?")) {
            return FaultOp.CLAIM;
        }
        if (normalized.contains("set lease_until = ?, updated_at = ? where id = ? and status = 1 and claim_token = ?")) {
            return FaultOp.RENEW;
        }
        if (normalized.contains("status = 2, finished_at = ?")) {
            return FaultOp.COMPLETE_SUCCESS;
        }
        if (normalized.contains("status = 0, execute_at = ?, last_error = ?")
                && !normalized.contains("and lease_until <=")) {
            return FaultOp.COMPLETE_RETRY_PENDING;
        }
        if (normalized.contains("status = 4, finished_at = ?, last_error = ?")
                && !normalized.contains("and lease_until <=")) {
            return FaultOp.COMPLETE_TERMINAL_FAILED;
        }
        return null;
    }

    private static final class ConnectionState {
        FaultOp pendingOp;
        boolean txFinalized;
    }

    private final class FaultInjectingConnectionHandler implements InvocationHandler {
        private final Connection realConn;
        private final ConnectionState state = new ConnectionState();

        private FaultInjectingConnectionHandler(Connection realConn) {
            this.realConn = realConn;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("equals".equals(name)) {
                return proxy == args[0];
            }
            if ("hashCode".equals(name)) {
                return System.identityHashCode(proxy);
            }
            if ("toString".equals(name)) {
                return "CommitFaultConnection(" + realConn + ")";
            }
            if ("unwrap".equals(name) && args != null && args.length == 1 && args[0] instanceof Class<?> iface) {
                if (iface.isInstance(proxy)) {
                    return proxy;
                }
                return realConn.unwrap(iface);
            }
            if ("isWrapperFor".equals(name) && args != null && args.length == 1 && args[0] instanceof Class<?> iface) {
                return iface.isInstance(proxy) || realConn.isWrapperFor(iface);
            }
            if (("prepareStatement".equals(name) || "prepareCall".equals(name))
                    && args != null && args.length > 0 && args[0] instanceof String sql) {
                FaultOp op = classifySql(sql);
                if (op != null) {
                    state.pendingOp = op;
                }
                return invokeTarget(method, args);
            }
            if ("createStatement".equals(name)) {
                Statement realStmt = (Statement) invokeTarget(method, args);
                return wrapStatement(realStmt, state);
            }
            if ("commit".equals(name)) {
                FaultOp op = state.pendingOp;
                state.pendingOp = null;
                ArmedFault fault = armed.get();
                if (op != null && fault != null && fault.targetOp() == op && armed.compareAndSet(fault, null)) {
                    if (fault.mode() == FaultMode.COMMITTED_ACK_LOST) {
                        realConn.commit();
                        state.txFinalized = true;
                        fault.injectedAtNanos().set(System.nanoTime());
                        fault.injected().countDown();
                        throw new SQLNonTransientConnectionException("commit ack lost (" + op + ")", "08006");
                    }
                    realConn.rollback();
                    state.txFinalized = true;
                    fault.injectedAtNanos().set(System.nanoTime());
                    fault.injected().countDown();
                    throw new SQLNonTransientConnectionException("commit connection dropped (" + op + ")", "08006");
                }
                state.txFinalized = false;
                return invokeTarget(method, args);
            }
            if ("rollback".equals(name)) {
                state.pendingOp = null;
                if (state.txFinalized) {
                    // commit 阶段已完成真实 commit 或 rollback，避免 Spring cleanup 二次 rollback 误伤或噪音
                    return null;
                }
                return invokeTarget(method, args);
            }
            if ("setAutoCommit".equals(name) || "close".equals(name)) {
                state.pendingOp = null;
                state.txFinalized = false;
                return invokeTarget(method, args);
            }
            return invokeTarget(method, args);
        }

        private Object invokeTarget(Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(realConn, args);
            } catch (InvocationTargetException ex) {
                throw ex.getTargetException();
            }
        }
    }
}
