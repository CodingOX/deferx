package io.github.codingox.deferx.internal.jdbc;

import java.sql.SQLException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * MySQL 活跃唯一键冲突分类器（工单 #4）。
 *
 * <p>仅当异常链（{@link Throwable#getCause()} 与 {@link SQLException#getNextException()}）中存在
 * {@code SQLState = "23000"}、{@code errorCode = 1062} 且消息明确命中活跃唯一约束键名的
 * {@link SQLException} 时判定为预期活跃键冲突；不遍历 {@code getSuppressed()}，
 * 也不从重复值或 SQL 参数中猜测索引名。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class MySqlActiveKeyConflictClassifier {

    private static final int MYSQL_DUPLICATE_ENTRY_ERROR_CODE = 1062;
    private static final String SQL_STATE_INTEGRITY_VIOLATION = "23000";
    private static final String DUPLICATE_ENTRY_PREFIX = "Duplicate entry '";
    private static final String FOR_KEY_MARKER = "' for key '";
    private static final String ACTIVE_KEY_INDEX_NAME = "uk_deferx_task_active";
    private static final String TABLE_PREFIXED_ACTIVE_KEY_INDEX_NAME = "deferx_task.uk_deferx_task_active";

    private MySqlActiveKeyConflictClassifier() {
    }

    /**
     * 判断异常链中是否包含明确的 MySQL 活跃唯一约束冲突。
     */
    public static boolean isActiveKeyConflict(Throwable throwable) {
        if (throwable == null) {
            return false;
        }
        // 使用 IdentityHashMap 防环遍历 cause 与 nextException 链（不遍历 suppressed）
        Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
        Deque<Throwable> queue = new ArrayDeque<>();
        queue.add(throwable);
        visited.add(throwable);

        while (!queue.isEmpty()) {
            Throwable current = queue.poll();
            if (current instanceof SQLException sqlEx) {
                if (sqlEx.getErrorCode() == MYSQL_DUPLICATE_ENTRY_ERROR_CODE
                        && SQL_STATE_INTEGRITY_VIOLATION.equals(sqlEx.getSQLState())
                        && isActiveKeyConstraintMessage(sqlEx.getMessage())) {
                    return true;
                }
                SQLException next = sqlEx.getNextException();
                if (next != null && visited.add(next)) {
                    queue.add(next);
                }
            }
            Throwable cause = current.getCause();
            if (cause != null && visited.add(cause)) {
                queue.add(cause);
            }
        }
        return false;
    }

    /**
     * 严格解析 MySQL 英文重复键报错消息尾部键名（兼容 MySQL 5.7 裸键名与 8.0.19+ 带表名前缀两种报告形式）。
     */
    static boolean isActiveKeyConstraintMessage(String message) {
        if (message == null || !message.startsWith(DUPLICATE_ENTRY_PREFIX) || !message.endsWith("'")) {
            return false;
        }
        // 使用 lastIndexOf 定位末尾键名分隔符，避免重复值本身含换行/转义或伪造片段造成误判
        int markerIndex = message.lastIndexOf(FOR_KEY_MARKER);
        if (markerIndex < DUPLICATE_ENTRY_PREFIX.length()) {
            return false;
        }
        String keyName = message.substring(markerIndex + FOR_KEY_MARKER.length(), message.length() - 1);
        return ACTIVE_KEY_INDEX_NAME.equals(keyName)
                || TABLE_PREFIXED_ACTIVE_KEY_INDEX_NAME.equals(keyName);
    }
}
