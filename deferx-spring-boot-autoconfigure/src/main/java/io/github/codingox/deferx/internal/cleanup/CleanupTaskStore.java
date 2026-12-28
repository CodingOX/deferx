package io.github.codingox.deferx.internal.cleanup;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * 终态清理存储窄接缝（包私有）：屏蔽数据库时间采样、候选查询与独立有界删除短事务细节，
 * 让 {@link DeferXCleanup} 的预算控制、轮转公平与截断逻辑可脱离 JDBC 代理直接用内存替身验证。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
interface CleanupTaskStore {

    /**
     * 采样数据库 UTC 当前时间（施加有限查询时限）。
     */
    Instant queryDbNow();

    /**
     * 非锁定列出指定终态且 {@code finished_at < cutoff} 的任务 ID。
     */
    List<UUID> listFinishedIds(short status, Instant cutoff, int limit);

    /**
     * 在独立有界短事务与方言锁等待时限内按主键复核删除过期终态任务。
     */
    int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff);
}
