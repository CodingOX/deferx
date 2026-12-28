package io.github.codingox.deferx.internal.cleanup;

import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * {@link CleanupTaskStore} 的 JDBC 默认实现：负责在独立 {@code REQUIRES_NEW} 短事务
 * 与双库方言锁等待时限内执行终态分批删除，使 {@link DeferXTaskRepository} 保持纯无事务管理器的 JDBC 仓储职责。
 *
 * @author CodingOX
 * @since 2026-12-28
 */
final class JdbcCleanupTaskStore implements CleanupTaskStore {

    private final DeferXTaskRepository taskRepository;
    private final TransactionTemplate cleanupTxTemplate;

    JdbcCleanupTaskStore(DeferXJdbcResources resources, DeferXTaskRepository taskRepository) {
        Objects.requireNonNull(resources, "resources 不能为空");
        this.taskRepository = Objects.requireNonNull(taskRepository, "taskRepository 不能为空");
        PlatformTransactionManager txManager = resources.transactionManager();
        if (txManager != null) {
            TransactionTemplate tx = new TransactionTemplate(txManager);
            tx.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
            tx.setTimeout(taskRepository.dbTimeouts().txTimeoutSeconds());
            this.cleanupTxTemplate = tx;
        } else {
            this.cleanupTxTemplate = null;
        }
    }

    @Override
    public Instant queryDbNow() {
        return taskRepository.queryWorkerDbNow();
    }

    @Override
    public List<UUID> listFinishedIds(short status, Instant cutoff, int limit) {
        return taskRepository.listFinishedIds(status, cutoff, limit);
    }

    @Override
    public int deleteFinishedBounded(List<UUID> ids, short status, Instant cutoff) {
        if (ids == null || ids.isEmpty()) {
            return 0;
        }
        if (cleanupTxTemplate == null) {
            return taskRepository.deleteFinished(ids, status, cutoff);
        }
        Integer deleted = cleanupTxTemplate.execute(txStatus -> {
            try (DeferXTaskRepository.TxTimeoutScope ignored = taskRepository.applyWorkerTxTimeouts()) {
                return taskRepository.deleteFinished(ids, status, cutoff);
            }
        });
        return deleted != null ? deleted : 0;
    }
}
