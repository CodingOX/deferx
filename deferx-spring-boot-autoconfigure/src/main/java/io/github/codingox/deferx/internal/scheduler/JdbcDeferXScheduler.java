package io.github.codingox.deferx.internal.scheduler;

import com.github.f4b6a3.uuid.UuidCreator;
import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.DeferXScheduler;
import io.github.codingox.deferx.DeferXSnapshot;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.ScheduleResult;
import io.github.codingox.deferx.internal.event.DeferXEventCodec;
import io.github.codingox.deferx.internal.event.DeferXEventMetadata;
import io.github.codingox.deferx.internal.event.DeferXEventRegistry;
import io.github.codingox.deferx.internal.event.DeferXKeyDescriptor;
import io.github.codingox.deferx.internal.jdbc.DeferXJdbcResources;
import io.github.codingox.deferx.internal.jdbc.DeferXTaskRepository;
import io.github.codingox.deferx.internal.redis.DeferXRedisIndex;
import org.apache.commons.logging.Log;
import org.apache.commons.logging.LogFactory;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * 基于 JDBC 的 {@link DeferXScheduler} 实现。
 *
 * <p>已实现工单 #3（全部 4 个 {@code schedule} 重载与双库事务创建）及工单 #4
 * （活跃唯一冲突转 {@link ScheduleResult.AlreadyExists} 且不破坏外层事务），
 * 并支持在 DB 提交后尽力写入可选 Redis 到期索引；
 * {@code reschedule}/{@code cancel}/{@code find} 均归属工单 #8。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class JdbcDeferXScheduler implements DeferXScheduler {

    private static final Log log = LogFactory.getLog(JdbcDeferXScheduler.class);

    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final DeferXTaskRepository taskRepository;
    private final TransactionTemplate transactionTemplate;
    private final TransactionTemplate indexSyncTemplate;
    private final DeferXRedisIndex redisIndex;

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec) {
        this(resources, eventRegistry, eventCodec, null);
    }

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXRedisIndex redisIndex) {
        this(resources, eventRegistry, eventCodec, new DeferXTaskRepository(resources), redisIndex);
    }

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec,
            DeferXTaskRepository taskRepository,
            DeferXRedisIndex redisIndex) {
        this.eventRegistry = eventRegistry;
        this.eventCodec = eventCodec;
        this.taskRepository = taskRepository;
        TransactionTemplate tt = new TransactionTemplate(resources.transactionManager());
        tt.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.transactionTemplate = tt;
        // 提交后同步必须新开事务重读当前行，避免迟到回调回放旧 ZADD/ZREM
        TransactionTemplate indexSync = new TransactionTemplate(resources.transactionManager());
        indexSync.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.indexSyncTemplate = indexSync;
        this.redisIndex = redisIndex;
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt) {
        return schedule(event, scheduledAt, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt, String remark) {
        PreparedSchedule prepared = prepare(event, remark);
        Instant alignedScheduledAt = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        return executeSchedule(prepared, alignedScheduledAt, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay) {
        return schedule(event, delay, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Duration delay, String remark) {
        PreparedSchedule prepared = prepare(event, remark);
        DeferXTimeRules.validateDelay(delay);
        // 在进入 transactionTemplate 回调前采样 DB 时间并完成加法/边界校验，
        // 防止外层事务捕获溢出 IllegalArgumentException 时被误标为 rollback-only
        Instant dbNow = taskRepository.queryDbNow();
        Instant alignedScheduledAt = DeferXTimeRules.resolveFromDbNow(dbNow, delay);
        return executeSchedule(prepared, alignedScheduledAt, dbNow);
    }

    /**
     * 在当前或新建事务内落库任务，提交后再尽力同步可选 Redis 索引。
     */
    private ScheduleResult executeSchedule(
            PreparedSchedule prepared,
            Instant alignedScheduledAt,
            Instant preSampledDbNow) {
        UUID taskId = UuidCreator.getTimeOrderedEpoch();
        Boolean inserted = transactionTemplate.execute(status -> {
            Instant dbNow = preSampledDbNow != null ? preSampledDbNow : taskRepository.queryDbNow();
            boolean created = taskRepository.insertPendingTask(
                    taskId,
                    prepared.metadata().eventTypeName(),
                    prepared.businessKey(),
                    prepared.activeKey(),
                    prepared.payload(),
                    prepared.remark(),
                    alignedScheduledAt,
                    prepared.metadata().resolvedMaxAttempts(),
                    dbNow
            );
            if (created) {
                syncIndexAfterCommit(taskId);
            }
            return created;
        });
        boolean created = Objects.requireNonNull(inserted, "insertPendingTask 事务回调返回空值");
        return created ? new ScheduleResult.Created(taskId) : new ScheduleResult.AlreadyExists();
    }

    /**
     * DB 提交后再按任务当前行同步 Redis：PENDING 写入最新 execute_at，否则移除。
     * 不回放提交时捕获的旧分值，避免乱序 afterCommit 把已取消任务重新入队。
     * 无法注册 afterCommit 时跳过 Redis，由 DB 兜底，避免提交前写索引。
     */
    private void syncIndexAfterCommit(UUID taskId) {
        if (redisIndex == null) {
            return;
        }
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                try {
                    indexSyncTemplate.executeWithoutResult(status -> syncRedisIndexToCurrentRow(taskId));
                } catch (RuntimeException ex) {
                    log.warn("DeferX Redis 索引同步失败，DB 任务已提交: " + taskId, ex);
                }
            }
        });
    }

    /**
     * 在独立短事务中锁定当前行后再写 Redis，检查与写入之间不再另开无锁窗口。
     */
    private void syncRedisIndexToCurrentRow(UUID taskId) {
        Optional<DeferXTaskRepository.MutationRow> row = taskRepository.lockMutationRowById(taskId);
        if (row.isPresent() && row.get().status() == DeferXTaskRepository.STATUS_PENDING) {
            redisIndex.enqueue(taskId, row.get().executeAt().toEpochMilli());
        } else {
            redisIndex.remove(taskId);
        }
    }

    /**
     * 在接触数据库前统一校验事件注册、业务标识、备注与私有 Jackson 序列化。
     */
    private PreparedSchedule prepare(Object event, String remark) {
        if (event == null) {
            throw new IllegalArgumentException("延迟事件 event 不能为空");
        }
        DeferXEventMetadata metadata = eventRegistry.requireByEventClass(event.getClass());
        String sanitizedRemark = DeferXTextRules.validateAndTruncateRemark(remark);

        String businessKey = null;
        byte[] activeKey = null;
        DeferXKeyDescriptor keyDescriptor = metadata.keyDescriptor();
        if (keyDescriptor != null) {
            Object rawKey = keyDescriptor.extract(event);
            if (rawKey == null) {
                throw new IllegalArgumentException(
                        "事件 [" + metadata.eventTypeName() + "] 声明了 @DeferXKey ["
                                + keyDescriptor.jsonPropertyName() + "]，但值为 null"
                );
            }
            businessKey = keyDescriptor.keyType().encode(rawKey);
            activeKey = DeferXTextRules.validateBusinessKeyAndEncodeUtf8(businessKey);
        }

        String payload = eventCodec.encode(event, keyDescriptor);
        return new PreparedSchedule(metadata, businessKey, activeKey, payload, sanitizedRemark);
    }

    @Override
    public RescheduleResult reschedule(UUID taskId, Instant scheduledAt) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        Instant aligned = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        return Objects.requireNonNull(
                transactionTemplate.execute(status -> rescheduleLocated(taskId, aligned)),
                "reschedule 事务回调返回空值"
        );
    }

    @Override
    public RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt) {
        Instant aligned = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        return Objects.requireNonNull(
                transactionTemplate.execute(status -> {
                    Optional<UUID> located = taskRepository.findActiveIdByActiveKey(
                            lookup.eventTypeName(), lookup.activeKey());
                    if (located.isEmpty()) {
                        return RescheduleResult.NOT_FOUND;
                    }
                    // 一旦按键定位到具体 ID，后续只对该 ID 裁决，不改追同键新任务
                    return rescheduleLocated(located.get(), aligned);
                }),
                "reschedule 事务回调返回空值"
        );
    }

    /**
     * 先锁定已定位任务，再按该行当前状态分类；不能把条件更新零行直接当成 NOT_FOUND。
     */
    private RescheduleResult rescheduleLocated(UUID taskId, Instant alignedScheduledAt) {
        Optional<DeferXTaskRepository.MutationRow> locked = taskRepository.lockMutationRowById(taskId);
        if (locked.isEmpty()) {
            return RescheduleResult.NOT_FOUND;
        }
        DeferXTaskRepository.MutationRow row = locked.get();
        if (row.status() == DeferXTaskRepository.STATUS_PROCESSING) {
            return RescheduleResult.ALREADY_CLAIMED;
        }
        if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
            return RescheduleResult.ALREADY_FINISHED;
        }
        if (alignedScheduledAt.equals(row.executeAt())) {
            return RescheduleResult.RESCHEDULED;
        }
        Instant dbNow = taskRepository.queryDbNow();
        boolean firstWait = row.attempts() == 0;
        boolean updated = taskRepository.reschedulePendingById(taskId, alignedScheduledAt, firstWait, dbNow);
        if (updated) {
            syncIndexAfterCommit(taskId);
            return RescheduleResult.RESCHEDULED;
        }
        Optional<DeferXTaskRepository.MutationRow> again = taskRepository.lockMutationRowById(taskId);
        if (again.isEmpty()) {
            return RescheduleResult.NOT_FOUND;
        }
        short current = again.get().status();
        if (current == DeferXTaskRepository.STATUS_PROCESSING) {
            return RescheduleResult.ALREADY_CLAIMED;
        }
        return RescheduleResult.ALREADY_FINISHED;
    }

    @Override
    public CancelResult cancel(UUID taskId) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        return Objects.requireNonNull(
                transactionTemplate.execute(status -> cancelLocated(taskId)),
                "cancel 事务回调返回空值"
        );
    }

    @Override
    public CancelResult cancel(Class<?> eventType, Object key) {
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        return Objects.requireNonNull(
                transactionTemplate.execute(status -> {
                    Optional<UUID> located = taskRepository.findActiveIdByActiveKey(
                            lookup.eventTypeName(), lookup.activeKey());
                    if (located.isEmpty()) {
                        return CancelResult.NOT_FOUND;
                    }
                    // 一旦按键定位到具体 ID，后续只对该 ID 裁决，不改追同键新任务
                    return cancelLocated(located.get());
                }),
                "cancel 事务回调返回空值"
        );
    }

    /**
     * 先锁定已定位任务，再按该行当前状态分类；不能把条件更新零行直接当成 NOT_FOUND。
     */
    private CancelResult cancelLocated(UUID taskId) {
        Optional<DeferXTaskRepository.MutationRow> locked = taskRepository.lockMutationRowById(taskId);
        if (locked.isEmpty()) {
            return CancelResult.NOT_FOUND;
        }
        DeferXTaskRepository.MutationRow row = locked.get();
        if (row.status() == DeferXTaskRepository.STATUS_PROCESSING) {
            return CancelResult.ALREADY_CLAIMED;
        }
        if (row.status() != DeferXTaskRepository.STATUS_PENDING) {
            return CancelResult.ALREADY_FINISHED;
        }
        Instant dbNow = taskRepository.queryDbNow();
        boolean cancelled = taskRepository.cancelPendingById(taskId, dbNow);
        if (cancelled) {
            syncIndexAfterCommit(taskId);
            return CancelResult.CANCELLED;
        }
        Optional<DeferXTaskRepository.MutationRow> again = taskRepository.lockMutationRowById(taskId);
        if (again.isEmpty()) {
            return CancelResult.NOT_FOUND;
        }
        short current = again.get().status();
        if (current == DeferXTaskRepository.STATUS_PROCESSING) {
            return CancelResult.ALREADY_CLAIMED;
        }
        return CancelResult.ALREADY_FINISHED;
    }

    @Override
    public Optional<DeferXSnapshot> find(UUID taskId) {
        if (taskId == null) {
            throw new IllegalArgumentException("任务 ID 不能为空");
        }
        return Objects.requireNonNull(
                transactionTemplate.execute(status -> taskRepository.findActiveSnapshotById(taskId)),
                "find 事务回调返回空值"
        );
    }

    @Override
    public Optional<DeferXSnapshot> find(Class<?> eventType, Object key) {
        PreparedKeyLookup lookup = prepareKeyLookup(eventType, key);
        return Objects.requireNonNull(
                transactionTemplate.execute(status ->
                        taskRepository.findActiveSnapshotByActiveKey(lookup.eventTypeName(), lookup.activeKey())),
                "find 事务回调返回空值"
        );
    }

    /**
     * 在进入事务前解析事件注册、校验业务标识类型并编码 active_key。
     */
    private PreparedKeyLookup prepareKeyLookup(Class<?> eventType, Object key) {
        if (eventType == null) {
            throw new IllegalArgumentException("事件类型 eventType 不能为空");
        }
        if (key == null) {
            throw new IllegalArgumentException("业务标识 key 不能为空");
        }
        DeferXEventMetadata metadata = eventRegistry.requireByEventClass(eventType);
        DeferXKeyDescriptor keyDescriptor = metadata.keyDescriptor();
        if (keyDescriptor == null) {
            throw new IllegalArgumentException(
                    "事件 [" + metadata.eventTypeName() + "] 未声明 @DeferXKey，不能按业务标识操作"
            );
        }
        keyDescriptor.keyType().verifyRuntimeValueType(key, metadata.eventTypeName());
        String businessKey = keyDescriptor.keyType().encode(key);
        byte[] activeKey = DeferXTextRules.validateBusinessKeyAndEncodeUtf8(businessKey);
        return new PreparedKeyLookup(metadata.eventTypeName(), activeKey);
    }

    private record PreparedSchedule(
            DeferXEventMetadata metadata,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark
    ) {
    }

    private record PreparedKeyLookup(String eventTypeName, byte[] activeKey) {
    }
}
