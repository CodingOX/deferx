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
import org.springframework.transaction.TransactionDefinition;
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
 * {@code reschedule}/{@code cancel}/{@code find} 归属工单 #8。</p>
 *
 * @author CodingOX
 * @since 2026-12-23
 */
public final class JdbcDeferXScheduler implements DeferXScheduler {

    private final DeferXEventRegistry eventRegistry;
    private final DeferXEventCodec eventCodec;
    private final DeferXTaskRepository taskRepository;
    private final TransactionTemplate transactionTemplate;

    public JdbcDeferXScheduler(
            DeferXJdbcResources resources,
            DeferXEventRegistry eventRegistry,
            DeferXEventCodec eventCodec) {
        this.eventRegistry = eventRegistry;
        this.eventCodec = eventCodec;
        this.taskRepository = new DeferXTaskRepository(resources);
        TransactionTemplate tt = new TransactionTemplate(resources.transactionManager());
        tt.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
        this.transactionTemplate = tt;
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt) {
        return schedule(event, scheduledAt, null);
    }

    @Override
    public ScheduleResult schedule(Object event, Instant scheduledAt, String remark) {
        PreparedSchedule prepared = prepare(event, remark);
        Instant alignedScheduledAt = DeferXTimeRules.validateAndCeilToMillis(scheduledAt);
        UUID taskId = UuidCreator.getTimeOrderedEpoch();

        Boolean inserted = transactionTemplate.execute(status -> {
            Instant dbNow = taskRepository.queryDbNow();
            return taskRepository.insertPendingTask(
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
        });
        boolean created = Objects.requireNonNull(inserted, "insertPendingTask 事务回调返回空值");
        return created ? new ScheduleResult.Created(taskId) : new ScheduleResult.AlreadyExists();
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
        UUID taskId = UuidCreator.getTimeOrderedEpoch();

        Boolean inserted = transactionTemplate.execute(status -> taskRepository.insertPendingTask(
                taskId,
                prepared.metadata().eventTypeName(),
                prepared.businessKey(),
                prepared.activeKey(),
                prepared.payload(),
                prepared.remark(),
                alignedScheduledAt,
                prepared.metadata().resolvedMaxAttempts(),
                dbNow
        ));
        boolean created = Objects.requireNonNull(inserted, "insertPendingTask 事务回调返回空值");
        return created ? new ScheduleResult.Created(taskId) : new ScheduleResult.AlreadyExists();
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
        throw new UnsupportedOperationException("reschedule 归属工单 #8，当前未实现");
    }

    @Override
    public RescheduleResult reschedule(Class<?> eventType, Object key, Instant scheduledAt) {
        throw new UnsupportedOperationException("reschedule 归属工单 #8，当前未实现");
    }

    @Override
    public CancelResult cancel(UUID taskId) {
        throw new UnsupportedOperationException("cancel 归属工单 #8，当前未实现");
    }

    @Override
    public CancelResult cancel(Class<?> eventType, Object key) {
        throw new UnsupportedOperationException("cancel 归属工单 #8，当前未实现");
    }

    @Override
    public Optional<DeferXSnapshot> find(UUID taskId) {
        throw new UnsupportedOperationException("find 归属工单 #8，当前未实现");
    }

    @Override
    public Optional<DeferXSnapshot> find(Class<?> eventType, Object key) {
        throw new UnsupportedOperationException("find 归属工单 #8，当前未实现");
    }

    private record PreparedSchedule(
            DeferXEventMetadata metadata,
            String businessKey,
            byte[] activeKey,
            String payload,
            String remark
    ) {
    }
}
