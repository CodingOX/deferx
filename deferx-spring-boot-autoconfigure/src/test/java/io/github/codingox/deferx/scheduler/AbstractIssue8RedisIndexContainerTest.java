package io.github.codingox.deferx.scheduler;

import io.github.codingox.deferx.CancelResult;
import io.github.codingox.deferx.RescheduleResult;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness;
import io.github.codingox.deferx.scheduler.support.Issue8ContainerHarness.OrderTimeoutEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #8 Redis 正常路径：改期更新 ZSET 分值、取消移除成员。
 *
 * @author CodingOX
 * @since 2026-12-24
 */
abstract class AbstractIssue8RedisIndexContainerTest {

    protected abstract Issue8ContainerHarness harness();

    @BeforeEach
    void cleanTables() throws SQLException {
        harness().truncateTasks();
    }

    @Test
    void shouldUpdateRedisScoreOnRescheduleSoOldCutoffCannotPopAndRemoveMemberOnCancel() {
        Instant firstDue = Instant.parse("2026-12-24T10:30:00Z");
        Instant laterDue = Instant.parse("2026-12-24T12:00:00Z");
        long orderId = 80001L;
        UUID taskId = harness().scheduleOrder(orderId, firstDue, "redis-index");
        String member = taskId.toString();

        assertThat(harness().redisScore(member))
                .as("schedule 提交后 ZSET 分值必须等于首次 executeAt")
                .isEqualTo((double) firstDue.toEpochMilli());

        assertThat(harness().scheduler().reschedule(taskId, laterDue))
                .isEqualTo(RescheduleResult.RESCHEDULED);
        assertThat(harness().redisScore(member))
                .as("改期提交后必须 ZADD 同一成员为新 executeAt")
                .isEqualTo((double) laterDue.toEpochMilli());
        assertThat(harness().redisMembersDueBy(firstDue.toEpochMilli()))
                .as("旧分值截止不得再弹出该任务")
                .doesNotContain(member);

        assertThat(harness().scheduler().cancel(OrderTimeoutEvent.class, orderId))
                .isEqualTo(CancelResult.CANCELLED);
        assertThat(harness().redisScore(member))
                .as("成功取消后成员必须从 ZSET 消失")
                .isNull();
    }
}
