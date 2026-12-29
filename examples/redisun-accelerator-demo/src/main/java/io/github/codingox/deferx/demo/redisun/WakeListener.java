package io.github.codingox.deferx.demo.redisun;

import io.github.codingox.deferx.DeferXContext;
import io.github.codingox.deferx.DeferXListener;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 记录到期执行次数，供示范测试断言。
 *
 * @author CodingOX
 * @since 2026-12-29
 */
@Component
public class WakeListener {

    static final int MAX_RECORDED = 1_000;

    private final Object lock = new Object();
    private final Deque<Invocation> invocations = new ArrayDeque<>();
    private final AtomicLong total = new AtomicLong();

    /**
     * 到期执行入口：示范只记一次成功，不做业务写库。
     */
    @DeferXListener
    public void onWake(WakeEvent event, DeferXContext context) {
        total.incrementAndGet();
        synchronized (lock) {
            while (invocations.size() >= MAX_RECORDED) {
                invocations.removeFirst();
            }
            invocations.addLast(new Invocation(event.key(), context.taskId(), context.attempt()));
        }
    }

    public void reset() {
        synchronized (lock) {
            invocations.clear();
        }
        total.set(0L);
    }

    public long total() {
        return total.get();
    }

    public List<Invocation> invocationsFor(String key) {
        synchronized (lock) {
            return invocations.stream().filter(item -> item.key().equals(key)).toList();
        }
    }

    /**
     * 一次监听调用记录。
     *
     * @param key    业务标识
     * @param taskId 任务 ID
     * @param attempt 本轮领取次数
     */
    public record Invocation(String key, UUID taskId, int attempt) {
    }
}
