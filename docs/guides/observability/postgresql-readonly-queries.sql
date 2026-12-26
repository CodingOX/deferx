-- DeferX 只读运维查询（PostgreSQL 15）
--
-- 安全约定：
--   * 仅包含 SELECT，且运行在 READ ONLY 事务中；建议使用只读监控账号并设置 statement_timeout。
--   * 时间列 TIMESTAMPTZ(3) 用可索引的 statement_timestamp()（同一语句内一致，不是事务级固定值）比较，不使用 volatile 的 clock_timestamp()。
--   * 结果刻意不返回 payload、business_key、remark、claim_token 或原始异常；task_id 为内部任务 ID（UUIDv7）。
--   * 明细查询均带 LIMIT；COUNT/GROUP BY 只扫描对应状态/时间索引范围，大表请低频运行并放到只读实例。
--   * 索引依据 docs/sql/deferx-postgresql.sql（普通复合 B-tree，非 partial index）：
--     idx_deferx_task_execute(status, execute_at, id)、idx_deferx_task_lease(status, lease_until, id)、
--     idx_deferx_task_finished(status, finished_at, id)。

BEGIN TRANSACTION READ ONLY;

-- Q1 到期未领取积压：总数 + 最老到期行已过期秒数（命中 idx_deferx_task_execute）
SELECT COUNT(*) AS due_backlog,
       COALESCE(EXTRACT(EPOCH FROM (statement_timestamp() - MIN(execute_at)))::bigint, 0) AS oldest_due_lag_sec
FROM deferx_task
WHERE status = 0
  AND execute_at <= statement_timestamp();

-- Q2 积压老化分桶（命中 idx_deferx_task_execute；无积压时各桶为 0）
SELECT COUNT(*) AS due_backlog,
       COUNT(*) FILTER (WHERE execute_at <= statement_timestamp() - INTERVAL '1 minute') AS overdue_gt_1m,
       COUNT(*) FILTER (WHERE execute_at <= statement_timestamp() - INTERVAL '5 minutes') AS overdue_gt_5m,
       COUNT(*) FILTER (WHERE execute_at <= statement_timestamp() - INTERVAL '30 minutes') AS overdue_gt_30m
FROM deferx_task
WHERE status = 0
  AND execute_at <= statement_timestamp();

-- Q3 到期积压按事件类型 Top 20（event_type 为 BYTEA，展示时按 UTF8 转换）
-- oldest_due_at_utc 显式转为 UTC 的 timestamp（不带时区后缀），不受会话 TimeZone 影响。
SELECT convert_from(event_type, 'UTF8') AS event_type,
       COUNT(*) AS due_count,
       (MIN(execute_at) AT TIME ZONE 'UTC') AS oldest_due_at_utc
FROM deferx_task
WHERE status = 0
  AND execute_at <= statement_timestamp()
GROUP BY event_type
ORDER BY due_count DESC
LIMIT 20;

-- Q4 未来 5 分钟内即将到期量（命中 idx_deferx_task_execute 范围）
SELECT COUNT(*) AS due_within_next_5m,
       COALESCE(EXTRACT(EPOCH FROM (MIN(execute_at) - statement_timestamp()))::bigint, 0) AS seconds_to_next_due
FROM deferx_task
WHERE status = 0
  AND execute_at > statement_timestamp()
  AND execute_at <= statement_timestamp() + INTERVAL '5 minutes';

-- Q5 已过租约仍未回写的处理中行数（命中 idx_deferx_task_lease；等待恢复循环裁决）
-- oldest_expired_for_sec 取 MIN(lease_until)（最早到期、最久未回写的一行），与 Q6 第一行一致。
SELECT COUNT(*) AS expired_lease_backlog,
       COALESCE(EXTRACT(EPOCH FROM (statement_timestamp() - MIN(lease_until)))::bigint, 0) AS oldest_expired_for_sec
FROM deferx_task
WHERE status = 1
  AND lease_until <= statement_timestamp();

-- Q6 已过期租约明细 Top 20（按 lease_until, id 有界排序，命中 idx_deferx_task_lease）
SELECT id AS task_id,
       convert_from(event_type, 'UTF8') AS event_type,
       attempts,
       max_attempts,
       lease_until,
       execution_deadline
FROM deferx_task
WHERE status = 1
  AND lease_until <= statement_timestamp()
ORDER BY lease_until ASC, id ASC
LIMIT 20;

-- Q7 当前处理中任务 Top 20（含尚未过期的租约，按租约到期先后，命中 idx_deferx_task_lease）
SELECT id AS task_id,
       convert_from(event_type, 'UTF8') AS event_type,
       attempts,
       max_attempts,
       claimed_at,
       lease_until,
       execution_deadline
FROM deferx_task
WHERE status = 1
ORDER BY lease_until ASC, id ASC
LIMIT 20;

-- Q8 最近 24 小时最终失败明细 Top 50（命中 idx_deferx_task_finished；last_error 已由 Starter 脱敏限长）
SELECT id AS task_id,
       convert_from(event_type, 'UTF8') AS event_type,
       attempts,
       max_attempts,
       finished_at,
       LEFT(last_error, 200) AS last_error_prefix
FROM deferx_task
WHERE status = 4
  AND finished_at >= statement_timestamp() - INTERVAL '24 hours'
ORDER BY finished_at DESC, id DESC
LIMIT 50;

-- Q9 最近 24 小时各终态数量（SUCCESS=2 / CANCELLED=3 / FAILED=4；按状态范围扫描 finished_at 索引）
SELECT status,
       COUNT(*) AS row_count
FROM deferx_task
WHERE status IN (2, 3, 4)
  AND finished_at >= statement_timestamp() - INTERVAL '24 hours'
GROUP BY status
ORDER BY status;

-- Q10 最近 24 小时最终失败按事件类型 Top 20
SELECT convert_from(event_type, 'UTF8') AS event_type,
       COUNT(*) AS failed_count,
       MAX(finished_at) AS latest_finished_at
FROM deferx_task
WHERE status = 4
  AND finished_at >= statement_timestamp() - INTERVAL '24 hours'
GROUP BY event_type
ORDER BY failed_count DESC
LIMIT 20;

-- Q11 各终态最老 finished_at 原始值（仅作清理欠账线索，不是直接故障判定；不返回行明细）
-- 解读前必须：① 排除配置为 never 永久保留的状态（如 failed-retention=never 时 status=4 永不清理，其最老值变老属预期，不是欠账）；
-- ② 给正常清理间隔 I 与每轮执行耗时 T_round 留余量：应以 oldest_finished_at 持续早于 now - retention - I - T_round（再留观察余量）或趋势持续变老判欠账，
--    而不是瞬时超过 retention 即判故障。缩短保留期不会提高清理吞吐，只会扩大待清理工作量、可能加重欠账。
SELECT status,
       MIN(finished_at) AS oldest_finished_at
FROM deferx_task
WHERE status IN (2, 3, 4)
GROUP BY status
ORDER BY status;

COMMIT;
