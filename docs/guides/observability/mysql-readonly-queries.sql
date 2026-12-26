-- DeferX 只读运维查询（MySQL 5.7.44 / 8.0，InnoDB）
--
-- 安全约定：
--   * 仅包含 SELECT，且运行在 START TRANSACTION READ ONLY 中；建议使用只读监控账号并设置语句超时（如 max_execution_time）。
--   * 时间列 DATETIME(3) 按 UTC 墙钟由应用写入，因此统一用 UTC_TIMESTAMP(3) 比较，不受会话 time_zone 影响。
--   * 结果刻意不返回 payload、business_key、remark、claim_token 或原始异常；task_id_hex 为内部任务 ID（UUIDv7）的 32 位十六进制。
--     MySQL 8.0 可将 LOWER(HEX(id)) 换成 BIN_TO_UUID(id) 以显示带连字符的 UUID 文本。
--   * 明细查询均带 LIMIT；COUNT/GROUP BY 只扫描对应状态/时间索引范围，大表请低频运行并放到只读实例。
--   * 索引依据 docs/sql/deferx-mysql.sql：idx_deferx_task_execute(status, execute_at, id)、
--     idx_deferx_task_lease(status, lease_until, id)、idx_deferx_task_finished(status, finished_at, id)。

START TRANSACTION READ ONLY;

-- Q1 到期未领取积压：总数 + 最老到期行已过期秒数（命中 idx_deferx_task_execute）
SELECT COUNT(*) AS due_backlog,
       COALESCE(TIMESTAMPDIFF(SECOND, MIN(execute_at), UTC_TIMESTAMP(3)), 0) AS oldest_due_lag_sec
FROM deferx_task
WHERE status = 0
  AND execute_at <= UTC_TIMESTAMP(3);

-- Q2 积压老化分桶（命中 idx_deferx_task_execute；无积压时各桶为 0）
SELECT COUNT(*) AS due_backlog,
       COALESCE(SUM(execute_at <= UTC_TIMESTAMP(3) - INTERVAL 1 MINUTE), 0) AS overdue_gt_1m,
       COALESCE(SUM(execute_at <= UTC_TIMESTAMP(3) - INTERVAL 5 MINUTE), 0) AS overdue_gt_5m,
       COALESCE(SUM(execute_at <= UTC_TIMESTAMP(3) - INTERVAL 30 MINUTE), 0) AS overdue_gt_30m
FROM deferx_task
WHERE status = 0
  AND execute_at <= UTC_TIMESTAMP(3);

-- Q3 到期积压按事件类型 Top 20（仅扫描到期索引范围；event_type 为 UTF-8 字节列，展示时转换）
SELECT CONVERT(event_type USING utf8mb4) AS event_type,
       COUNT(*) AS due_count,
       MIN(execute_at) AS oldest_due_at_utc
FROM deferx_task
WHERE status = 0
  AND execute_at <= UTC_TIMESTAMP(3)
GROUP BY event_type
ORDER BY due_count DESC
LIMIT 20;

-- Q4 未来 5 分钟内即将到期量（命中 idx_deferx_task_execute 范围）
SELECT COUNT(*) AS due_within_next_5m,
       COALESCE(TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(3), MIN(execute_at)), 0) AS seconds_to_next_due
FROM deferx_task
WHERE status = 0
  AND execute_at > UTC_TIMESTAMP(3)
  AND execute_at <= UTC_TIMESTAMP(3) + INTERVAL 5 MINUTE;

-- Q5 已过租约仍未回写的处理中行数（命中 idx_deferx_task_lease；等待恢复循环裁决）
-- oldest_expired_for_sec 取 MIN(lease_until)（最早到期、最久未回写的一行），与 Q6 第一行一致。
SELECT COUNT(*) AS expired_lease_backlog,
       COALESCE(TIMESTAMPDIFF(SECOND, MIN(lease_until), UTC_TIMESTAMP(3)), 0) AS oldest_expired_for_sec
FROM deferx_task
WHERE status = 1
  AND lease_until <= UTC_TIMESTAMP(3);

-- Q6 已过期租约明细 Top 20（按 lease_until, id 有界排序，命中 idx_deferx_task_lease）
SELECT LOWER(HEX(id)) AS task_id_hex,
       CONVERT(event_type USING utf8mb4) AS event_type,
       attempts,
       max_attempts,
       lease_until,
       execution_deadline
FROM deferx_task
WHERE status = 1
  AND lease_until <= UTC_TIMESTAMP(3)
ORDER BY lease_until ASC, id ASC
LIMIT 20;

-- Q7 当前处理中任务 Top 20（含尚未过期的租约，按租约到期先后，命中 idx_deferx_task_lease）
SELECT LOWER(HEX(id)) AS task_id_hex,
       CONVERT(event_type USING utf8mb4) AS event_type,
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
SELECT LOWER(HEX(id)) AS task_id_hex,
       CONVERT(event_type USING utf8mb4) AS event_type,
       attempts,
       max_attempts,
       finished_at,
       LEFT(last_error, 200) AS last_error_prefix
FROM deferx_task
WHERE status = 4
  AND finished_at >= UTC_TIMESTAMP(3) - INTERVAL 24 HOUR
ORDER BY finished_at DESC, id DESC
LIMIT 50;

-- Q9 最近 24 小时各终态数量（SUCCESS=2 / CANCELLED=3 / FAILED=4；按状态范围扫描 finished_at 索引）
SELECT status,
       COUNT(*) AS row_count
FROM deferx_task
WHERE status IN (2, 3, 4)
  AND finished_at >= UTC_TIMESTAMP(3) - INTERVAL 24 HOUR
GROUP BY status
ORDER BY status;

-- Q10 最近 24 小时最终失败按事件类型 Top 20
SELECT CONVERT(event_type USING utf8mb4) AS event_type,
       COUNT(*) AS failed_count,
       MAX(finished_at) AS latest_finished_at
FROM deferx_task
WHERE status = 4
  AND finished_at >= UTC_TIMESTAMP(3) - INTERVAL 24 HOUR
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
