-- DeferX V1 空表设计稿（PostgreSQL 15，数据库编码 UTF8）。应用生成 UUIDv7 主键。
-- 两个唯一索引字段均绑定 UTF-8 字节；默认唯一语义允许多行 NULL。
CREATE TABLE deferx_task (
    id UUID PRIMARY KEY,                       -- 创建时生成 UUIDv7，跨重试稳定
    event_type BYTEA NOT NULL CHECK (octet_length(event_type) BETWEEN 1 AND 64),
    business_key VARCHAR(512) NULL CHECK (octet_length(business_key) <= 512),
    active_key BYTEA NULL CHECK (octet_length(active_key) <= 512),
    payload TEXT NOT NULL,                     -- 事件 JSON 文本
    remark VARCHAR(255) NULL,                  -- 写前最多保留 255 个 Unicode 码点

    status SMALLINT NOT NULL CHECK (status BETWEEN 0 AND 4),
    scheduled_at TIMESTAMPTZ (3) NOT NULL,      -- 业务计划时间
    execute_at TIMESTAMPTZ (3) NOT NULL,        -- 下一次允许领取的时间
    attempts INTEGER NOT NULL DEFAULT 0,       -- 已成功领取次数，含首次
    max_attempts INTEGER NOT NULL,             -- 创建时解析的最大领取次数

    claim_token UUID NULL,                     -- 每轮领取独立生成 UUIDv4
    claimed_at TIMESTAMPTZ (3) NULL,
    lease_until TIMESTAMPTZ (3) NULL,
    execution_deadline TIMESTAMPTZ (3) NULL,    -- 续租不能延长本轮上限

    last_error TEXT NULL,                      -- 脱敏并限制长度
    created_at TIMESTAMPTZ (3) NOT NULL,
    updated_at TIMESTAMPTZ (3) NOT NULL,
    finished_at TIMESTAMPTZ (3) NULL,

    -- 0 待执行（含退避），1 处理中，2 成功，3 取消，4 终态失败。
    CONSTRAINT ck_deferx_task_attempts CHECK (
        max_attempts > 0 AND attempts BETWEEN 0 AND max_attempts
        AND (status <> 0 OR attempts < max_attempts)
        AND (status NOT IN (1, 2, 4) OR attempts > 0)
    ),
    CONSTRAINT ck_deferx_task_active CHECK (
        (
            status IN (0, 1) AND finished_at IS NULL
            AND active_key IS NOT DISTINCT FROM
            convert_to(business_key, 'UTF8')
        )
        OR (
            status IN (2, 3, 4) AND finished_at IS NOT NULL
            AND active_key IS NULL
        )
    ),
    CONSTRAINT ck_deferx_task_lease CHECK (
        (
            status = 1 AND claim_token IS NOT NULL AND claimed_at IS NOT NULL
            AND lease_until IS NOT NULL AND execution_deadline IS NOT NULL
            AND claimed_at < lease_until AND lease_until <= execution_deadline
        )
        OR (
            status <> 1 AND claim_token IS NULL AND claimed_at IS NULL
            AND lease_until IS NULL AND execution_deadline IS NULL
        )
    ),
    CONSTRAINT uk_deferx_task_active UNIQUE (event_type, active_key)
);

CREATE INDEX idx_deferx_task_execute ON deferx_task (status, execute_at, id);
CREATE INDEX idx_deferx_task_lease ON deferx_task (status, lease_until, id);
CREATE INDEX idx_deferx_task_finished ON deferx_task (status, finished_at, id);
