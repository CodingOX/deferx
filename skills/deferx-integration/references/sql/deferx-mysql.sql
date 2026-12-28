-- DeferX V1 空表设计稿（MySQL 5.7.44 / InnoDB）。应用生成 UUIDv7 主键，按标准字节序绑定。
-- 连接使用 utf8mb4 和严格模式；所有 DATETIME 由写入方按 UTC 毫秒绑定。
-- 5.7 不执行 CHECK；跨列状态约束由 Starter 在条件写入时维护，见同目录设计说明。
CREATE TABLE deferx_task (
    id BINARY(16) NOT NULL COMMENT '创建时生成的 UUIDv7，跨重试稳定',
    event_type VARBINARY(64) NOT NULL COMMENT '事件名称的原始 UTF-8 字节',
    business_key VARCHAR(512) NULL COMMENT '可读业务标识，写前另校验 UTF-8 至多 512 字节',
    active_key VARBINARY(512) NULL COMMENT '有键且活跃时为业务标识字节，终态释放',
    payload LONGTEXT NOT NULL COMMENT '事件 JSON 文本',
    remark VARCHAR(255) NULL COMMENT '可选备注，写前最多保留 255 个 Unicode 码点',

    `status` SMALLINT NOT NULL COMMENT '0 待执行，1 处理中，2 成功，3 取消，4 终态失败',
    scheduled_at DATETIME(3) NOT NULL COMMENT '业务计划时间，不随退避后移',
    execute_at DATETIME(3) NOT NULL COMMENT '下一次允许领取的时间',
    attempts INT NOT NULL DEFAULT 0 COMMENT '已成功领取次数，含首次',
    max_attempts INT NOT NULL COMMENT '创建时解析的最大领取次数',

    claim_token BINARY(16) NULL COMMENT '每轮领取独立生成的 UUIDv4，非业务幂等键',
    claimed_at DATETIME(3) NULL COMMENT '本轮领取时间',
    lease_until DATETIME(3) NULL COMMENT '租约到期即失效，不晚于本轮执行上限',
    execution_deadline DATETIME(3) NULL COMMENT '本轮固定执行上限，续租不延长',

    last_error TEXT NULL COMMENT '最近一次失败摘要，脱敏并限制长度',
    created_at DATETIME(3) NOT NULL COMMENT '创建时间',
    updated_at DATETIME(3) NOT NULL COMMENT '最后更新，包括续租',
    finished_at DATETIME(3) NULL COMMENT '进入终态时间，活跃时为空',

    PRIMARY KEY (id),
    UNIQUE KEY uk_deferx_task_active (event_type, active_key),
    KEY idx_deferx_task_execute (`status`, execute_at, id),
    KEY idx_deferx_task_lease (`status`, lease_until, id),
    KEY idx_deferx_task_finished (`status`, finished_at, id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;
