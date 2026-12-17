-- dbz 错误分析：问题组、不可变重投尝试、DLQ 证据字段
-- 独立向前迁移；不修改 20261109 历史迁移，不建立跨表/跨服务外键。

ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS group_id INT8 NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS error_code VARCHAR(100) NOT NULL DEFAULT 'legacy';
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS error_family VARCHAR(50) NOT NULL DEFAULT 'legacy';
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS stage VARCHAR(32) NOT NULL DEFAULT 'legacy';
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS normalized_reason TEXT NOT NULL DEFAULT 'legacy';
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS exception_class TEXT NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS exception_message TEXT NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS dlq_topic VARCHAR(255) NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS dlq_partition INT4 NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS dlq_offset INT8 NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS evidence_complete BOOL NOT NULL DEFAULT false;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS payload_truncated BOOL NULL;
ALTER TABLE dbz_dead_letter ADD COLUMN IF NOT EXISTS stacktrace_truncated BOOL NULL;

CREATE TABLE IF NOT EXISTS dbz_dead_letter_group (
   id                   INT8                 NOT NULL,
   fingerprint          VARCHAR(32)          NOT NULL,
   connector_id         INT8                 NOT NULL DEFAULT 0,
   connector_name       VARCHAR(255)         NOT NULL DEFAULT '',
   topic                VARCHAR(255)         NOT NULL,
   stage                VARCHAR(32)          NOT NULL DEFAULT 'sink_write',
   error_code           VARCHAR(100)         NOT NULL DEFAULT 'unknown',
   error_family         VARCHAR(50)          NOT NULL DEFAULT 'unknown',
   normalized_reason    TEXT                 NOT NULL DEFAULT '',
   exception_class      TEXT                 NULL,
   exception_message    TEXT                 NULL,
   reason               TEXT                 NOT NULL DEFAULT '',
   first_seen_ms        INT8                 NOT NULL,
   last_seen_ms         INT8                 NOT NULL,
   event_count          INT8                 NOT NULL DEFAULT 1,
   record_count         INT8                 NOT NULL DEFAULT 1,
   retry_count          INT8                 NOT NULL DEFAULT 0,
   pending_count        INT8                 NOT NULL DEFAULT 0,
   retried_count        INT8                 NOT NULL DEFAULT 0,
   discarded_count      INT8                 NOT NULL DEFAULT 0,
   manual_handled_count INT8                 NOT NULL DEFAULT 0,
   last_retry_ms        INT8                 NULL,
   last_retry_success   BOOL                 NULL,
   last_retry_message   TEXT                 NULL,
   recovery_state       VARCHAR(32)          NOT NULL DEFAULT 'unverifiable',
   evidence_complete    BOOL                 NOT NULL DEFAULT false,
   creater_id           INT8                 NOT NULL DEFAULT 0,
   create_ms            INT8                 NOT NULL,
   updater_id           INT8                 NOT NULL DEFAULT 0,
   update_ms            INT8                 NOT NULL,
   CONSTRAINT PK_DBZ_DEAD_LETTER_GROUP PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS dbz_dead_letter_retry (
   id                   INT8                 NOT NULL,
   dead_letter_id       INT8                 NOT NULL,
   group_id             INT8                 NULL,
   attempt_no           INT4                 NOT NULL,
   operator_id          INT8                 NOT NULL,
   payload_mode         VARCHAR(16)          NOT NULL,
   payload              JSONB                NOT NULL,
   target_topic         VARCHAR(255)         NOT NULL DEFAULT '',
   target_partition     INT4                 NULL,
   success              BOOL                 NOT NULL,
   result_message       TEXT                 NOT NULL DEFAULT '',
   creater_id           INT8                 NOT NULL,
   create_ms            INT8                 NOT NULL,
   updater_id           INT8                 NOT NULL,
   update_ms            INT8                 NOT NULL,
   CONSTRAINT PK_DBZ_DEAD_LETTER_RETRY PRIMARY KEY (id)
);

COMMENT ON TABLE dbz_dead_letter_group IS '死信问题聚合；按连接器/topic/阶段/错误码/错误族/归一化原因稳定归并，弱引用不建外键';
COMMENT ON COLUMN dbz_dead_letter_group.id IS '问题组 ID';
COMMENT ON COLUMN dbz_dead_letter_group.fingerprint IS '稳定归并指纹：长度前缀 canonical 文本的 MD5（32 位小写十六进制）';
COMMENT ON COLUMN dbz_dead_letter_group.connector_id IS '下游连接器记录 ID；未归属为 0';
COMMENT ON COLUMN dbz_dead_letter_group.connector_name IS '产生死信的连接器名';
COMMENT ON COLUMN dbz_dead_letter_group.topic IS '原始源 topic';
COMMENT ON COLUMN dbz_dead_letter_group.stage IS '失败阶段；DLQ 新记录为 sink_write，历史无法确认时为 legacy';
COMMENT ON COLUMN dbz_dead_letter_group.error_code IS '稳定错误码；历史回填为 legacy';
COMMENT ON COLUMN dbz_dead_letter_group.error_family IS '错误族：transport_timeout/data_format/field_validation/constraint_violation/serialization/connection_config/downstream_business/unknown/legacy';
COMMENT ON COLUMN dbz_dead_letter_group.normalized_reason IS '去除独立数字、UUID、长 hex、SQL 字面量和坐标后的归并原因；原始消息独立保存';
COMMENT ON COLUMN dbz_dead_letter_group.exception_class IS '最近一条死信的异常类名；缺失为空';
COMMENT ON COLUMN dbz_dead_letter_group.exception_message IS '最近一条死信的异常消息原文；缺失为空';
COMMENT ON COLUMN dbz_dead_letter_group.reason IS '给人看的错误摘要/处置建议，不替代异常原文';
COMMENT ON COLUMN dbz_dead_letter_group.first_seen_ms IS '组内死信首次发生时间（毫秒）';
COMMENT ON COLUMN dbz_dead_letter_group.last_seen_ms IS '组内死信最近发生时间（毫秒）';
COMMENT ON COLUMN dbz_dead_letter_group.event_count IS 'DLQ 失败事件数；每条死信事实计一次，不等同不同数据实例数';
COMMENT ON COLUMN dbz_dead_letter_group.record_count IS '不同数据实例数：优先非空 record_key，否则使用连接器/源 topic/分区/offset';
COMMENT ON COLUMN dbz_dead_letter_group.retry_count IS '不可变人工重投尝试总数，包含成功与失败';
COMMENT ON COLUMN dbz_dead_letter_group.pending_count IS '待处理死信记录数';
COMMENT ON COLUMN dbz_dead_letter_group.retried_count IS '已写回源 topic、等待再次处理的记录数；不代表下游已恢复';
COMMENT ON COLUMN dbz_dead_letter_group.discarded_count IS '已废弃记录数';
COMMENT ON COLUMN dbz_dead_letter_group.manual_handled_count IS '已人工处理记录数';
COMMENT ON COLUMN dbz_dead_letter_group.last_retry_ms IS '最近一次重投尝试时间；无尝试为空';
COMMENT ON COLUMN dbz_dead_letter_group.last_retry_success IS '最近一次重投是否成功写回；不代表业务恢复';
COMMENT ON COLUMN dbz_dead_letter_group.last_retry_message IS '最近一次重投结果消息';
COMMENT ON COLUMN dbz_dead_letter_group.recovery_state IS '恢复判定：dbz 无下游成功回执，固定 unverifiable；不得由重投成功推断 recovered';
COMMENT ON COLUMN dbz_dead_letter_group.evidence_complete IS '组内全部死信证据完整时为 true；历史回填为 false';
COMMENT ON COLUMN dbz_dead_letter_group.creater_id IS '创建者 ID；迁移回填为 0';
COMMENT ON COLUMN dbz_dead_letter_group.create_ms IS '创建时间戳（毫秒）';
COMMENT ON COLUMN dbz_dead_letter_group.updater_id IS '更新者 ID；系统聚合为 0';
COMMENT ON COLUMN dbz_dead_letter_group.update_ms IS '更新时间戳（毫秒）';

COMMENT ON TABLE dbz_dead_letter_retry IS '不可变人工重投尝试历史；每次实际写回尝试一行，不覆盖旧记录，弱引用不建外键';
COMMENT ON COLUMN dbz_dead_letter_retry.id IS '尝试记录 ID';
COMMENT ON COLUMN dbz_dead_letter_retry.dead_letter_id IS '死信记录 ID；弱引用 dbz_dead_letter.id';
COMMENT ON COLUMN dbz_dead_letter_retry.group_id IS '尝试时的问题组 ID；无法归组时为空';
COMMENT ON COLUMN dbz_dead_letter_retry.attempt_no IS '同一死信内从 1 递增的尝试序号，与 dead_letter_id 组成唯一键';
COMMENT ON COLUMN dbz_dead_letter_retry.operator_id IS '重投操作人 ID';
COMMENT ON COLUMN dbz_dead_letter_retry.payload_mode IS '报文模式：original=原始报文，modified=修改后的报文';
COMMENT ON COLUMN dbz_dead_letter_retry.payload IS '本次实际发送的报文快照（JSONB；非 JSON 原文使用 __raw_utf8 包装）';
COMMENT ON COLUMN dbz_dead_letter_retry.target_topic IS '重投目标源 topic；无法确定时为空串并记录失败';
COMMENT ON COLUMN dbz_dead_letter_retry.target_partition IS '重投目标源分区；无法确定时为空，不伪造 0';
COMMENT ON COLUMN dbz_dead_letter_retry.success IS '是否成功写回源 topic；不代表下游处理或业务恢复成功';
COMMENT ON COLUMN dbz_dead_letter_retry.result_message IS '完整写回结果或错误消息';
COMMENT ON COLUMN dbz_dead_letter_retry.creater_id IS '创建者 ID，等于操作人';
COMMENT ON COLUMN dbz_dead_letter_retry.create_ms IS '尝试时间戳（毫秒）';
COMMENT ON COLUMN dbz_dead_letter_retry.updater_id IS '更新者 ID；历史不可变，等于操作人';
COMMENT ON COLUMN dbz_dead_letter_retry.update_ms IS '更新时间戳（毫秒），等于创建时间';

COMMENT ON COLUMN dbz_dead_letter.group_id IS '归因问题组 ID；分析写入降级时可为空，不影响死信主流程';
COMMENT ON COLUMN dbz_dead_letter.error_code IS '稳定错误码；无法识别为 unknown，历史回填为 legacy';
COMMENT ON COLUMN dbz_dead_letter.error_family IS '错误族；无法识别为 unknown，历史回填为 legacy';
COMMENT ON COLUMN dbz_dead_letter.stage IS '失败阶段；DLQ 新记录为 sink_write，历史无法确认时为 legacy';
COMMENT ON COLUMN dbz_dead_letter.normalized_reason IS '归一化异常原因，用于稳定指纹；原始异常消息保存在 exception_message/failure_detail';
COMMENT ON COLUMN dbz_dead_letter.exception_class IS 'DLQ 异常类名（__connect.errors.exception.class.name 原值）；历史无法解析时为空';
COMMENT ON COLUMN dbz_dead_letter.exception_message IS 'DLQ 异常消息（__connect.errors.exception.message 原值）；历史无法解析时为空';
COMMENT ON COLUMN dbz_dead_letter.dlq_topic IS '本条 DLQ 记录所在 topic，不是原始源 topic；历史无法解析时为空';
COMMENT ON COLUMN dbz_dead_letter.dlq_partition IS '本条 DLQ 记录分区；历史无法解析时为空，不伪造 0';
COMMENT ON COLUMN dbz_dead_letter.dlq_offset IS '本条 DLQ 记录 offset；历史无法解析时为空，不伪造 0';
COMMENT ON COLUMN dbz_dead_letter.evidence_complete IS '异常类/堆栈/源坐标等证据是否完整；历史回填显式置 false';
COMMENT ON COLUMN dbz_dead_letter.payload_truncated IS '原始报文是否超过 max_evidence_chars 被截断；历史未知为 NULL；true 时禁止直接重投不完整快照';
COMMENT ON COLUMN dbz_dead_letter.stacktrace_truncated IS '异常堆栈是否超过 max_evidence_chars 被截断；历史未知为 NULL';

CREATE UNIQUE INDEX IF NOT EXISTS ux_dbz_dead_letter_group_fingerprint
    ON dbz_dead_letter_group (fingerprint);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_dimensions
    ON dbz_dead_letter_group (connector_name, topic, stage, error_code, error_family);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_last_seen
    ON dbz_dead_letter_group (last_seen_ms DESC, id DESC);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_status
    ON dbz_dead_letter_group (pending_count, retried_count, manual_handled_count, discarded_count);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dbz_dead_letter_retry_attempt
    ON dbz_dead_letter_retry (dead_letter_id, attempt_no);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_retry_group_create
    ON dbz_dead_letter_retry (group_id, create_ms DESC, id DESC);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_id
    ON dbz_dead_letter (group_id);
CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_analysis_filter
    ON dbz_dead_letter (connector_name, error_family, error_code, status, last_seen_ms DESC, id DESC);

-- 尽力解析旧 failure_detail；只补分析证据字段，绝不解析或覆盖人工处置字段。
UPDATE dbz_dead_letter
SET exception_class = NULLIF(substring(failure_detail FROM '异常类: ([^' || chr(10) || ']*)'), ''),
    exception_message = NULLIF(substring(failure_detail FROM '异常消息: ([^' || chr(10) || ']*)'), ''),
    dlq_topic = NULLIF(substring(failure_detail FROM 'Kafka Connect DLQ<([^:>]+):'), ''),
    dlq_partition = NULLIF(substring(failure_detail FROM 'Kafka Connect DLQ<[^:>]+:([0-9]+):'), '')::INT4,
    dlq_offset = NULLIF(substring(failure_detail FROM 'Kafka Connect DLQ<[^:>]+:[0-9]+:([0-9]+)>'), '')::INT8
WHERE exception_class IS NULL
  AND failure_detail LIKE 'Kafka Connect DLQ<%';

-- 历史行可能来自旧 Source DLQ，不能统一伪造成 sink_write。
UPDATE dbz_dead_letter
SET stage = CASE WHEN connector_type = 2 THEN 'sink_write' ELSE 'legacy' END
WHERE stage = 'legacy';

-- 历史回填专用序列：不复用死信 ID，也不使用负数。IF NOT EXISTS 保证重跑不重建；
-- 不 DROP，避免后续迁移/重跑依赖被破坏。
CREATE SEQUENCE IF NOT EXISTS dbz_dead_letter_group_migration_id_seq
    AS INT8
    INCREMENT BY 1
    MINVALUE 1
    NO MAXVALUE
    NO CYCLE;

COMMENT ON SEQUENCE dbz_dead_letter_group_migration_id_seq IS
    'dbz_dead_letter_group 历史回填专用正整数 ID 序列；不随清理 DROP，运行时新组仍使用 ID worker';

-- 若旧版回填已写入较小 ID，或运行时已产生较大的雪花 ID，则把序列上调到现有最大值。
-- GREATEST 保证重跑只上调、不回落；is_called=true 使下一次 nextval 严格大于该值。
SELECT setval(
    'dbz_dead_letter_group_migration_id_seq',
    GREATEST(
        GREATEST(1, (SELECT last_value FROM dbz_dead_letter_group_migration_id_seq)),
        (SELECT COALESCE(MAX(id), 0) FROM dbz_dead_letter_group)
    ),
    true
);

-- 只为 group_id IS NULL 的事实创建组。MD5 canonical 与 Rust error_fingerprint 一致：
-- 每个字段依次为“字节长度:值;”，避免分隔符碰撞。
INSERT INTO dbz_dead_letter_group (
    id, fingerprint, connector_id, connector_name, topic, stage, error_code,
    error_family, normalized_reason, exception_class, exception_message, reason,
    first_seen_ms, last_seen_ms, event_count, record_count, retry_count,
    pending_count, retried_count, discarded_count, manual_handled_count,
    recovery_state, evidence_complete, creater_id, create_ms, updater_id, update_ms
)
SELECT
    nextval('dbz_dead_letter_group_migration_id_seq'),
    fp.fingerprint,
    d.connector_id,
    d.connector_name,
    d.topic,
    d.stage,
    d.error_code,
    d.error_family,
    d.normalized_reason,
    NULL, NULL,
    '历史死信已尽力归并；异常分类与原始上下文请查看记录详情',
    MIN(d.first_seen_ms), MAX(d.last_seen_ms), COUNT(*),
    COUNT(DISTINCT CASE
        WHEN NULLIF(d.record_key, '') IS NOT NULL THEN 'k:' || d.record_key
        ELSE 'c:' || d.connector_name || ':' || d.connector_id || ':' || d.topic || ':' ||
             COALESCE(d.partition, -1) || ':' || COALESCE(d."offset", -1)
    END),
    0, 0, 0, 0, 0,
    'unverifiable', false, 0,
    (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::INT8,
    0,
    (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::INT8
FROM dbz_dead_letter d
CROSS JOIN LATERAL (
    SELECT string_agg(part, '' ORDER BY ord) AS canonical
    FROM (
        SELECT ord, octet_length(value)::TEXT || ':' || value || ';' AS part
        FROM (VALUES
            (1, d.connector_id::TEXT), (2, d.connector_name), (3, d.topic),
            (4, d.stage), (5, d.error_code), (6, d.error_family), (7, d.normalized_reason)
        ) AS v(ord, value)
    ) p
) canonical
CROSS JOIN LATERAL (SELECT md5(canonical.canonical) AS fingerprint) fp
WHERE d.group_id IS NULL
GROUP BY d.connector_id, d.connector_name, d.topic, d.stage, d.error_code,
         d.error_family, d.normalized_reason, fp.fingerprint
-- 只容忍稳定指纹并发冲突；主键/非预期约束错误必须暴露，不能静默吞掉。
ON CONFLICT (fingerprint) DO NOTHING;

-- 已存在同指纹组时不重复创建；只补弱关联，不覆盖任何人工字段。
UPDATE dbz_dead_letter d
SET group_id = g.id
FROM dbz_dead_letter_group g
WHERE d.group_id IS NULL
  AND g.fingerprint = md5(
        octet_length(d.connector_id::TEXT)::TEXT || ':' || d.connector_id::TEXT || ';' ||
        octet_length(d.connector_name)::TEXT || ':' || d.connector_name || ';' ||
        octet_length(d.topic)::TEXT || ':' || d.topic || ';' ||
        octet_length(d.stage)::TEXT || ':' || d.stage || ';' ||
        octet_length(d.error_code)::TEXT || ':' || d.error_code || ';' ||
        octet_length(d.error_family)::TEXT || ':' || d.error_family || ';' ||
        octet_length(d.normalized_reason)::TEXT || ':' || d.normalized_reason || ';'
      );

-- 从事实重算计数；可重复执行，不改变死信状态/处理人/备注/待投报文。
UPDATE dbz_dead_letter_group g
SET event_count = stats.event_count,
    record_count = stats.record_count,
    pending_count = stats.pending_count,
    retried_count = stats.retried_count,
    discarded_count = stats.discarded_count,
    manual_handled_count = stats.manual_handled_count,
    first_seen_ms = stats.first_seen_ms,
    last_seen_ms = stats.last_seen_ms,
    evidence_complete = stats.evidence_complete,
    exception_class = stats.exception_class,
    exception_message = stats.exception_message,
    update_ms = (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::INT8
FROM (
    SELECT
        d.group_id,
        COUNT(*) AS event_count,
        COUNT(DISTINCT CASE
            WHEN NULLIF(d.record_key, '') IS NOT NULL THEN 'k:' || d.record_key
            ELSE 'c:' || d.connector_name || ':' || d.connector_id || ':' || d.topic || ':' ||
                 COALESCE(d.partition, -1) || ':' || COALESCE(d."offset", -1)
        END) AS record_count,
        COUNT(*) FILTER (WHERE d.status = 0) AS pending_count,
        COUNT(*) FILTER (WHERE d.status = 1) AS retried_count,
        COUNT(*) FILTER (WHERE d.status = 2) AS discarded_count,
        COUNT(*) FILTER (WHERE d.status = 3) AS manual_handled_count,
        MIN(d.first_seen_ms) AS first_seen_ms,
        MAX(d.last_seen_ms) AS last_seen_ms,
        BOOL_AND(d.evidence_complete) AS evidence_complete,
        (ARRAY_AGG(d.exception_class ORDER BY d.last_seen_ms DESC, d.id DESC) FILTER (WHERE d.exception_class IS NOT NULL))[1] AS exception_class,
        (ARRAY_AGG(d.exception_message ORDER BY d.last_seen_ms DESC, d.id DESC) FILTER (WHERE d.exception_message IS NOT NULL))[1] AS exception_message
    FROM dbz_dead_letter d
    WHERE d.group_id IS NOT NULL
    GROUP BY d.group_id
) stats
WHERE g.id = stats.group_id;

UPDATE dbz_dead_letter_group g
SET retry_count = stats.retry_count
FROM (
    SELECT r.group_id, COUNT(*) AS retry_count
    FROM dbz_dead_letter_retry r
    WHERE r.group_id IS NOT NULL
    GROUP BY r.group_id
) stats
WHERE g.id = stats.group_id;

UPDATE dbz_dead_letter_group g
SET last_retry_ms = latest.last_retry_ms,
    last_retry_success = latest.last_retry_success,
    last_retry_message = latest.last_retry_message
FROM (
    SELECT DISTINCT ON (d.group_id)
        d.group_id, d.last_retry_ms, d.last_retry_success, d.last_retry_message
    FROM dbz_dead_letter d
    WHERE d.group_id IS NOT NULL AND d.last_retry_ms IS NOT NULL
    ORDER BY d.group_id, d.last_retry_ms DESC, d.update_ms DESC, d.id DESC
) latest
WHERE g.id = latest.group_id;

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_retry_dead_letter_create
    ON dbz_dead_letter_retry (dead_letter_id, create_ms DESC, id DESC);
