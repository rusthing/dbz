-- 每个死信的已分配重投序号。retry 历史会按保留期清理，不能用剩余行 COUNT/MAX 发号。
-- 独立向前迁移：不修改 20261215064548_error-analysis.sql，也不新增索引或外键。

ALTER TABLE dbz_dead_letter
    ADD COLUMN IF NOT EXISTS last_attempt_no INT4 NOT NULL DEFAULT 0;

COMMENT ON COLUMN dbz_dead_letter.last_attempt_no IS
    '已分配的最大重投尝试序号；独立于可清理的 retry 行，删除历史后也不复用，允许历史插入失败留下序号空洞';

-- 从已有历史恢复计数。只上调、不回落：重跑迁移不会覆盖运行时已经分配的更大序号。
UPDATE dbz_dead_letter d
SET last_attempt_no = stats.max_attempt_no
FROM (
    SELECT dead_letter_id, MAX(attempt_no) AS max_attempt_no
    FROM dbz_dead_letter_retry
    GROUP BY dead_letter_id
) stats
WHERE d.id = stats.dead_letter_id
  AND d.last_attempt_no < stats.max_attempt_no;
