use robotech::macros::dao;

/// 死信重投尝试 DAO。历史只新增、不更新；唯一键为 dead_letter_id + attempt_no。
#[dao]
pub struct DbzDeadLetterRetryDao;
