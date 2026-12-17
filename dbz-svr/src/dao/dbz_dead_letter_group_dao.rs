use robotech::macros::dao;

/// 死信问题组 DAO；稳定指纹由服务层计算，唯一约束兜底并发创建。
#[dao]
pub struct DbzDeadLetterGroupDao;
