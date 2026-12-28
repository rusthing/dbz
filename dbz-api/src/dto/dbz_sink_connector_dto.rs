//! # 下游连接器 DTO
//!
//! 下游（sink）连接器把 Kafka 中的变更写入目标存储。它通过 `source_connector_id`
//! 归属于某个上游连接器（一条上游可挂多条下游），通过 `kafka_connect_id` 指定
//! 运行它的 Kafka Connect 集群。两者相互独立：下游可以与上游在同一台集群上，
//! 也可以在不同集群上（对接的是同一个 Kafka 即可）。

use crate::dic::ConnectorRunStatus;
use robotech::macros::crud_dto;

#[crud_dto]
pub struct DbzSinkConnectorDto {
    /// 上游连接器ID
    /// @values
    pub source_connector_id: u64,
    /// Kafka Connect ID
    /// @values
    pub kafka_connect_id: u64,
    /// 名称
    /// @len 1..=50
    pub name: String,
    /// 连接器名称
    /// @len 1..=50
    pub connector_name: String,
    /// 连接器配置（JSON）
    /// @len 1..
    pub connector_config: String,
    /// 运行状态
    #[db_default]
    pub run_status: ConnectorRunStatus,
    /// 检查结论（失败原因，由健康检查回写；成功时为空）
    ///
    /// 只为了让检查把「为什么失败」留下来给人看，不参与业务判断。
    /// @len 0..=500
    pub run_msg: Option<String>,
    /// 备注
    /// @len 0..=50
    pub remark: Option<String>,
    /// 启用
    #[db_default]
    pub enabled: bool,
    /// 检测不一致标记（由 Connect 卡片检测写入，不从编辑表单维护）
    #[db_default]
    pub inconsistent: bool,
    /// 检测不一致时的脱敏对比快照（由检测/同步写入，不从编辑表单维护）
    #[db_default]
    pub inconsistent_detail: Option<String>,
}
