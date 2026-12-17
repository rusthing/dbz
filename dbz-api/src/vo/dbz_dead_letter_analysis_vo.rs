//! 死信问题组、重投尝试与 Connect 当前运行故障 VO。

use crate::dic::{DeadLetterFailureCategory, DeadLetterFailureSubtype, DeadLetterStatus};
use robotech::api::U64;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// 问题组摘要/详情。列表不包含原始报文与完整堆栈。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzDeadLetterGroupVo {
    pub id: U64,
    pub fingerprint: String,
    pub connector_id: U64,
    pub connector_name: String,
    pub topic: String,
    pub stage: String,
    pub error_code: String,
    pub error_family: String,
    pub normalized_reason: String,
    pub exception_class: Option<String>,
    pub exception_message: Option<String>,
    /// 给人看的处置建议/错误摘要
    pub reason: String,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    /// DLQ 失败事件数（每条死信事实一次）
    pub event_count: u64,
    /// 不同数据实例数（优先 record_key，否则源 Kafka 坐标）
    pub record_count: u64,
    /// 不可变重投尝试总数
    pub retry_count: u64,
    pub pending_count: u64,
    /// 已写回、等待再次处理的记录数；不等于下游已恢复
    pub retried_count: u64,
    pub discarded_count: u64,
    pub manual_handled_count: u64,
    pub last_retry_ms: Option<i64>,
    pub last_retry_success: Option<bool>,
    pub last_retry_message: Option<String>,
    /// 固定为 unverifiable：dbz 没有下游成功回执
    pub recovery_state: String,
    pub evidence_complete: bool,
}

/// 组内记录摘要；完整报文和堆栈只在单记录详情中返回。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzDeadLetterRecordSummaryVo {
    pub id: U64,
    pub group_id: Option<U64>,
    pub connector_id: U64,
    pub connector_name: String,
    pub topic: String,
    pub record_key: String,
    pub partition: Option<i32>,
    pub offset: Option<i64>,
    pub error_code: String,
    pub error_family: String,
    pub exception_class: Option<String>,
    pub exception_message: Option<String>,
    pub dlq_topic: Option<String>,
    pub dlq_partition: Option<i32>,
    pub dlq_offset: Option<i64>,
    pub evidence_complete: bool,
    pub payload_truncated: Option<bool>,
    pub stacktrace_truncated: Option<bool>,
    pub failure_category: DeadLetterFailureCategory,
    pub failure_subtype: DeadLetterFailureSubtype,
    pub can_edit_payload: bool,
    pub reason: String,
    pub status: DeadLetterStatus,
    pub last_retry_success: Option<bool>,
    pub last_retry_ms: Option<i64>,
    pub last_retry_message: Option<String>,
    /// 兼容旧页面；新接口以 attempts 历史为准
    pub retry_count: u32,
    pub first_seen_ms: i64,
    pub last_seen_ms: i64,
    pub handled_by: Option<U64>,
    pub handled_ms: Option<i64>,
    pub remark: Option<String>,
}

/// 一次不可变重投尝试。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzDeadLetterAttemptVo {
    pub id: U64,
    pub dead_letter_id: U64,
    pub group_id: Option<U64>,
    pub attempt_no: u32,
    pub operator_id: U64,
    /// original / modified
    pub payload_mode: String,
    /// 实际发送的报文；仅 includePayload=true 时返回
    #[schema(value_type = Option<Object>)]
    pub payload: Option<serde_json::Value>,
    pub target_topic: String,
    pub target_partition: Option<i32>,
    /// 仅表示写回源 topic 成功/失败，不表示业务恢复
    pub success: bool,
    pub result_message: String,
    pub create_ms: i64,
}

/// 错误分析概览。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzDeadLetterOverviewVo {
    pub generated_at_ms: i64,
    pub last24h_start_ms: i64,
    /// 当前保留的问题组数
    pub group_count: u64,
    /// 组内仍有待处理记录的问题组数
    pub pending_group_count: u64,
    /// 当前保留的死信记录/数据实例数
    pub record_count: u64,
    /// 最近 24 小时首次出现的 DLQ 事件数
    pub last24h_event_count: u64,
    pub pending_count: u64,
    /// 已写回、等待再次处理，不是“已恢复”
    pub retried_count: u64,
    pub discarded_count: u64,
    pub manual_handled_count: u64,
    pub retry_attempt_count: u64,
    /// 无法自动关联下游成功回执的问题组数
    pub unverifiable_recovery_group_count: u64,
    pub evidence_incomplete_group_count: u64,
    /// 按待处理数、最近发生时间排序的高频/优先问题
    pub top_groups: Vec<DbzDeadLetterGroupVo>,
}

/// 单台 Connect 的当前运行状态与故障。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzConnectRuntimeFaultsVo {
    pub kafka_connect_id: U64,
    pub kafka_connect_name: String,
    /// false 表示该 Connect 查询失败或被禁用，不代表没有运行故障
    pub available: bool,
    pub message: Option<String>,
    pub faults: Vec<DbzConnectRuntimeFaultVo>,
}

/// 连接器或任务的当前异常；不持久化。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzConnectRuntimeFaultVo {
    pub connector_name: String,
    /// 本地纳管 ID；未匹配时为空，不伪造 0
    pub connector_id: Option<U64>,
    /// source / sink / unknown
    pub connector_type: String,
    /// connector / task
    pub scope: String,
    pub task_id: Option<u32>,
    pub worker_id: Option<String>,
    pub state: String,
    /// Connect 返回的完整 trace；未返回时为空，不编造
    pub trace: Option<String>,
    /// trace 首行摘要
    pub trace_summary: Option<String>,
}

/// 所有 Connect 的运行故障响应。单台不可用不影响其它 Connect 或 DLQ 查询。
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DbzDeadLetterRuntimeFaultsVo {
    pub checked_ms: i64,
    pub fault_count: u64,
    pub unavailable_connect_count: u64,
    pub connects: Vec<DbzConnectRuntimeFaultsVo>,
}
