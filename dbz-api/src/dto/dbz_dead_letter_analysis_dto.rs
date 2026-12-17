//! 死信问题聚合、证据与重投历史查询 DTO。
//!
//! 所有新增接口均为只读查询，复用“同步死信”权限。时间筛选作用于
//! `last_seen_ms`；重投尝试分页的时间筛选作用于 `create_ms`。

use crate::dic::DeadLetterStatus;
use robotech::api::U64;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

/// 问题组/组内记录的组合筛选条件。
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema, IntoParams)]
#[serde(default, rename_all = "camelCase")]
pub struct DbzDeadLetterGroupQueryDto {
    /// 下游连接器记录 ID
    pub connector_id: Option<U64>,
    /// 连接器名称精确匹配
    pub connector_name: Option<String>,
    /// 原始源 topic 精确匹配
    pub topic: Option<String>,
    /// 失败阶段；DLQ 固定为 sink_write
    pub stage: Option<String>,
    /// 稳定错误码精确匹配
    pub error_code: Option<String>,
    /// 错误族精确匹配
    pub error_family: Option<String>,
    /// 处置状态；组查询表示“组内至少有一条该状态记录”
    pub status: Option<DeadLetterStatus>,
    /// 恢复判定；dbz 当前只支持 unverifiable（无法自动关联下游恢复）
    pub recovery_state: Option<String>,
    /// 证据是否完整
    pub evidence_complete: Option<bool>,
    /// 记录 key 精确匹配
    pub record_key: Option<String>,
    /// 源分区精确匹配
    pub partition: Option<i32>,
    /// 源 offset 精确匹配
    pub offset: Option<i64>,
    /// DLQ topic 精确匹配
    pub dlq_topic: Option<String>,
    /// DLQ 分区精确匹配
    pub dlq_partition: Option<i32>,
    /// DLQ offset 精确匹配
    pub dlq_offset: Option<i64>,
    /// 关键字：连接器、topic、错误码/族、异常类/消息、记录键或归一化原因
    pub keyword: Option<String>,
    /// 最近失败时间下界（毫秒，含）。全局问题组查询不传时默认最近 30 天；
    /// 路径已限定 groupId 的组内记录在 startMs/endMs 都不传时不加时间限制
    pub start_ms: Option<i64>,
    /// 最近失败时间上界（毫秒，含）。全局问题组查询不传时默认当前时间；
    /// 组内记录只要显式传 startMs/endMs 任一边界，就按显式窗口补齐并校验
    pub end_ms: Option<i64>,
    /// 排序，如 lastSeenMs:desc,id:asc；白名单：firstSeenMs/lastSeenMs/eventCount/
    /// recordCount/retryCount/pendingCount/retriedCount/manualHandledCount/discardedCount/id
    #[serde(rename = "_orderBy", alias = "sort")]
    pub _order_by: Option<String>,
    /// 页码，从 1 开始
    #[serde(rename = "_page")]
    pub _page: Option<U64>,
    /// 每页条数，最大 200
    #[serde(rename = "_size")]
    pub _size: Option<U64>,
}

/// 组内记录查询；与组查询共用筛选，但 `groupId` 由路径强制指定。
pub type DbzDeadLetterRecordPageQueryDto = DbzDeadLetterGroupQueryDto;

/// 重投尝试查询。
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema, IntoParams)]
#[serde(default, rename_all = "camelCase")]
pub struct DbzDeadLetterAttemptQueryDto {
    /// 是否返回实际报文快照；默认 false，避免列表携带大报文
    pub include_payload: Option<bool>,
    /// 是否只看成功写回的尝试；失败传 false
    pub success: Option<bool>,
    /// 尝试时间下界（毫秒，含）；startMs/endMs 都不传时返回该组或该死信的完整历史，
    /// 任传一边界则按显式窗口补齐并执行最大 90 天/反向校验
    pub start_ms: Option<i64>,
    /// 尝试时间上界（毫秒，含）；显式窗口规则同 startMs
    pub end_ms: Option<i64>,
    /// 页码，从 1 开始
    #[serde(rename = "_page")]
    pub _page: Option<U64>,
    /// 每页条数，最大 200
    #[serde(rename = "_size")]
    pub _size: Option<U64>,
}

/// 概览查询；计数基于当前保留的全部死信，不受 24 小时窗口限制。
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema, IntoParams)]
#[serde(default, rename_all = "camelCase")]
pub struct DbzDeadLetterOverviewQueryDto {
    /// 下游连接器记录 ID
    pub connector_id: Option<U64>,
    /// 连接器名称
    pub connector_name: Option<String>,
}

/// Connect 当前运行故障查询。
#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema, IntoParams)]
#[serde(default, rename_all = "camelCase")]
pub struct DbzDeadLetterRuntimeFaultQueryDto {
    /// 只查询指定 Connect；不传则查询所有启用的 Connect
    pub kafka_connect_id: Option<U64>,
    /// 只保留指定连接器名称的故障
    pub connector_name: Option<String>,
}
