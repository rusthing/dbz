use robotech::macros::api_doc;

/// 死信问题组、证据、重投尝试与 Connect 当前运行故障文档。
#[api_doc(
    overview,
    group_page,
    search_group_page,
    group_detail,
    group_records,
    search_group_records,
    group_attempts,
    record_detail,
    record_attempts,
    runtime_faults
)]
pub struct DbzDeadLetterAnalysisApiDoc;
