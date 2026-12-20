//! 死信错误分析只读接口。完整报文/堆栈只在单记录证据详情返回。

use crate::dto::{
    DbzDeadLetterAttemptQueryDto, DbzDeadLetterGroupQueryDto, DbzDeadLetterOverviewQueryDto,
    DbzDeadLetterRuntimeFaultQueryDto,
};
use crate::svc::DbzDeadLetterAnalysisSvc;
use crate::web::ctrl::list_search::{dto_from_query, list_search};
use dbz_api::mo::dbz_dead_letter::Column as DeadLetterColumn;
use dbz_api::mo::dbz_dead_letter_group::Column as GroupColumn;
use crate::vo::{
    DbzDeadLetterAttemptVo, DbzDeadLetterGroupVo, DbzDeadLetterOverviewVo,
    DbzDeadLetterRecordSummaryVo, DbzDeadLetterRuntimeFaultsVo, DbzDeadLetterVo,
};
use std::collections::HashMap;

use axum::debug_handler;
use axum::extract::{Path, Query};
use axum::response::Json;
use robotech::api::{PageRx, Ro, U64};
use robotech::macros::log_call;
use robotech::web::CtrlError;

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/overview",
    params(DbzDeadLetterOverviewQueryDto),
    responses((status = OK, body = Ro<DbzDeadLetterOverviewVo>))
)]
#[debug_handler]
#[log_call]
pub async fn overview(
    Query(dto): Query<DbzDeadLetterOverviewQueryDto>,
) -> Result<Json<Ro<DbzDeadLetterOverviewVo>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::overview(dto).await?))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/group/page",
    params(DbzDeadLetterGroupQueryDto),
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterGroupVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn group_page(
    Query(dto): Query<DbzDeadLetterGroupQueryDto>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterGroupVo>>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::group_page(dto).await?))
}

/// # 问题组分页（表头列筛选口径）
#[utoipa::path(
    get,
    path = "/dbz/dead-letter/search/group/page",
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterGroupVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn search_group_page(
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterGroupVo>>>, CtrlError> {
    let search = list_search::<GroupColumn>(
        &query,
        &[
            GroupColumn::Topic,
            GroupColumn::ConnectorName,
            GroupColumn::Stage,
            GroupColumn::ErrorCode,
            GroupColumn::ErrorFamily,
            GroupColumn::NormalizedReason,
            GroupColumn::Reason,
        ],
    );
    let (page, size) = search.page_size();
    let mut dto: DbzDeadLetterGroupQueryDto = dto_from_query(&query);
    dto._page = Some(U64(page));
    dto._size = Some(U64(size));
    Ok(Json(
        DbzDeadLetterAnalysisSvc::group_page_with_extra(dto, search.condition).await?,
    ))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/group/{id}",
    params(("id" = U64, Path, description = "问题组 ID")),
    responses((status = OK, body = Ro<DbzDeadLetterGroupVo>))
)]
#[debug_handler]
#[log_call]
pub async fn group_detail(
    Path(id): Path<U64>,
) -> Result<Json<Ro<DbzDeadLetterGroupVo>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::group_detail(id).await?))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/group/{id}/records",
    params(("id" = U64, Path, description = "问题组 ID"), DbzDeadLetterGroupQueryDto),
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterRecordSummaryVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn group_records(
    Path(id): Path<U64>,
    Query(dto): Query<DbzDeadLetterGroupQueryDto>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterRecordSummaryVo>>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::record_page(id, dto).await?))
}

/// # 组内记录分页（表头列筛选口径）
#[utoipa::path(
    get,
    path = "/dbz/dead-letter/search/group/{id}/records",
    params(("id" = U64, Path, description = "问题组 ID")),
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterRecordSummaryVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn search_group_records(
    Path(id): Path<U64>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterRecordSummaryVo>>>, CtrlError> {
    let search = list_search::<DeadLetterColumn>(
        &query,
        &[
            DeadLetterColumn::Topic,
            DeadLetterColumn::RecordKey,
            DeadLetterColumn::Reason,
            DeadLetterColumn::FailureDetail,
        ],
    );
    let (page, size) = search.page_size();
    let mut dto: DbzDeadLetterGroupQueryDto = dto_from_query(&query);
    dto._page = Some(U64(page));
    dto._size = Some(U64(size));
    Ok(Json(
        DbzDeadLetterAnalysisSvc::record_page_with_extra(id, dto, search.condition).await?,
    ))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/group/{id}/attempts",
    params(("id" = U64, Path, description = "问题组 ID"), DbzDeadLetterAttemptQueryDto),
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterAttemptVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn group_attempts(
    Path(id): Path<U64>,
    Query(dto): Query<DbzDeadLetterAttemptQueryDto>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterAttemptVo>>>, CtrlError> {
    Ok(Json(
        DbzDeadLetterAnalysisSvc::group_attempts(id, dto).await?,
    ))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/record/{id}",
    params(("id" = U64, Path, description = "死信记录 ID")),
    responses((status = OK, body = Ro<DbzDeadLetterVo>))
)]
#[debug_handler]
#[log_call]
pub async fn record_detail(Path(id): Path<U64>) -> Result<Json<Ro<DbzDeadLetterVo>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::record_detail(id).await?))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/record/{id}/attempts",
    params(("id" = U64, Path, description = "死信记录 ID"), DbzDeadLetterAttemptQueryDto),
    responses((status = OK, body = Ro<PageRx<DbzDeadLetterAttemptVo>>))
)]
#[debug_handler]
#[log_call]
pub async fn record_attempts(
    Path(id): Path<U64>,
    Query(dto): Query<DbzDeadLetterAttemptQueryDto>,
) -> Result<Json<Ro<PageRx<DbzDeadLetterAttemptVo>>>, CtrlError> {
    Ok(Json(
        DbzDeadLetterAnalysisSvc::record_attempts(id, dto).await?,
    ))
}

#[utoipa::path(
    get,
    path = "/dbz/dead-letter/runtime-faults",
    params(DbzDeadLetterRuntimeFaultQueryDto),
    responses((status = OK, body = Ro<DbzDeadLetterRuntimeFaultsVo>))
)]
#[debug_handler]
#[log_call]
pub async fn runtime_faults(
    Query(dto): Query<DbzDeadLetterRuntimeFaultQueryDto>,
) -> Result<Json<Ro<DbzDeadLetterRuntimeFaultsVo>>, CtrlError> {
    Ok(Json(DbzDeadLetterAnalysisSvc::runtime_faults(dto).await?))
}
