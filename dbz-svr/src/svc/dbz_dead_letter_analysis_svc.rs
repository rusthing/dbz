//! 死信错误分析：问题组聚合、证据查询、重投历史与 Connect 当前运行故障。
//!
//! 写入钩子是尽力而为的附加分析能力：调用方已完成的死信入库、Kafka 写回或人工
//! 处置不因本模块失败而回滚。查询接口则明确返回数据库错误，不伪造空结果。

use crate::dao::{DbzDeadLetterGroupDao, DbzDeadLetterRetryDao};
use crate::dic::{DeadLetterStatus, KafkaConnectorStatus};
use crate::dto::{
    DbzDeadLetterAttemptQueryDto, DbzDeadLetterGroupQueryDto, DbzDeadLetterOverviewQueryDto,
    DbzDeadLetterRuntimeFaultQueryDto,
};
use crate::mo::dbz_dead_letter::{
    Column as DeadLetterColumn, Entity as DeadLetterEntity, Model as DeadLetterModel,
};
use crate::mo::dbz_dead_letter_group::{
    ActiveModel as GroupActiveModel, Column as GroupColumn, Entity as GroupEntity,
    Model as GroupModel,
};
use crate::mo::dbz_dead_letter_retry::{
    ActiveModel as RetryActiveModel, Column as RetryColumn, Entity as RetryEntity,
    Model as RetryModel,
};
use crate::mo::dbz_kafka_connect::{
    Column as ConnectColumn, Entity as ConnectEntity, Model as ConnectModel,
};
use crate::mo::dbz_sink_connector::{Column as SinkColumn, Entity as SinkEntity};
use crate::mo::dbz_source_connector::{Column as SourceColumn, Entity as SourceEntity};
use crate::svc::dbz_dead_letter_svc::{DbzDeadLetterSvc, to_vo as dead_letter_to_vo};
use crate::utils::{KafkaConnectorUtils, error_fingerprint, normalize_url, trace_head};
use crate::vo::{
    DbzConnectRuntimeFaultVo, DbzConnectRuntimeFaultsVo, DbzDeadLetterAttemptVo,
    DbzDeadLetterGroupVo, DbzDeadLetterOverviewVo, DbzDeadLetterRecordSummaryVo,
    DbzDeadLetterRuntimeFaultsVo, DbzDeadLetterVo,
};
use anyhow::anyhow;
use robotech::api::{PageRx, Ro, U64};
use robotech::db::get_db_conn;
use robotech::keyword::{LIKE_ESCAPE_CHAR, like_patterns};
use robotech::svc::SvcError;
use sea_orm::sea_query::extension::postgres::PgExpr;
use sea_orm::sea_query::{Expr, LikeExpr, OnConflict, SelectStatement};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseBackend, DatabaseConnection,
    DatabaseTransaction, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect,
    Statement, TransactionTrait, Value,
};
use serde_json::Value as JsonValue;
use std::collections::{BTreeSet, HashMap, HashSet};
use tracing::warn;
use wheel_rs::time_utils::now_ms;

pub const STAGE_SINK_WRITE: &str = "sink_write";
pub const RECOVERY_UNVERIFIABLE: &str = "unverifiable";
const DEFAULT_WINDOW_MS: i64 = 30 * 24 * 60 * 60 * 1_000;
const MAX_WINDOW_MS: i64 = 90 * 24 * 60 * 60 * 1_000;
const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
const TOP_GROUP_LIMIT: u64 = 5;
const CLEANUP_BATCH: u64 = 500;
const BEGIN_RETRY_SQL: &str = r#"
    UPDATE dbz_dead_letter
    SET last_attempt_no = last_attempt_no + 1,
        last_retry_ms = $2,
        updater_id = $3,
        update_ms = $2
    WHERE id = $1
    RETURNING last_attempt_no
"#;

const LOCK_DEAD_LETTER_SQL: &str = r#"
    SELECT id, group_id FROM dbz_dead_letter WHERE id = $1 FOR UPDATE
"#;

const LOCK_GROUP_SQL: &str = r#"
    SELECT id FROM dbz_dead_letter_group WHERE id = $1 FOR UPDATE
"#;

const DELETE_EMPTY_GROUP_SQL: &str = r#"
    DELETE FROM dbz_dead_letter_group g
    WHERE g.id = $1
      AND NOT EXISTS (
          SELECT 1 FROM dbz_dead_letter d WHERE d.group_id = g.id
      )
      AND NOT EXISTS (
          SELECT 1 FROM dbz_dead_letter_retry r WHERE r.group_id = g.id
      )
"#;

#[derive(Debug, Clone, Copy)]
enum CleanupGuard {
    Explicit,
    Retention {
        cutoff_ms: i64,
    },
    ConnectorLimit {
        cutoff_ms: i64,
        max_per_connector: i64,
    },
}

impl CleanupGuard {
    fn bind_values(self) -> Vec<Value> {
        match self {
            Self::Explicit => Vec::new(),
            Self::Retention { cutoff_ms } => vec![Value::BigInt(Some(cutoff_ms))],
            Self::ConnectorLimit {
                cutoff_ms,
                max_per_connector,
            } => vec![
                Value::BigInt(Some(max_per_connector)),
                Value::BigInt(Some(cutoff_ms)),
            ],
        }
    }
}

async fn allocate_retry_attempt<C: ConnectionTrait>(
    db: &C,
    dead_letter_id: i64,
    operator_id: i64,
    attempted_ms: i64,
) -> anyhow::Result<Option<i32>> {
    let row = db
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            BEGIN_RETRY_SQL,
            [
                Value::BigInt(Some(dead_letter_id)),
                Value::BigInt(Some(attempted_ms)),
                Value::BigInt(Some(operator_id)),
            ],
        ))
        .await?;
    Ok(row
        .map(|row| row.try_get::<i32>("", "last_attempt_no"))
        .transpose()?)
}

struct LockedDeadLetter {
    group_id: Option<i64>,
}

/// 锁主记录；None 表示主记录已不存在。group_id 为空是合法的待归组状态。
async fn lock_dead_letter(
    txn: &DatabaseTransaction,
    dead_letter_id: i64,
) -> anyhow::Result<Option<LockedDeadLetter>> {
    let row = txn
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            LOCK_DEAD_LETTER_SQL,
            [Value::BigInt(Some(dead_letter_id))],
        ))
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(LockedDeadLetter {
        group_id: row.try_get::<Option<i64>>("", "group_id")?,
    }))
}

/// 锁定问题组；false 表示组已被并发清理删除。
async fn lock_group(txn: &DatabaseTransaction, group_id: i64) -> anyhow::Result<bool> {
    Ok(txn
        .query_one_raw(Statement::from_sql_and_values(
            DatabaseBackend::Postgres,
            LOCK_GROUP_SQL,
            [Value::BigInt(Some(group_id))],
        ))
        .await?
        .is_some())
}

fn lock_dead_letters_sql(id_count: usize) -> String {
    format!(
        "SELECT id, group_id FROM dbz_dead_letter WHERE id IN ({}) ORDER BY id ASC FOR UPDATE",
        placeholders(1, id_count)
    )
}

fn placeholders(start: usize, count: usize) -> String {
    (start..start + count)
        .map(|index| format!("${index}"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn recent_retry_guard(cutoff_placeholder: &str) -> String {
    format!(
        r#"NOT EXISTS (
               SELECT 1 FROM dbz_dead_letter_retry r
               WHERE r.dead_letter_id = d.id AND r.create_ms >= {cutoff_placeholder}
           )
           AND (d.last_retry_ms IS NULL OR d.last_retry_ms < {cutoff_placeholder})"#
    )
}

fn guarded_delete_sql(guard: CleanupGuard, id_count: usize) -> String {
    let (predicate, next_param) = match guard {
        CleanupGuard::Explicit => (String::new(), 1),
        CleanupGuard::Retention { .. } => (
            format!("AND d.last_seen_ms < $1 AND {}", recent_retry_guard("$1")),
            2,
        ),
        CleanupGuard::ConnectorLimit { .. } => (
            format!(
                r#"AND d.id IN (
                       SELECT ranked.id FROM (
                           SELECT c.id,
                                  row_number() OVER (
                                      PARTITION BY c.connector_type, c.connector_id
                                      ORDER BY c.last_seen_ms DESC, c.id DESC
                                  ) AS rn
                           FROM dbz_dead_letter c
                       ) ranked
                       WHERE ranked.rn > $1
                   )
                   AND {}"#,
                recent_retry_guard("$2")
            ),
            3,
        ),
    };
    format!(
        r#"DELETE FROM dbz_dead_letter d
           WHERE d.id IN ({ids}) {predicate}
           RETURNING d.id, d.group_id"#,
        ids = placeholders(next_param, id_count)
    )
}

#[derive(Debug, Clone, Copy, Default)]
pub struct AnalysisCleanupCounts {
    pub dead_letters: u64,
    pub retries: u64,
    pub groups: u64,
}

pub struct DbzDeadLetterAnalysisSvc;

#[allow(clippy::result_large_err)]
impl DbzDeadLetterAnalysisSvc {
    /// 新死信已落库后的归因钩子；失败只记录，不影响同步结果。
    pub async fn after_insert(db: &DatabaseConnection, model: &DeadLetterModel) {
        if let Err(error) = Self::attach_and_refresh(db, model).await {
            warn!(dead_letter_id = model.id, "错误分析归因写入失败: {error:#}");
        }
    }

    /// 在 Kafka 写回前预留尝试序号并刷新保护时间。
    ///
    /// 语句自动提交，事务/行锁不跨网络等待。返回 None 表示主记录已被显式清理，
    /// 调用方应取消这次尚未发起的写回。
    pub async fn begin_retry(
        db: &DatabaseConnection,
        dead_letter_id: i64,
        operator_id: i64,
        attempted_ms: i64,
    ) -> anyhow::Result<Option<i32>> {
        allocate_retry_attempt(db, dead_letter_id, operator_id, attempted_ms).await
    }

    /// 重投完成后的不可变历史与组聚合钩子；失败不影响已成功的写回结果。
    pub async fn after_retry(
        db: &DatabaseConnection,
        model: &DeadLetterModel,
        attempt_no: i32,
        operator_id: i64,
        payload_mode: &str,
        payload: &JsonValue,
        success: bool,
        message: &str,
        attempted_ms: i64,
    ) {
        if let Err(error) = Self::insert_retry_and_refresh(
            db,
            model,
            attempt_no,
            operator_id,
            payload_mode,
            payload,
            success,
            message,
            attempted_ms,
        )
        .await
        {
            warn!(dead_letter_id = model.id, "重投尝试历史写入失败: {error:#}");
        }
    }

    /// 处置状态变化后刷新相关组；调用方在更新死信后调用。
    pub async fn after_records_changed(db: &DatabaseConnection, ids: &[i64]) {
        if let Err(error) = Self::refresh_ids(db, ids).await {
            warn!("错误分析组聚合刷新失败(dead_letter_ids={ids:?}): {error:#}");
        }
    }

    async fn attach_and_refresh(
        db: &DatabaseConnection,
        model: &DeadLetterModel,
    ) -> anyhow::Result<()> {
        let txn = db.begin().await?;
        let Some(locked) = lock_dead_letter(&txn, model.id).await? else {
            txn.rollback().await?;
            return Ok(());
        };
        let mut current = model.clone();
        current.group_id = locked.group_id;

        // 锁顺序与清理一致：dead_letter -> group。ensure_group 的指纹查询/插入
        // 不提前锁 group；确定 ID 后再 FOR UPDATE，与空组删除互斥。若旧 group
        // 已在加锁前被删，则清除缓存并重试，不能把死信重新挂到已删除组。
        let mut group_id = None;
        for _ in 0..3 {
            let ensured = Self::ensure_group(&txn, &current).await?;
            if lock_group(&txn, ensured).await? {
                group_id = Some(ensured);
                break;
            }
            current.group_id = None;
        }
        let Some(group_id) = group_id else {
            txn.rollback().await?;
            return Err(anyhow!("问题组在归组过程中连续被并发清理"));
        };
        if locked.group_id != Some(group_id) {
            DeadLetterEntity::update_many()
                .col_expr(DeadLetterColumn::GroupId, Expr::value(group_id))
                .filter(DeadLetterColumn::Id.eq(model.id))
                .exec(&txn)
                .await?;
        }
        Self::refresh_group(&txn, group_id).await?;
        txn.commit().await?;
        Ok(())
    }

    async fn ensure_group<C: ConnectionTrait>(
        db: &C,
        model: &DeadLetterModel,
    ) -> anyhow::Result<i64> {
        if let Some(group_id) = model.group_id {
            return Ok(group_id);
        }
        let fingerprint = error_fingerprint(
            model.connector_id,
            &model.connector_name,
            &model.topic,
            &model.stage,
            &model.error_code,
            &model.error_family,
            &model.normalized_reason,
        );
        if let Some(existing) = GroupEntity::find()
            .filter(GroupColumn::Fingerprint.eq(&fingerprint))
            .one(db)
            .await?
        {
            return Ok(existing.id);
        }

        let id = idworker::next_id()? as i64;
        let now = now_ms() as i64;
        let active = GroupActiveModel {
            id: sea_orm::Set(id),
            fingerprint: sea_orm::Set(fingerprint.clone()),
            connector_id: sea_orm::Set(model.connector_id),
            connector_name: sea_orm::Set(model.connector_name.clone()),
            topic: sea_orm::Set(model.topic.clone()),
            stage: sea_orm::Set(model.stage.clone()),
            error_code: sea_orm::Set(model.error_code.clone()),
            error_family: sea_orm::Set(model.error_family.clone()),
            normalized_reason: sea_orm::Set(model.normalized_reason.clone()),
            exception_class: sea_orm::Set(model.exception_class.clone()),
            exception_message: sea_orm::Set(model.exception_message.clone()),
            reason: sea_orm::Set(model.reason.clone()),
            first_seen_ms: sea_orm::Set(model.first_seen_ms),
            last_seen_ms: sea_orm::Set(model.last_seen_ms),
            event_count: sea_orm::Set(1),
            record_count: sea_orm::Set(1),
            retry_count: sea_orm::Set(0),
            pending_count: sea_orm::Set(0),
            retried_count: sea_orm::Set(0),
            discarded_count: sea_orm::Set(0),
            manual_handled_count: sea_orm::Set(0),
            last_retry_ms: sea_orm::Set(None),
            last_retry_success: sea_orm::Set(None),
            last_retry_message: sea_orm::Set(None),
            recovery_state: sea_orm::Set(RECOVERY_UNVERIFIABLE.to_string()),
            evidence_complete: sea_orm::Set(model.evidence_complete),
            creater_id: sea_orm::Set(0),
            create_ms: sea_orm::Set(now),
            updater_id: sea_orm::Set(0),
            update_ms: sea_orm::Set(now),
        };
        GroupEntity::insert(active)
            .on_conflict(
                OnConflict::column(GroupColumn::Fingerprint)
                    .do_nothing()
                    .to_owned(),
            )
            .exec(db)
            .await?;
        GroupEntity::find()
            .filter(GroupColumn::Fingerprint.eq(fingerprint))
            .one(db)
            .await?
            .map(|group| group.id)
            .ok_or_else(|| anyhow!("问题组创建后仍未查询到"))
    }

    async fn insert_retry_and_refresh(
        db: &DatabaseConnection,
        model: &DeadLetterModel,
        attempt_no: i32,
        operator_id: i64,
        payload_mode: &str,
        payload: &JsonValue,
        success: bool,
        message: &str,
        attempted_ms: i64,
    ) -> anyhow::Result<()> {
        let txn = db.begin().await?;
        // 历史插入前再次锁主记录：与清理事务互斥，避免主记录已删时留下孤儿 retry。
        let Some(locked) = lock_dead_letter(&txn, model.id).await? else {
            txn.rollback().await?;
            warn!(
                dead_letter_id = model.id,
                attempt_no, "死信主记录已删除，跳过本次重投历史落库"
            );
            return Ok(());
        };
        // dead_letter -> group 与清理同序；group 已被删时不再写旧弱引用。
        let group_id = match locked.group_id {
            Some(group_id) if lock_group(&txn, group_id).await? => Some(group_id),
            Some(_) => None,
            None => None,
        };
        let id = idworker::next_id()? as i64;
        let active = RetryActiveModel {
            id: sea_orm::Set(id),
            dead_letter_id: sea_orm::Set(model.id),
            group_id: sea_orm::Set(group_id),
            attempt_no: sea_orm::Set(attempt_no),
            operator_id: sea_orm::Set(operator_id),
            payload_mode: sea_orm::Set(payload_mode.to_string()),
            payload: sea_orm::Set(payload.clone()),
            target_topic: sea_orm::Set(model.topic.clone()),
            target_partition: sea_orm::Set(model.partition),
            success: sea_orm::Set(success),
            result_message: sea_orm::Set(message.to_string()),
            creater_id: sea_orm::Set(operator_id),
            create_ms: sea_orm::Set(attempted_ms),
            updater_id: sea_orm::Set(operator_id),
            update_ms: sea_orm::Set(attempted_ms),
        };
        RetryEntity::insert(active).exec(&txn).await?;
        txn.commit().await?;
        if let Some(group_id) = group_id {
            Self::refresh_group(db, group_id).await?;
        }
        Ok(())
    }

    async fn refresh_ids(db: &DatabaseConnection, ids: &[i64]) -> anyhow::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let rows = DeadLetterEntity::find()
            .select_only()
            .column(DeadLetterColumn::GroupId)
            .filter(DeadLetterColumn::Id.is_in(ids.to_vec()))
            .into_tuple::<Option<i64>>()
            .all(db)
            .await?;
        let group_ids: HashSet<i64> = rows.into_iter().flatten().collect();
        for group_id in group_ids {
            Self::refresh_group(db, group_id).await?;
        }
        Ok(())
    }

    /// 管理员显式 purge：删除指定 ID 及其全部尝试历史，不附加近期重试保护。
    /// 自动保留/容量清理必须走下方带保护的入口，不能复用这个宽松语义。
    pub async fn delete_dead_letter_batch(
        db: &DatabaseConnection,
        ids: &[i64],
    ) -> anyhow::Result<AnalysisCleanupCounts> {
        Self::delete_dead_letter_batch_guarded(db, ids, CleanupGuard::Explicit).await
    }

    /// 保留期清理的最终删除：候选行锁后再次检查时间边界与近期尝试。
    pub async fn delete_expired_dead_letter_batch(
        db: &DatabaseConnection,
        ids: &[i64],
        cutoff_ms: i64,
    ) -> anyhow::Result<AnalysisCleanupCounts> {
        Self::delete_dead_letter_batch_guarded(db, ids, CleanupGuard::Retention { cutoff_ms }).await
    }

    /// 单连接器容量清理的最终删除：重新检查容量排名、近期尝试与保护时间。
    pub async fn delete_over_limit_dead_letter_batch(
        db: &DatabaseConnection,
        ids: &[i64],
        cutoff_ms: i64,
        max_per_connector: u32,
    ) -> anyhow::Result<AnalysisCleanupCounts> {
        Self::delete_dead_letter_batch_guarded(
            db,
            ids,
            CleanupGuard::ConnectorLimit {
                cutoff_ms,
                max_per_connector: i64::from(max_per_connector),
            },
        )
        .await
    }

    async fn delete_dead_letter_batch_guarded(
        db: &DatabaseConnection,
        ids: &[i64],
        guard: CleanupGuard,
    ) -> anyhow::Result<AnalysisCleanupCounts> {
        if ids.is_empty() {
            return Ok(AnalysisCleanupCounts::default());
        }
        let txn = db.begin().await?;

        // 按 ID 顺序锁定候选，避免多批清理互相死锁；新重投的取号 UPDATE 也锁同一行。
        let lock_sql = lock_dead_letters_sql(ids.len());
        let locked_rows = txn
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                lock_sql,
                ids.iter().copied().map(|id| Value::BigInt(Some(id))),
            ))
            .await?;
        let mut locked_ids = Vec::with_capacity(locked_rows.len());
        let mut group_ids = BTreeSet::new();
        for row in locked_rows {
            locked_ids.push(row.try_get::<i64>("", "id")?);
            if let Some(group_id) = row.try_get::<Option<i64>>("", "group_id")? {
                group_ids.insert(group_id);
            }
        }
        if locked_ids.is_empty() {
            txn.rollback().await?;
            return Ok(AnalysisCleanupCounts::default());
        }

        // 保护谓词属于最终 DELETE 本身，而不是只存在于候选 SELECT。
        // 先删主记录，再按实际删除的主记录 ID 删 retry；两条语句在同一事务内，
        // NOT EXISTS 因而仍针对删除前的 retry 集合。
        let delete_sql = guarded_delete_sql(guard, locked_ids.len());
        let mut values = guard.bind_values();
        values.extend(locked_ids.iter().copied().map(|id| Value::BigInt(Some(id))));
        let deleted_rows = txn
            .query_all_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                delete_sql,
                values,
            ))
            .await?;
        let deleted_ids: Vec<i64> = deleted_rows
            .iter()
            .map(|row| row.try_get::<i64>("", "id"))
            .collect::<Result<_, _>>()?;
        let dead_letters = deleted_ids.len() as u64;
        let retries = if deleted_ids.is_empty() {
            0
        } else {
            RetryEntity::delete_many()
                .filter(RetryColumn::DeadLetterId.is_in(deleted_ids))
                .exec(&txn)
                .await?
                .rows_affected
        };

        let mut groups = 0;
        for group_id in group_ids {
            if !lock_group(&txn, group_id).await? {
                continue;
            }
            Self::refresh_group(&txn, group_id).await?;
            groups += Self::delete_group_if_empty(&txn, group_id).await?;
        }
        // 主记录、retry 与组聚合一起提交；失败 drop/rollback，不暴露中间删除顺序。
        txn.commit().await?;
        Ok(AnalysisCleanupCounts {
            dead_letters,
            retries,
            groups,
        })
    }

    /// 自动保留清理：先删过期尝试，再分批删除过期且没有未过期尝试保护的死信。
    pub async fn cleanup_expired(
        db: &DatabaseConnection,
        cutoff_ms: i64,
    ) -> anyhow::Result<AnalysisCleanupCounts> {
        let (retries, retry_group_ids) = Self::delete_expired_retries(db, cutoff_ms).await?;
        let mut total = AnalysisCleanupCounts {
            retries,
            ..Default::default()
        };
        let mut affected_groups: BTreeSet<i64> = retry_group_ids.into_iter().collect();
        loop {
            let rows = db
                .query_all_raw(Statement::from_sql_and_values(
                    DatabaseBackend::Postgres,
                    r#"
                    SELECT d.id, d.group_id
                    FROM dbz_dead_letter d
                    WHERE d.last_seen_ms < $1
                      AND NOT EXISTS (
                          SELECT 1 FROM dbz_dead_letter_retry r
                          WHERE r.dead_letter_id = d.id AND r.create_ms >= $1
                      )
                      AND (d.last_retry_ms IS NULL OR d.last_retry_ms < $1)
                    ORDER BY d.id ASC
                    LIMIT $2
                    "#,
                    [
                        Value::BigInt(Some(cutoff_ms)),
                        Value::BigInt(Some(CLEANUP_BATCH as i64)),
                    ],
                ))
                .await?;
            if rows.is_empty() {
                break;
            }
            let mut ids = Vec::with_capacity(rows.len());
            for row in rows {
                ids.push(row.try_get::<i64>("", "id")?);
                if let Some(group_id) = row.try_get::<Option<i64>>("", "group_id")? {
                    affected_groups.insert(group_id);
                }
            }
            let deleted = Self::delete_expired_dead_letter_batch(db, &ids, cutoff_ms).await?;
            total.dead_letters += deleted.dead_letters;
            total.retries += deleted.retries;
            total.groups += deleted.groups;
            if deleted.dead_letters == 0 || ids.len() < CLEANUP_BATCH as usize {
                break;
            }
        }
        for group_id in affected_groups {
            let txn = db.begin().await?;
            if lock_group(&txn, group_id).await? {
                Self::refresh_group(&txn, group_id).await?;
                total.groups += Self::delete_group_if_empty(&txn, group_id).await?;
            }
            txn.commit().await?;
        }
        Ok(total)
    }

    async fn delete_expired_retries(
        db: &DatabaseConnection,
        cutoff_ms: i64,
    ) -> anyhow::Result<(u64, HashSet<i64>)> {
        let mut deleted = 0;
        let mut group_ids = HashSet::new();
        loop {
            let batch = RetryEntity::find()
                .filter(RetryColumn::CreateMs.lt(cutoff_ms))
                .order_by_asc(RetryColumn::Id)
                .limit(CLEANUP_BATCH)
                .all(db)
                .await?;
            if batch.is_empty() {
                break;
            }
            let ids: Vec<i64> = batch
                .into_iter()
                .map(|model| {
                    if let Some(group_id) = model.group_id {
                        group_ids.insert(group_id);
                    }
                    model.id
                })
                .collect();
            let rows = RetryEntity::delete_many()
                .filter(RetryColumn::Id.is_in(ids.clone()))
                .exec(db)
                .await?
                .rows_affected;
            deleted += rows;
            if rows == 0 || ids.len() < CLEANUP_BATCH as usize {
                break;
            }
        }
        Ok((deleted, group_ids))
    }

    /// 调用前必须已持有 group 行锁；最终 DELETE 再以两类事实均不存在为条件。
    async fn delete_group_if_empty(
        txn: &DatabaseTransaction,
        group_id: i64,
    ) -> anyhow::Result<u64> {
        Ok(txn
            .execute_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                DELETE_EMPTY_GROUP_SQL,
                [Value::BigInt(Some(group_id))],
            ))
            .await?
            .rows_affected())
    }

    /// 从事实表重算一个组的计数，避免累加式更新在重复同步/人工操作后漂移。
    /// 返回 false 表示组已被并发清理删除，调用方无需继续处理。
    pub async fn refresh_group<C: ConnectionTrait>(db: &C, group_id: i64) -> anyhow::Result<bool> {
        let group_exists = GroupEntity::find_by_id(group_id).count(db).await? != 0;
        if !group_exists {
            return Ok(false);
        }
        let sql = r#"
            SELECT COUNT(*)::bigint AS event_count,
                   COUNT(DISTINCT CASE
                       WHEN NULLIF(record_key, '') IS NOT NULL THEN 'k:' || record_key
                       ELSE 'c:' || connector_name || ':' || connector_id || ':' || topic || ':' ||
                            COALESCE(partition, -1) || ':' || COALESCE("offset", -1)
                   END)::bigint AS record_count,
                   COUNT(*) FILTER (WHERE status = 0)::bigint AS pending_count,
                   COUNT(*) FILTER (WHERE status = 1)::bigint AS retried_count,
                   COUNT(*) FILTER (WHERE status = 2)::bigint AS discarded_count,
                   COUNT(*) FILTER (WHERE status = 3)::bigint AS manual_handled_count,
                   MIN(first_seen_ms) AS first_seen_ms,
                   MAX(last_seen_ms) AS last_seen_ms,
                   COALESCE(BOOL_AND(evidence_complete), false) AS evidence_complete,
                   (ARRAY_AGG(exception_class ORDER BY last_seen_ms DESC, id DESC)
                       FILTER (WHERE exception_class IS NOT NULL))[1] AS exception_class,
                   (ARRAY_AGG(exception_message ORDER BY last_seen_ms DESC, id DESC)
                       FILTER (WHERE exception_message IS NOT NULL))[1] AS exception_message
            FROM dbz_dead_letter WHERE group_id = $1
        "#;
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                sql,
                [Value::BigInt(Some(group_id))],
            ))
            .await?
            .ok_or_else(|| anyhow!("问题组聚合查询无结果"))?;
        let event_count: i64 = row.try_get("", "event_count")?;
        let record_count: i64 = row.try_get("", "record_count")?;
        let pending_count: i64 = row.try_get("", "pending_count")?;
        let retried_count: i64 = row.try_get("", "retried_count")?;
        let discarded_count: i64 = row.try_get("", "discarded_count")?;
        let manual_handled_count: i64 = row.try_get("", "manual_handled_count")?;
        let first_seen_ms: Option<i64> = row.try_get("", "first_seen_ms")?;
        let last_seen_ms: Option<i64> = row.try_get("", "last_seen_ms")?;
        let evidence_complete: bool = row.try_get("", "evidence_complete")?;
        let exception_class: Option<String> = row.try_get("", "exception_class")?;
        let exception_message: Option<String> = row.try_get("", "exception_message")?;
        let retry_count = RetryEntity::find()
            .filter(RetryColumn::GroupId.eq(group_id))
            .count(db)
            .await? as i64;
        let latest_attempt = RetryEntity::find()
            .filter(RetryColumn::GroupId.eq(group_id))
            .order_by_desc(RetryColumn::CreateMs)
            .order_by_desc(RetryColumn::Id)
            .one(db)
            .await?;
        let latest_retry = if latest_attempt.is_none() {
            DeadLetterEntity::find()
                .filter(DeadLetterColumn::GroupId.eq(group_id))
                .filter(DeadLetterColumn::LastRetryMs.is_not_null())
                .order_by_desc(DeadLetterColumn::LastRetryMs)
                .order_by_desc(DeadLetterColumn::UpdateMs)
                .order_by_desc(DeadLetterColumn::Id)
                .one(db)
                .await?
        } else {
            None
        };
        let (last_retry_ms, last_retry_success, last_retry_message) =
            if let Some(attempt) = latest_attempt {
                (
                    Some(attempt.create_ms),
                    Some(attempt.success),
                    Some(attempt.result_message),
                )
            } else if let Some(record) = latest_retry {
                (
                    record.last_retry_ms,
                    record.last_retry_success,
                    record.last_retry_message,
                )
            } else {
                (None, None, None)
            };
        let now = now_ms() as i64;
        let mut update = GroupEntity::update_many()
            .col_expr(GroupColumn::EventCount, Expr::value(event_count.max(0)))
            .col_expr(GroupColumn::RecordCount, Expr::value(record_count.max(0)))
            .col_expr(GroupColumn::RetryCount, Expr::value(retry_count))
            .col_expr(GroupColumn::PendingCount, Expr::value(pending_count.max(0)))
            .col_expr(GroupColumn::RetriedCount, Expr::value(retried_count.max(0)))
            .col_expr(
                GroupColumn::DiscardedCount,
                Expr::value(discarded_count.max(0)),
            )
            .col_expr(
                GroupColumn::ManualHandledCount,
                Expr::value(manual_handled_count.max(0)),
            )
            .col_expr(
                GroupColumn::EvidenceComplete,
                Expr::value(evidence_complete),
            )
            .col_expr(GroupColumn::ExceptionClass, Expr::value(exception_class))
            .col_expr(
                GroupColumn::ExceptionMessage,
                Expr::value(exception_message),
            )
            .col_expr(GroupColumn::LastRetryMs, Expr::value(last_retry_ms))
            .col_expr(
                GroupColumn::LastRetrySuccess,
                Expr::value(last_retry_success),
            )
            .col_expr(
                GroupColumn::LastRetryMessage,
                Expr::value(last_retry_message),
            )
            .col_expr(
                GroupColumn::RecoveryState,
                Expr::value(RECOVERY_UNVERIFIABLE),
            )
            .col_expr(GroupColumn::UpdaterId, Expr::value(0))
            .col_expr(GroupColumn::UpdateMs, Expr::value(now));
        if let Some(first_seen_ms) = first_seen_ms {
            update = update.col_expr(GroupColumn::FirstSeenMs, Expr::value(first_seen_ms));
        }
        if let Some(last_seen_ms) = last_seen_ms {
            update = update.col_expr(GroupColumn::LastSeenMs, Expr::value(last_seen_ms));
        }
        update.filter(GroupColumn::Id.eq(group_id)).exec(db).await?;
        Ok(true)
    }

    pub async fn group_page(
        dto: DbzDeadLetterGroupQueryDto,
    ) -> Result<Ro<PageRx<DbzDeadLetterGroupVo>>, SvcError> {
        Self::group_page_with_extra(dto, Condition::all()).await
    }

    /// 同 `group_page`，额外叠加一组由 `search/page` 口径翻译出的列筛选条件。
    pub async fn group_page_with_extra(
        dto: DbzDeadLetterGroupQueryDto,
        extra: Condition,
    ) -> Result<Ro<PageRx<DbzDeadLetterGroupVo>>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let (start_ms, end_ms) = normalize_window(dto.start_ms, dto.end_ms)?;
        let page_num = page_num(dto._page);
        let page_size = page_size(dto._size);
        let order_by = group_order(dto._order_by.as_deref())?;
        let condition = group_condition(&dto, start_ms, end_ms)?.add(extra);
        let (page_num, total, models) = DbzDeadLetterGroupDao::page_by_condition::<_, GroupModel>(
            condition,
            &Some(order_by),
            page_num,
            page_size,
            db.as_ref(),
        )
        .await?;
        Ok(Ro::success("查询问题组成功".to_string()).extra(Some(
            PageRx::builder()
                .page_num(page_num)
                .total(total)
                .list(models.into_iter().map(group_vo).collect())
                .build(),
        )))
    }

    pub async fn group_detail(id: U64) -> Result<Ro<DbzDeadLetterGroupVo>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let model = GroupEntity::find_by_id(i64::from(id))
            .one(db.as_ref())
            .await
            .map_err(db_err)?
            .ok_or_else(|| anyhow!("问题组不存在"))?;
        Ok(Ro::success("查询问题组详情成功".to_string()).extra(Some(group_vo(model))))
    }

    pub async fn record_page(
        group_id: U64,
        dto: DbzDeadLetterGroupQueryDto,
    ) -> Result<Ro<PageRx<DbzDeadLetterRecordSummaryVo>>, SvcError> {
        Self::record_page_with_extra(group_id, dto, Condition::all()).await
    }

    /// 同 `record_page`，额外叠加一组由 `search/page` 口径翻译出的列筛选条件。
    pub async fn record_page_with_extra(
        group_id: U64,
        dto: DbzDeadLetterGroupQueryDto,
        extra: Condition,
    ) -> Result<Ro<PageRx<DbzDeadLetterRecordSummaryVo>>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        // 路径已经限定 group_id：两端都未显式传时间时返回该组完整历史，
        // 不能用全局默认 30 天把旧组记录隐藏。任传一边仍执行显式窗口校验。
        let window = detail_window(dto.start_ms, dto.end_ms)?;
        let page_num = page_num(dto._page);
        let page_size = page_size(dto._size);
        let order_by = record_order(dto._order_by.as_deref())?;
        let mut condition = record_condition(&dto, window);
        condition = condition.add(DeadLetterColumn::GroupId.eq(i64::from(group_id)));
        condition = condition.add(extra);
        let (page_num, total, models) =
            crate::dao::DbzDeadLetterDao::page_by_condition::<_, DeadLetterModel>(
                condition,
                &Some(order_by),
                page_num,
                page_size,
                db.as_ref(),
            )
            .await?;
        Ok(Ro::success("查询组内记录成功".to_string()).extra(Some(
            PageRx::builder()
                .page_num(page_num)
                .total(total)
                .list(models.into_iter().map(record_summary).collect())
                .build(),
        )))
    }

    pub async fn record_detail(id: U64) -> Result<Ro<DbzDeadLetterVo>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let model = DeadLetterEntity::find_by_id(i64::from(id))
            .one(db.as_ref())
            .await
            .map_err(db_err)?
            .ok_or_else(|| anyhow!("死信记录不存在"))?;
        Ok(Ro::success("查询死信证据详情成功".to_string()).extra(Some(dead_letter_to_vo(model))))
    }

    pub async fn group_attempts(
        group_id: U64,
        dto: DbzDeadLetterAttemptQueryDto,
    ) -> Result<Ro<PageRx<DbzDeadLetterAttemptVo>>, SvcError> {
        Self::attempt_page(Some(i64::from(group_id)), None, dto).await
    }

    pub async fn record_attempts(
        dead_letter_id: U64,
        dto: DbzDeadLetterAttemptQueryDto,
    ) -> Result<Ro<PageRx<DbzDeadLetterAttemptVo>>, SvcError> {
        Self::attempt_page(None, Some(i64::from(dead_letter_id)), dto).await
    }

    async fn attempt_page(
        group_id: Option<i64>,
        dead_letter_id: Option<i64>,
        dto: DbzDeadLetterAttemptQueryDto,
    ) -> Result<Ro<PageRx<DbzDeadLetterAttemptVo>>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        // group/dead_letter 路径 ID 是硬约束；未显式给边界时保留完整尝试历史。
        let window = detail_window(dto.start_ms, dto.end_ms)?;
        let mut condition = Condition::all();
        if let Some((start_ms, end_ms)) = window {
            condition = condition
                .add(RetryColumn::CreateMs.gte(start_ms))
                .add(RetryColumn::CreateMs.lte(end_ms));
        }
        if let Some(group_id) = group_id {
            condition = condition.add(RetryColumn::GroupId.eq(group_id));
        }
        if let Some(dead_letter_id) = dead_letter_id {
            condition = condition.add(RetryColumn::DeadLetterId.eq(dead_letter_id));
        }
        if let Some(success) = dto.success {
            condition = condition.add(RetryColumn::Success.eq(success));
        }
        let page_num = page_num(dto._page);
        let page_size = page_size(dto._size);
        let (page_num, total, models) = DbzDeadLetterRetryDao::page_by_condition::<_, RetryModel>(
            condition,
            &Some("create_ms:desc,id:desc".to_string()),
            page_num,
            page_size,
            db.as_ref(),
        )
        .await?;
        let include_payload = dto.include_payload.unwrap_or(false);
        Ok(Ro::success("查询重投尝试历史成功".to_string()).extra(Some(
            PageRx::builder()
                .page_num(page_num)
                .total(total)
                .list(
                    models
                        .into_iter()
                        .map(|model| attempt_vo(model, include_payload))
                        .collect(),
                )
                .build(),
        )))
    }

    pub async fn overview(
        dto: DbzDeadLetterOverviewQueryDto,
    ) -> Result<Ro<DbzDeadLetterOverviewVo>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let now = now_ms() as i64;
        let connector_id = dto.connector_id.map(i64::from);
        let connector_name = dto.connector_name.and_then(non_empty);
        let sql = r#"
            SELECT COUNT(*)::bigint AS group_count,
                   COUNT(*) FILTER (WHERE pending_count > 0)::bigint AS pending_group_count,
                   COUNT(*) FILTER (WHERE recovery_state = 'unverifiable')::bigint AS unverifiable_group_count,
                   COUNT(*) FILTER (WHERE NOT evidence_complete)::bigint AS evidence_incomplete_group_count,
                   COALESCE(SUM(retry_count), 0)::bigint AS retry_count
            FROM dbz_dead_letter_group
            WHERE ($1::bigint IS NULL OR connector_id = $1)
              AND ($2::varchar IS NULL OR connector_name = $2)
        "#;
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                DatabaseBackend::Postgres,
                sql,
                [
                    Value::BigInt(connector_id),
                    Value::String(connector_name.clone()),
                ],
            ))
            .await
            .map_err(db_err)?
            .ok_or_else(|| anyhow!("概览聚合查询无结果"))?;
        let group_count: i64 = row.try_get("", "group_count").map_err(db_err)?;
        let pending_group_count: i64 = row.try_get("", "pending_group_count").map_err(db_err)?;
        let unverifiable_group_count: i64 = row
            .try_get("", "unverifiable_group_count")
            .map_err(db_err)?;
        let evidence_incomplete_group_count: i64 = row
            .try_get("", "evidence_incomplete_group_count")
            .map_err(db_err)?;
        let retry_count: i64 = row.try_get("", "retry_count").map_err(db_err)?;

        let mut records = Condition::all();
        if let Some(connector_id) = connector_id {
            records = records.add(DeadLetterColumn::ConnectorId.eq(connector_id));
        }
        if let Some(name) = &connector_name {
            records = records.add(DeadLetterColumn::ConnectorName.eq(name));
        }
        let record_count = DeadLetterEntity::find()
            .filter(records.clone())
            .count(db.as_ref())
            .await
            .map_err(db_err)?;
        let count_status = |status: DeadLetterStatus| {
            let base = records
                .clone()
                .add(DeadLetterColumn::Status.eq(i16::from(status)));
            let db = db.as_ref();
            async move { DeadLetterEntity::find().filter(base).count(db).await }
        };
        let pending_count = count_status(DeadLetterStatus::Pending)
            .await
            .map_err(db_err)?;
        let retried_count = count_status(DeadLetterStatus::Retried)
            .await
            .map_err(db_err)?;
        let discarded_count = count_status(DeadLetterStatus::Discarded)
            .await
            .map_err(db_err)?;
        let manual_handled_count = count_status(DeadLetterStatus::ManualHandled)
            .await
            .map_err(db_err)?;
        let last24h_event_count = DeadLetterEntity::find()
            .filter(records.add(DeadLetterColumn::FirstSeenMs.gte(now - DAY_MS)))
            .count(db.as_ref())
            .await
            .map_err(db_err)?;

        let mut top_condition = Condition::all();
        if let Some(connector_id) = connector_id {
            top_condition = top_condition.add(GroupColumn::ConnectorId.eq(connector_id));
        }
        if let Some(name) = connector_name {
            top_condition = top_condition.add(GroupColumn::ConnectorName.eq(name));
        }
        let top_groups = GroupEntity::find()
            .filter(top_condition)
            .order_by_desc(GroupColumn::PendingCount)
            .order_by_desc(GroupColumn::LastSeenMs)
            .order_by_desc(GroupColumn::Id)
            .limit(TOP_GROUP_LIMIT)
            .all(db.as_ref())
            .await
            .map_err(db_err)?
            .into_iter()
            .map(group_vo)
            .collect();

        Ok(
            Ro::success("查询错误分析概览成功".to_string()).extra(Some(DbzDeadLetterOverviewVo {
                generated_at_ms: now,
                last24h_start_ms: now - DAY_MS,
                group_count: group_count.max(0) as u64,
                pending_group_count: pending_group_count.max(0) as u64,
                record_count,
                last24h_event_count,
                pending_count,
                retried_count,
                discarded_count,
                manual_handled_count,
                retry_attempt_count: retry_count.max(0) as u64,
                unverifiable_recovery_group_count: unverifiable_group_count.max(0) as u64,
                evidence_incomplete_group_count: evidence_incomplete_group_count.max(0) as u64,
                top_groups,
            })),
        )
    }

    pub async fn runtime_faults(
        dto: DbzDeadLetterRuntimeFaultQueryDto,
    ) -> Result<Ro<DbzDeadLetterRuntimeFaultsVo>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let mut condition = Condition::all();
        if let Some(id) = dto.kafka_connect_id {
            condition = condition.add(ConnectColumn::Id.eq(i64::from(id)));
        } else {
            condition = condition.add(ConnectColumn::Enabled.eq(true));
        }
        let connects = ConnectEntity::find()
            .filter(condition)
            .order_by_asc(ConnectColumn::Id)
            .all(db.as_ref())
            .await
            .map_err(db_err)?;

        let sinks = SinkEntity::find()
            .select_only()
            .column(SinkColumn::Id)
            .column(SinkColumn::ConnectorName)
            .into_tuple::<(i64, String)>()
            .all(db.as_ref())
            .await
            .map_err(db_err)?;
        let sources = SourceEntity::find()
            .select_only()
            .column(SourceColumn::Id)
            .column(SourceColumn::ConnectorName)
            .into_tuple::<(i64, String)>()
            .all(db.as_ref())
            .await
            .map_err(db_err)?;
        let mut connector_ids = HashMap::new();
        for item in sources {
            connector_ids.insert(item.1, item.0);
        }
        for item in sinks {
            connector_ids.insert(item.1, item.0);
        }

        let connector_filter = dto.connector_name.and_then(non_empty);
        let mut result = Vec::with_capacity(connects.len());
        let mut fault_count = 0u64;
        let mut unavailable = 0u64;
        for connect in connects {
            let item = Self::runtime_faults_of_connect(
                &connect,
                &connector_ids,
                connector_filter.as_deref(),
            )
            .await;
            if !item.available {
                unavailable += 1;
            }
            fault_count += item.faults.len() as u64;
            result.push(item);
        }
        let vo = DbzDeadLetterRuntimeFaultsVo {
            checked_ms: now_ms() as i64,
            fault_count,
            unavailable_connect_count: unavailable,
            connects: result,
        };
        Ok(Ro::success("查询 Connect 当前运行故障成功".to_string()).extra(Some(vo)))
    }

    async fn runtime_faults_of_connect(
        connect: &ConnectModel,
        connector_ids: &HashMap<String, i64>,
        connector_filter: Option<&str>,
    ) -> DbzConnectRuntimeFaultsVo {
        let mut base = DbzConnectRuntimeFaultsVo {
            kafka_connect_id: U64::from(connect.id),
            kafka_connect_name: connect.name.clone(),
            available: false,
            message: None,
            faults: Vec::new(),
        };
        if !connect.enabled {
            base.message = Some("Kafka Connect 记录已禁用，未查询运行状态".to_string());
            return base;
        }
        let url = normalize_url(&connect.url);
        if url.is_empty() {
            base.message = Some("Kafka Connect 未配置地址".to_string());
            return base;
        }
        let connectors = match KafkaConnectorUtils::list_connectors(&url).await {
            Ok(connectors) => connectors,
            Err(error) => {
                base.message = Some(format!("{error:#}"));
                return base;
            }
        };
        base.available = true;
        for connector in connectors {
            if connector_filter
                .as_ref()
                .is_some_and(|name| *name != connector.name)
            {
                continue;
            }
            let connector_id = connector_ids.get(&connector.name).copied().map(U64::from);
            let connector_type = if connector.connector_type.is_empty() {
                "unknown".to_string()
            } else {
                connector.connector_type.clone()
            };
            if is_abnormal(connector.state) {
                base.faults.push(DbzConnectRuntimeFaultVo {
                    connector_name: connector.name.clone(),
                    connector_id,
                    connector_type: connector_type.clone(),
                    scope: "connector".to_string(),
                    task_id: None,
                    worker_id: connector.worker_id.clone(),
                    state: runtime_state(connector.state).to_string(),
                    trace: connector.trace.clone(),
                    trace_summary: connector
                        .trace
                        .as_deref()
                        .and_then(|trace| trace_head(trace, 500)),
                });
            }
            for task in connector.tasks {
                if !is_abnormal(task.state) {
                    continue;
                }
                base.faults.push(DbzConnectRuntimeFaultVo {
                    connector_name: connector.name.clone(),
                    connector_id,
                    connector_type: connector_type.clone(),
                    scope: "task".to_string(),
                    task_id: Some(task.id),
                    worker_id: task.worker_id,
                    state: runtime_state(task.state).to_string(),
                    trace_summary: task
                        .trace
                        .as_deref()
                        .and_then(|trace| trace_head(trace, 500)),
                    trace: task.trace,
                });
            }
        }
        base
    }
}

fn db_err(error: sea_orm::DbErr) -> SvcError {
    anyhow!(error).into()
}

fn non_empty(value: String) -> Option<String> {
    let value = value.trim().to_string();
    (!value.is_empty()).then_some(value)
}

fn page_num(value: Option<U64>) -> U64 {
    U64(value.map(|value| value.value()).unwrap_or(1).max(1))
}

fn page_size(value: Option<U64>) -> U64 {
    U64(value.map(|value| value.value()).unwrap_or(20).clamp(1, 200))
}

fn normalize_window(start: Option<i64>, end: Option<i64>) -> Result<(i64, i64), SvcError> {
    let end = end.unwrap_or_else(|| now_ms() as i64);
    let start = start.unwrap_or(end.saturating_sub(DEFAULT_WINDOW_MS));
    if start > end {
        return Err(anyhow!("startMs 不能大于 endMs").into());
    }
    if end.saturating_sub(start) > MAX_WINDOW_MS {
        return Err(anyhow!("单次查询时间范围不能超过 90 天，请缩小时间窗口").into());
    }
    Ok((start, end))
}

/// 详情查询的时间窗：两端都未传时不加时间谓词；显式传任一边界则沿用全局规则。
fn detail_window(start: Option<i64>, end: Option<i64>) -> Result<Option<(i64, i64)>, SvcError> {
    if start.is_none() && end.is_none() {
        return Ok(None);
    }
    normalize_window(start, end).map(Some)
}

fn validate_order(
    order_by: Option<&str>,
    allowed: &HashMap<&'static str, &'static str>,
    default: &str,
) -> Result<String, SvcError> {
    let Some(order_by) = order_by.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(default.to_string());
    };
    let mut parts = Vec::new();
    let mut has_id = false;
    for item in order_by.split(',') {
        let item = item.trim();
        let (field, direction) = if let Some(field) = item.strip_suffix(":desc") {
            (field.trim(), "desc")
        } else if let Some(field) = item.strip_suffix(":asc") {
            (field.trim(), "asc")
        } else {
            (item, "asc")
        };
        let column = allowed.get(field).copied().ok_or_else(|| {
            anyhow!("非法排序字段<{field}>；仅支持白名单字段，多个字段用逗号分隔")
        })?;
        if column == "id" {
            has_id = true;
        }
        parts.push(format!("{column}:{direction}"));
    }
    if !has_id {
        parts.push("id:desc".to_string());
    }
    Ok(parts.join(","))
}

fn group_order(order_by: Option<&str>) -> Result<String, SvcError> {
    let allowed = HashMap::from([
        ("id", "id"),
        ("firstSeenMs", "first_seen_ms"),
        ("first_seen_ms", "first_seen_ms"),
        ("lastSeenMs", "last_seen_ms"),
        ("last_seen_ms", "last_seen_ms"),
        ("eventCount", "event_count"),
        ("event_count", "event_count"),
        ("recordCount", "record_count"),
        ("record_count", "record_count"),
        ("retryCount", "retry_count"),
        ("retry_count", "retry_count"),
        ("pendingCount", "pending_count"),
        ("pending_count", "pending_count"),
        ("retriedCount", "retried_count"),
        ("retried_count", "retried_count"),
        ("discardedCount", "discarded_count"),
        ("discarded_count", "discarded_count"),
        ("manualHandledCount", "manual_handled_count"),
        ("manual_handled_count", "manual_handled_count"),
        ("errorCode", "error_code"),
        ("error_code", "error_code"),
        ("errorFamily", "error_family"),
        ("error_family", "error_family"),
        ("normalizedReason", "normalized_reason"),
        ("normalized_reason", "normalized_reason"),
        ("exceptionClass", "exception_class"),
        ("exception_class", "exception_class"),
        ("connectorId", "connector_id"),
        ("connector_id", "connector_id"),
        ("connectorName", "connector_name"),
        ("connector_name", "connector_name"),
        ("topic", "topic"),
    ]);
    validate_order(order_by, &allowed, "last_seen_ms:desc,id:desc")
}

fn record_order(order_by: Option<&str>) -> Result<String, SvcError> {
    let allowed = HashMap::from([
        ("id", "id"),
        ("firstSeenMs", "first_seen_ms"),
        ("first_seen_ms", "first_seen_ms"),
        ("lastSeenMs", "last_seen_ms"),
        ("last_seen_ms", "last_seen_ms"),
        ("status", "status"),
        ("recordKey", "record_key"),
        ("record_key", "record_key"),
        ("partition", "partition"),
        ("offset", "offset"),
        ("errorCode", "error_code"),
        ("error_code", "error_code"),
        ("errorFamily", "error_family"),
        ("error_family", "error_family"),
    ]);
    validate_order(order_by, &allowed, "last_seen_ms:desc,id:desc")
}

fn group_condition(
    dto: &DbzDeadLetterGroupQueryDto,
    start_ms: i64,
    end_ms: i64,
) -> Result<Condition, SvcError> {
    if let Some(state) = dto.recovery_state.as_deref() {
        if state != RECOVERY_UNVERIFIABLE {
            return Err(anyhow!(
                "dbz 无下游成功回执，recoveryState 仅支持 {RECOVERY_UNVERIFIABLE}"
            )
            .into());
        }
    }
    let mut condition = Condition::all()
        .add(GroupColumn::LastSeenMs.gte(start_ms))
        .add(GroupColumn::LastSeenMs.lte(end_ms));
    if let Some(id) = dto.connector_id {
        condition = condition.add(GroupColumn::ConnectorId.eq(i64::from(id)));
    }
    if let Some(name) = dto.connector_name.as_deref().and_then(non_empty_ref) {
        condition = condition.add(GroupColumn::ConnectorName.eq(name));
    }
    if let Some(topic) = dto.topic.as_deref().and_then(non_empty_ref) {
        condition = condition.add(GroupColumn::Topic.eq(topic));
    }
    if let Some(stage) = dto.stage.as_deref().and_then(non_empty_ref) {
        condition = condition.add(GroupColumn::Stage.eq(stage));
    }
    if let Some(code) = dto.error_code.as_deref().and_then(non_empty_ref) {
        condition = condition.add(GroupColumn::ErrorCode.eq(code));
    }
    if let Some(family) = dto.error_family.as_deref().and_then(non_empty_ref) {
        condition = condition.add(GroupColumn::ErrorFamily.eq(family));
    }
    if let Some(state) = dto.recovery_state.as_deref() {
        condition = condition.add(GroupColumn::RecoveryState.eq(state));
    }
    if let Some(complete) = dto.evidence_complete {
        condition = condition.add(GroupColumn::EvidenceComplete.eq(complete));
    }
    let keyword = dto.keyword.as_deref().and_then(non_empty_ref);
    if has_record_filter(dto) {
        // 状态/坐标是硬筛选，即使关键字命中组字段也不能绕过。
        condition = condition.add(Expr::exists(group_record_exists(dto, None)));
    }
    if let Some(keyword) = keyword {
        // 多关键字 AND：每个关键字各自「组字段命中 OR 同一条记录命中」，全部满足才保留。
        for pattern in like_patterns(keyword) {
            let group_keyword = Condition::any()
                .add(Expr::col(GroupColumn::ConnectorName).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::Topic).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::ErrorCode).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::ErrorFamily).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::ExceptionClass).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::ExceptionMessage).ilike(like_expr(&pattern)))
                .add(Expr::col(GroupColumn::NormalizedReason).ilike(like_expr(&pattern)));
            // 记录关键字与其它记录条件作用于同一条记录；静态硬筛选已在上方独立约束。
            let record_keyword =
                Expr::exists(group_record_exists(dto, Some(&pattern)));
            condition = condition.add(Condition::any().add(group_keyword).add(record_keyword));
        }
    }
    Ok(condition)
}

fn has_record_filter(dto: &DbzDeadLetterGroupQueryDto) -> bool {
    dto.status.is_some()
        || dto.record_key.is_some()
        || dto.partition.is_some()
        || dto.offset.is_some()
        || dto.dlq_topic.is_some()
        || dto.dlq_partition.is_some()
        || dto.dlq_offset.is_some()
}

fn group_record_exists(
    dto: &DbzDeadLetterGroupQueryDto,
    pattern: Option<&str>,
) -> SelectStatement {
    let mut query = SelectStatement::new();
    query.expr(Expr::val(1)).from(DeadLetterEntity).and_where(
        Expr::col((DeadLetterEntity, DeadLetterColumn::GroupId))
            .eq(&Expr::col((GroupEntity, GroupColumn::Id)))
            .into(),
    );
    let mut condition = Condition::all();
    if let Some(status) = dto.status {
        condition = condition.add(DeadLetterColumn::Status.eq(i16::from(status)));
    }
    if let Some(value) = dto.record_key.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::RecordKey.eq(value));
    }
    if let Some(value) = dto.partition {
        condition = condition.add(DeadLetterColumn::Partition.eq(value));
    }
    if let Some(value) = dto.offset {
        condition = condition.add(DeadLetterColumn::Offset.eq(value));
    }
    if let Some(value) = dto.dlq_topic.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::DlqTopic.eq(value));
    }
    if let Some(value) = dto.dlq_partition {
        condition = condition.add(DeadLetterColumn::DlqPartition.eq(value));
    }
    if let Some(value) = dto.dlq_offset {
        condition = condition.add(DeadLetterColumn::DlqOffset.eq(value));
    }
    if let Some(pattern) = pattern {
        condition = condition.add(
            Condition::any()
                .add(Expr::col(DeadLetterColumn::RecordKey).ilike(like_expr(pattern)))
                .add(Expr::col(DeadLetterColumn::ExceptionClass).ilike(like_expr(pattern)))
                .add(Expr::col(DeadLetterColumn::ExceptionMessage).ilike(like_expr(pattern)))
                .add(Expr::col(DeadLetterColumn::Reason).ilike(like_expr(pattern))),
        );
    }
    query.cond_where(condition);
    query
}

fn record_condition(dto: &DbzDeadLetterGroupQueryDto, window: Option<(i64, i64)>) -> Condition {
    let mut condition = Condition::all();
    if let Some((start_ms, end_ms)) = window {
        condition = condition
            .add(DeadLetterColumn::LastSeenMs.gte(start_ms))
            .add(DeadLetterColumn::LastSeenMs.lte(end_ms));
    }
    if let Some(id) = dto.connector_id {
        condition = condition.add(DeadLetterColumn::ConnectorId.eq(i64::from(id)));
    }
    if let Some(value) = dto.connector_name.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::ConnectorName.eq(value));
    }
    if let Some(value) = dto.topic.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::Topic.eq(value));
    }
    if let Some(value) = dto.stage.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::Stage.eq(value));
    }
    if let Some(value) = dto.error_code.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::ErrorCode.eq(value));
    }
    if let Some(value) = dto.error_family.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::ErrorFamily.eq(value));
    }
    if let Some(status) = dto.status {
        condition = condition.add(DeadLetterColumn::Status.eq(i16::from(status)));
    }
    if let Some(value) = dto.evidence_complete {
        condition = condition.add(DeadLetterColumn::EvidenceComplete.eq(value));
    }
    if let Some(value) = dto.record_key.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::RecordKey.eq(value));
    }
    if let Some(value) = dto.partition {
        condition = condition.add(DeadLetterColumn::Partition.eq(value));
    }
    if let Some(value) = dto.offset {
        condition = condition.add(DeadLetterColumn::Offset.eq(value));
    }
    if let Some(value) = dto.dlq_topic.as_deref().and_then(non_empty_ref) {
        condition = condition.add(DeadLetterColumn::DlqTopic.eq(value));
    }
    if let Some(value) = dto.dlq_partition {
        condition = condition.add(DeadLetterColumn::DlqPartition.eq(value));
    }
    if let Some(value) = dto.dlq_offset {
        condition = condition.add(DeadLetterColumn::DlqOffset.eq(value));
    }
    if let Some(keyword) = dto.keyword.as_deref().and_then(non_empty_ref) {
        // 多个关键字之间 AND：每个关键字都能在记录字段的任一列命中。
        for pattern in like_patterns(keyword) {
            condition = condition.add(
                Condition::any()
                    .add(Expr::col(DeadLetterColumn::ConnectorName).ilike(like_expr(&pattern)))
                    .add(Expr::col(DeadLetterColumn::Topic).ilike(like_expr(&pattern)))
                    .add(Expr::col(DeadLetterColumn::RecordKey).ilike(like_expr(&pattern)))
                    .add(Expr::col(DeadLetterColumn::ErrorCode).ilike(like_expr(&pattern)))
                    .add(Expr::col(DeadLetterColumn::ErrorFamily).ilike(like_expr(&pattern)))
                    .add(Expr::col(DeadLetterColumn::ExceptionClass).ilike(like_expr(&pattern)))
                    .add(
                        Expr::col(DeadLetterColumn::ExceptionMessage).ilike(like_expr(&pattern)),
                    )
                    .add(Expr::col(DeadLetterColumn::Reason).ilike(like_expr(&pattern))),
            );
        }
    }
    condition
}

/// 关键字 LIKE 统一显式 `ESCAPE '!'`：模式由 `robotech::keyword::like_pattern` 生成。
fn like_expr(pattern: &str) -> LikeExpr {
    LikeExpr::new(pattern.to_owned()).escape(LIKE_ESCAPE_CHAR)
}

fn non_empty_ref(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

fn group_vo(model: GroupModel) -> DbzDeadLetterGroupVo {
    DbzDeadLetterGroupVo {
        id: U64::from(model.id),
        fingerprint: model.fingerprint,
        connector_id: U64::from(model.connector_id),
        connector_name: model.connector_name,
        topic: model.topic,
        stage: model.stage,
        error_code: model.error_code,
        error_family: model.error_family,
        normalized_reason: model.normalized_reason,
        exception_class: model.exception_class,
        exception_message: model.exception_message,
        reason: model.reason,
        first_seen_ms: model.first_seen_ms,
        last_seen_ms: model.last_seen_ms,
        event_count: model.event_count.max(0) as u64,
        record_count: model.record_count.max(0) as u64,
        retry_count: model.retry_count.max(0) as u64,
        pending_count: model.pending_count.max(0) as u64,
        retried_count: model.retried_count.max(0) as u64,
        discarded_count: model.discarded_count.max(0) as u64,
        manual_handled_count: model.manual_handled_count.max(0) as u64,
        last_retry_ms: model.last_retry_ms,
        last_retry_success: model.last_retry_success,
        last_retry_message: model.last_retry_message,
        recovery_state: model.recovery_state,
        evidence_complete: model.evidence_complete,
    }
}

fn record_summary(model: DeadLetterModel) -> DbzDeadLetterRecordSummaryVo {
    DbzDeadLetterRecordSummaryVo {
        id: U64::from(model.id),
        group_id: model.group_id.map(U64::from),
        connector_id: U64::from(model.connector_id),
        connector_name: model.connector_name,
        topic: model.topic,
        record_key: model.record_key,
        partition: model.partition,
        offset: model.offset,
        error_code: model.error_code,
        error_family: model.error_family,
        exception_class: model.exception_class,
        exception_message: model.exception_message,
        dlq_topic: model.dlq_topic,
        dlq_partition: model.dlq_partition,
        dlq_offset: model.dlq_offset,
        evidence_complete: model.evidence_complete,
        payload_truncated: model.payload_truncated,
        stacktrace_truncated: model.stacktrace_truncated,
        failure_category: model.failure_category.into(),
        failure_subtype: model.failure_subtype.into(),
        can_edit_payload: DbzDeadLetterSvc::can_edit_payload(
            model.failure_category,
            model.failure_subtype,
        ),
        reason: model.reason,
        status: model.status.into(),
        last_retry_success: model.last_retry_success,
        last_retry_ms: model.last_retry_ms,
        last_retry_message: model.last_retry_message,
        retry_count: model.retry_count.max(0) as u32,
        first_seen_ms: model.first_seen_ms,
        last_seen_ms: model.last_seen_ms,
        handled_by: model.handled_by.map(U64::from),
        handled_ms: model.handled_ms,
        remark: model.remark,
    }
}

fn attempt_vo(model: RetryModel, include_payload: bool) -> DbzDeadLetterAttemptVo {
    DbzDeadLetterAttemptVo {
        id: U64::from(model.id),
        dead_letter_id: U64::from(model.dead_letter_id),
        group_id: model.group_id.map(U64::from),
        attempt_no: model.attempt_no.max(0) as u32,
        operator_id: U64::from(model.operator_id),
        payload_mode: model.payload_mode,
        payload: include_payload.then_some(model.payload),
        target_topic: model.target_topic,
        target_partition: model.target_partition,
        success: model.success,
        result_message: model.result_message,
        create_ms: model.create_ms,
    }
}

fn is_abnormal(status: KafkaConnectorStatus) -> bool {
    matches!(
        status,
        KafkaConnectorStatus::Failed | KafkaConnectorStatus::Unassigned
    )
}

fn runtime_state(status: KafkaConnectorStatus) -> &'static str {
    match status {
        KafkaConnectorStatus::Running => "RUNNING",
        KafkaConnectorStatus::Failed => "FAILED",
        KafkaConnectorStatus::Paused => "PAUSED",
        KafkaConnectorStatus::Stopped => "STOPPED",
        KafkaConnectorStatus::Destroyed => "DESTROYED",
        KafkaConnectorStatus::Unassigned => "UNASSIGNED",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::QueryTrait;

    #[test]
    fn order_whitelist_rejects_invalid_column_and_appends_id() {
        let order = group_order(Some("lastSeenMs:desc")).unwrap();
        assert_eq!(order, "last_seen_ms:desc,id:desc");
        assert!(group_order(Some("last_seen_ms;drop table")).is_err());
        assert!(record_order(Some("failureDetail:desc")).is_err());
    }

    #[test]
    fn order_whitelist_accepts_snake_and_camel_for_group_and_record_columns() {
        assert_eq!(
            group_order(Some("error_code:asc,error_family:asc,normalized_reason:desc,exception_class:asc")).unwrap(),
            "error_code:asc,error_family:asc,normalized_reason:desc,exception_class:asc,id:desc"
        );
        assert_eq!(
            group_order(Some("connectorName:asc,topic:asc,manual_handled_count:asc,discarded_count:desc")).unwrap(),
            "connector_name:asc,topic:asc,manual_handled_count:asc,discarded_count:desc,id:desc"
        );
        assert_eq!(
            record_order(Some("record_key:asc,partition:asc,offset:asc,last_seen_ms:desc")).unwrap(),
            "record_key:asc,partition:asc,offset:asc,last_seen_ms:desc,id:desc"
        );
        assert_eq!(
            record_order(Some("recordKey:asc,error_code:asc")).unwrap(),
            "record_key:asc,error_code:asc,id:desc"
        );
    }

    #[test]
    fn time_window_is_bounded_and_rejects_reversed_range() {
        let (start, end) = normalize_window(Some(100), Some(100 + DAY_MS)).unwrap();
        assert_eq!(end - start, DAY_MS);
        assert!(normalize_window(Some(200), Some(100)).is_err());
        assert!(normalize_window(Some(0), Some(MAX_WINDOW_MS + 1)).is_err());
    }

    #[test]
    fn page_size_is_limited() {
        assert_eq!(page_size(None).value(), 20);
        assert_eq!(page_size(Some(U64(10_000))).value(), 200);
        assert_eq!(page_num(Some(U64(0))).value(), 1);
    }

    #[test]
    fn retry_attempt_numbers_come_from_atomic_counter_not_remaining_rows() {
        let sql = normalize_sql_for_static_assert(BEGIN_RETRY_SQL);
        assert!(has_sql(&sql, "set last_attempt_no = last_attempt_no + 1"));
        assert!(has_sql(&sql, "where id = $1 returning last_attempt_no"));
        assert!(has_sql(&sql, "last_retry_ms = $2"));
        assert!(!has_sql(&sql, "count("));
        assert!(!has_sql(&sql, "max(attempt_no)"));

        let migration = normalize_sql_for_static_assert(include_str!(
            "../../migrations/pgsql/20261215174439_dead_letter_last_attempt_no.sql"
        ));
        assert!(has_sql(
            &migration,
            "add column if not exists last_attempt_no int4 not null default 0"
        ));
        assert!(has_sql(&migration, "max(attempt_no) as max_attempt_no"));
        assert!(has_sql(
            &migration,
            "d.last_attempt_no < stats.max_attempt_no"
        ));
        assert!(!has_sql(
            &migration,
            "d.last_attempt_no = stats.max_attempt_no"
        ));
        assert!(!has_sql(&migration, "drop sequence"));
    }

    #[test]
    fn final_delete_rechecks_recent_retry_and_locks_candidates() {
        let lock = normalize_sql_for_static_assert(&lock_dead_letters_sql(3));
        assert!(has_sql(
            &lock,
            "where id in ($1, $2, $3) order by id asc for update"
        ));

        let retention = normalize_sql_for_static_assert(guarded_delete_sql(
            CleanupGuard::Retention { cutoff_ms: 100 },
            2,
        ));
        assert!(retention.starts_with("delete from dbz_dead_letter d"));
        assert!(has_sql(&retention, "d.last_seen_ms < $1"));
        assert!(has_sql(&retention, "r.create_ms >= $1"));
        assert!(has_sql(
            &retention,
            "d.last_retry_ms is null or d.last_retry_ms < $1"
        ));
        assert!(has_sql(&retention, "d.id in ($2, $3)"));
        assert!(has_sql(&retention, "returning d.id, d.group_id"));
        assert!(!has_sql(&retention, "ranked.rn"));

        let limited = normalize_sql_for_static_assert(guarded_delete_sql(
            CleanupGuard::ConnectorLimit {
                cutoff_ms: 100,
                max_per_connector: 50,
            },
            2,
        ));
        assert!(has_sql(&limited, "ranked.rn > $1"));
        assert!(has_sql(&limited, "r.create_ms >= $2"));
        assert!(has_sql(
            &limited,
            "d.last_retry_ms is null or d.last_retry_ms < $2"
        ));
        assert!(has_sql(&limited, "d.id in ($3, $4)"));
        assert!(has_sql(&limited, "returning d.id, d.group_id"));

        let explicit =
            normalize_sql_for_static_assert(guarded_delete_sql(CleanupGuard::Explicit, 1));
        assert!(!has_sql(&explicit, "not exists"));
        assert!(has_sql(&explicit, "d.id in ($1)"));
        assert!(has_sql(&explicit, "returning d.id, d.group_id"));
    }

    #[test]
    fn empty_group_delete_is_locked_and_guarded_by_final_not_exists() {
        let dead_lock = normalize_sql_for_static_assert(LOCK_DEAD_LETTER_SQL);
        let group_lock = normalize_sql_for_static_assert(LOCK_GROUP_SQL);
        let delete = normalize_sql_for_static_assert(DELETE_EMPTY_GROUP_SQL);
        assert!(has_sql(
            &dead_lock,
            "from dbz_dead_letter where id = $1 for update"
        ));
        assert!(has_sql(
            &group_lock,
            "from dbz_dead_letter_group where id = $1 for update"
        ));
        assert!(delete.starts_with("delete from dbz_dead_letter_group g"));
        assert!(has_sql(&delete, "g.id = $1"));
        assert!(has_sql(
            &delete,
            "not exists ( select 1 from dbz_dead_letter d where d.group_id = g.id )"
        ));
        assert!(has_sql(
            &delete,
            "not exists ( select 1 from dbz_dead_letter_retry r where r.group_id = g.id )"
        ));

        let source = include_str!("dbz_dead_letter_analysis_svc.rs");
        let attach = &source[source
            .find("async fn attach_and_refresh")
            .expect("attach exists")
            ..source
                .find("async fn ensure_group")
                .expect("ensure group exists")];
        let dead_pos = attach
            .find("lock_dead_letter")
            .expect("attach locks dead letter");
        let group_pos = attach.find("lock_group").expect("attach locks group");
        assert!(dead_pos < group_pos, "归组必须先锁 dead_letter 再锁 group");
        assert!(source.contains("let mut group_ids = BTreeSet::new()"));
    }

    #[test]
    fn detail_window_preserves_all_history_only_when_both_bounds_absent() {
        assert!(detail_window(None, None).unwrap().is_none());
        let before_now = now_ms() as i64;
        let requested_start = before_now - 100;
        let (start, end) = detail_window(Some(requested_start), None).unwrap().unwrap();
        assert_eq!(start, requested_start);
        assert!(end >= before_now);
        let (start, end) = detail_window(None, Some(500)).unwrap().unwrap();
        assert_eq!((start, end), (500 - DEFAULT_WINDOW_MS, 500));
        assert!(detail_window(Some(200), Some(100)).is_err());
        assert!(detail_window(Some(0), Some(MAX_WINDOW_MS + 1)).is_err());

        // 全局 group/page 仍显式使用默认 30 天，不跟随详情的无界窗口。
        let (start, end) = normalize_window(None, None).unwrap();
        assert_eq!(end - start, DEFAULT_WINDOW_MS);
    }

    #[test]
    fn detail_record_condition_keeps_group_filter_without_time_predicate() {
        let dto = DbzDeadLetterGroupQueryDto::default();
        let condition = record_condition(&dto, None).add(DeadLetterColumn::GroupId.eq(42));
        let sql = normalize_sql_for_static_assert(
            DeadLetterEntity::find()
                .filter(condition)
                .build(DatabaseBackend::Postgres)
                .to_string(),
        );
        assert!(has_sql(&sql, "group_id"));
        assert!(!has_sql(&sql, "last_seen_ms >="));
        assert!(!has_sql(&sql, "last_seen_ms <="));

        let bounded = normalize_sql_for_static_assert(
            DeadLetterEntity::find()
                .filter(record_condition(&dto, Some((10, 20))))
                .build(DatabaseBackend::Postgres)
                .to_string(),
        );
        assert!(has_sql(&bounded, "last_seen_ms >="));
        assert!(has_sql(&bounded, "last_seen_ms <="));
    }

    fn normalize_sql_for_static_assert(sql: impl AsRef<str>) -> std::string::String {
        let normalized: std::string::String = sql
            .as_ref()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace('"', "")
            .to_lowercase();
        normalized
    }

    fn has_sql(sql: &str, expected: &str) -> bool {
        <str>::contains(sql, expected)
    }

    #[test]
    fn status_values_match_existing_contract() {
        assert_eq!(i16::from(DeadLetterStatus::Pending), 0);
        assert_eq!(i16::from(DeadLetterStatus::Retried), 1);
        assert_eq!(i16::from(DeadLetterStatus::Discarded), 2);
        assert_eq!(i16::from(DeadLetterStatus::ManualHandled), 3);
    }

    #[test]
    fn keyword_patterns_use_shared_escape_and_split() {
        // 统一口径（robotech::keyword）：`!` 转义、多关键字空白拆分、大小写不敏感
        assert_eq!(like_patterns("a_b%c"), vec!["%a!_b!%c%"]);
        assert_eq!(like_patterns("张 三"), vec!["%张%", "%三%"]);
        assert_eq!(like_patterns("!"), vec!["%!!%"]);
    }
}
