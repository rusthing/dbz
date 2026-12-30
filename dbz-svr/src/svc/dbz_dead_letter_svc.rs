//! # 死信服务（Kafka Connect DLQ 镜像 + 人工处置）
//!
//! ## 职责边界
//!
//! 坏记录的**产生、重试、保全**全部由 Kafka Connect 负责：部署下游连接器时，
//! [`crate::utils::ensure_sink_dlq_config`] 会把 `errors.tolerance=all`、
//! `errors.deadletterqueue.*`、`errors.retry.*` 写进 `connector_config`，Connect 于是把
//! 处理不了的记录连同 `__connect.errors.*` 上下文头写进 DLQ topic，并正常提交偏移。
//!
//! 本服务只做三件事：
//!
//! 1. **同步**：从 DLQ topic 增量拉取记录，按 `(connector_id, 源 topic, 分区, offset)`
//!    幂等落到 `dbz_dead_letter`，作为可查询、可筛选的页面索引。DLQ topic 本身才是
//!    事实来源，表里删了记录也不会丢 Kafka 里的原始报文。
//! 2. **处置**：待处理 / 已重投 / 已废弃 / 已人工处理，以及备注与处理人，这些是
//!    Connect 没有的「人的结论」，只存在 dbz。
//! 3. **重投**：把报文重新生产回**源 topic**，让 Connect 重新消费一次，而不是绕过
//!    Connect 直接 POST 下游 HTTP 地址。重试策略、转换器、SMT 与 offset 语义因而
//!    和原始链路完全一致。
//!
//! ## 清理与墓碑
//!
//! 「清理」物理删除页面索引（不可恢复），与「废弃」只改状态不同。Kafka 侧没有
//! 「按条件删某几条记录」的接口：`DeleteRecords` 只能把分区前缀截断到某个 offset，
//! compaction 只能按 key 留最新值，而 DLQ 记录的 key 就是源记录的业务主键、并不唯一
//! （同一业务主键反复失败是多条独立死信），压实会把它们塌成一条。所以清理不碰 Kafka，
//! 只往 `dbz_dead_letter_tombstone` 里记**被删记录的坐标**，`sync` 落库时命中墓碑就
//! 跳过——服务重启、游标回到 earliest 重扫之后，「已经清掉」依然成立。墓碑与死信共用
//! 同一个保留期口径，过期后连墓碑一起删。
//!
//! ## 不再做的事
//!
//! - 不再有「业务脚本上报失败」：`/report` 已删除。旧实现里脚本用 HTTP 200 +
//!   `{"result":-2}` 表达业务失败，Connect 认为成功并提交偏移，于是要求脚本主动调
//!   dbz 写死信。脚本漏报、崩溃、网络断都会静默丢数据，而且 Kafka 里没有原始报文。
//!   **新机制的前提是下游把业务失败表达成非 2xx**，否则 Connect 层看不到失败。
//! - 不再有自建重试队列与退避 worker：Connect 的 `errors.retry.timeout`、
//!   `errors.retry.delay.max.ms` 与 HTTP Sink 自己的请求级重试参数（按实现区分键名）
//!   已经覆盖，dbz 再投一遍只会绕过框架、且无法保证顺序与幂等。
//! - 不再按 `(connector_type, connector_id, topic, recordKey)` 合并失败：DLQ 里
//!   每条 Kafka 记录都是独立事件，唯一键改成
//!   `(connector_id, topic, partition, offset)`，重复同步不会覆盖人工结论。带上
//!   `connector_id` 是因为同一源 topic 可能被多条 sink 连接器消费，同一条源记录在
//!   每条连接器上失败都是独立的一条死信，只按源坐标查重会互相吞掉。
//!
//! ## 适用范围
//!
//! Connect 的 DLQ 只对 **sink** 连接器有效（source 侧没有「把外部记录转成 Kafka
//! 记录」这一步），所以 `connector_type` 恒为 `Sink`；上游连接器不产生死信。

use crate::config::{DeadLetterConfig, get_dbz_config};
use crate::dao::DbzDeadLetterDao;
use crate::dic::{
    DeadLetterConnectorType, DeadLetterFailureCategory, DeadLetterFailureSubtype, DeadLetterStatus,
};
use crate::dto::{
    DbzDeadLetterCountDto, DbzDeadLetterDiscardDto, DbzDeadLetterEditPayloadDto,
    DbzDeadLetterMarkHandledDto, DbzDeadLetterPurgeDto, DbzDeadLetterQueryDto,
    DbzDeadLetterRetryDto, DbzDeadLetterUnmarkHandledDto,
};
use crate::mo::dbz_dead_letter::{
    ActiveModel as DeadLetterActiveModel, Column as DeadLetterColumn, Entity as DeadLetterEntity,
    Model as DeadLetterModel,
};
use crate::mo::dbz_dead_letter_tombstone::{
    ActiveModel as TombstoneActiveModel, Column as TombstoneColumn, Entity as TombstoneEntity,
};
use crate::mo::dbz_kafka_broker::{
    Column as BrokerColumn, Entity as BrokerEntity, Model as BrokerModel,
};
use crate::mo::dbz_kafka_connect::Entity as ConnectEntity;
use crate::mo::dbz_sink_connector::{Column as SinkColumn, Entity as SinkEntity};
use crate::svc::DbzDeadLetterAnalysisSvc;
use crate::utils::{
    BrokerConn, HDR_CONNECTOR_NAME, HDR_EXCEPTION_CLASS, HDR_EXCEPTION_MESSAGE,
    HDR_EXCEPTION_STACKTRACE, HDR_OFFSET, HDR_PARTITION, HDR_TOPIC, KafkaBrokerUtils,
    classify_error_detail, dlq_topic, header_text, payload_bytes, payload_value,
};
use crate::vo::{DbzDeadLetterCountVo, DbzDeadLetterRetryResultVo, DbzDeadLetterVo};
use anyhow::anyhow;
use robotech::api::{PageRx, Ro, U64};
use robotech::db::get_db_conn;
use robotech::svc::SvcError;
use rskafka::client::partition::{OffsetAt, UnknownTopicHandling};
use rskafka::record::Record;
use sea_orm::sea_query::{Expr, OnConflict};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, DatabaseConnection, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set,
};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::LazyLock;
use tokio::sync::Mutex;
use tracing::{info, warn};
use wheel_rs::time_utils::now_ms;

/// DLQ 各分区的同步进度：`{broker}|{topic}|{partition}` → 下一条要读的 offset
///
/// 只放在进程内，重启后按 `Earliest` 重新扫一遍：DLQ topic 有 retention，且落库按
/// 四列坐标幂等、遇到已存在的行直接跳过，重扫不会重复，也不会覆盖人工处置结论。
/// 进程内这把锁只用来串行化本进程的分区拉取；**跨副本**并发靠唯一索引 +
/// `upsert_from_dlq` 撞唯一键后的复查兜底，不需要分布式锁。
static DLQ_CURSORS: LazyLock<Mutex<HashMap<String, i64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// 保留清理周期：10 分钟一次
const CLEANUP_INTERVAL_MS: i64 = 10 * 60 * 1_000;

/// 单次清理处理的行数：先取一批写墓碑、再按 id 删除，保证两者是同一批
const PURGE_BATCH: u64 = 500;

/// 容量清理单轮 job 的最大批次数，防止高速积压时无限循环；每批最多 500 条。
const CAPACITY_CLEANUP_MAX_ROUNDS: usize = 20;

const OVER_LIMIT_CANDIDATES_SQL: &str = r#"
    SELECT ranked.id FROM (
        SELECT d.id, d.last_seen_ms, d.last_retry_ms,
               row_number() OVER (
                   PARTITION BY d.connector_type, d.connector_id
                   ORDER BY d.last_seen_ms DESC, d.id DESC
               ) AS rn
        FROM dbz_dead_letter d
    ) ranked
    WHERE ranked.rn > $1
      AND NOT EXISTS (
          SELECT 1 FROM dbz_dead_letter_retry r
          WHERE r.dead_letter_id = ranked.id AND r.create_ms >= $2
      )
      AND (ranked.last_retry_ms IS NULL OR ranked.last_retry_ms < $2)
    ORDER BY ranked.id ASC
    LIMIT $3
"#;

/// 单次 fetch 的最大字节范围
const FETCH_BYTES: std::ops::Range<i32> = 1..1_048_576;

/// # 死信服务
///
/// 没有对应的 CRUD 路由，只有同步、查询、重投、废弃、计数，因此不使用 `#[svc]` 宏。
pub struct DbzDeadLetterSvc;

// SvcError 由框架定义且体积较大，钩子/服务方法的返回类型必须与宏约定一致，
// 无法改成 Box 包裹，这里统一放行该 lint（与 dbz_sink_connector_svc 同一处理）
#[allow(clippy::result_large_err)]
impl DbzDeadLetterSvc {
    /// # 手动同步（页面「同步」按钮）
    ///
    /// jobx 周期任务走 [`Self::sync_from_dlq`]；这里包一层给 HTTP 用。
    pub async fn sync() -> Result<Ro<u64>, SvcError> {
        let count = Self::sync_from_dlq()
            .await
            .map_err(|e| SvcError::from(anyhow!("同步 Kafka Connect DLQ 失败: {e}")))?;
        Ok(Ro::success(format!("已同步 {count} 条死信")).extra(Some(count)))
    }

    /// # 从 Kafka Connect DLQ 增量同步死信
    ///
    /// 遍历 dbz 纳管的每个 Kafka 集群（按 broker 地址去重），拉取全局 DLQ topic 的
    /// 全部分区。同步失败不影响其它集群：单个集群连不上只记日志。
    ///
    /// 由独立的 jobx 死信同步计划（`[dbz.dead-letter.sync-job]`）周期触发，页面
    /// 「同步」按钮也能手动触发。
    ///
    /// ## 返回值
    /// * `Ok(u64)` - 本轮新落库的死信条数
    pub async fn sync_from_dlq() -> anyhow::Result<u64> {
        let cfg = current_config();
        if !cfg.enabled {
            return Ok(0);
        }
        let topic = dlq_topic(&cfg).to_string();
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let brokers = BrokerEntity::find()
            .filter(BrokerColumn::Enabled.eq(true))
            .all(db.as_ref())
            .await?;

        let mut seen = HashSet::new();
        let mut total = 0u64;
        // 保留期起点本轮只算一次：同步与清理必须用同一口径，否则「刚入库就被清掉」
        // 或「清掉了又被重扫插回来」
        let cutoff_ms = retention_cutoff(&cfg);
        for broker in brokers {
            if !seen.insert(broker.bootstrap_servers.clone()) {
                continue;
            }
            match Self::sync_one_cluster(db.as_ref(), &broker, &topic, &cfg, cutoff_ms).await {
                Ok(count) => total += count,
                Err(e) => warn!("从 Kafka 集群<{}>同步 DLQ<{}>失败: {e}", broker.name, topic),
            }
        }

        if let Err(e) = Self::maybe_cleanup(db.as_ref(), &cfg).await {
            warn!("死信保留清理失败: {e}");
        }
        Ok(total)
    }

    /// # 同步一个 Kafka 集群上的 DLQ topic
    async fn sync_one_cluster(
        db: &DatabaseConnection,
        broker: &BrokerModel,
        topic: &str,
        cfg: &DeadLetterConfig,
        cutoff_ms: i64,
    ) -> anyhow::Result<u64> {
        let conn = BrokerConn::from_model(broker);
        let client = KafkaBrokerUtils::connect(&conn).await?;
        let topics = client.list_topics().await?;
        // DLQ topic 由 Connect 在第一次坏记录出现时自动创建，还没有死信时不存在是正常的
        let Some(metadata) = topics.iter().find(|one| one.name == topic) else {
            return Ok(0);
        };

        let mut total = 0u64;
        for partition in &metadata.partitions {
            let client = client
                .partition_client(topic, *partition, UnknownTopicHandling::Error)
                .await?;
            let earliest = client.get_offset(OffsetAt::Earliest).await?;
            let latest = client.get_offset(OffsetAt::Latest).await?;
            let cursor_key = format!("{}|{}|{}", broker.bootstrap_servers, topic, partition);
            let mut cursors = DLQ_CURSORS.lock().await;
            // DLQ topic 被删后重建 / retention 清到新起点时，进程内游标会跑到 latest 后面，
            // 这时必须从 earliest 重新扫，否则该分区永远同步不到新记录。
            let stored = cursors.get(&cursor_key).copied().unwrap_or(earliest);
            let start = if stored > latest {
                earliest
            } else {
                stored.max(earliest)
            };
            if start >= latest {
                continue;
            }
            let (records, _) = match client.fetch_records(start, FETCH_BYTES, 500).await {
                Ok(result) => result,
                Err(e) => {
                    drop(cursors);
                    return Err(anyhow!("拉取 DLQ<{topic}>分区<{partition}>失败: {e}"));
                }
            };
            let batch: Vec<_> = records
                .iter()
                .take(cfg.sync_batch_size.max(1) as usize)
                .collect();
            for record in &batch {
                // 只数真正新落库的条数：重扫命中的旧记录不该算进「已同步 N 条」
                if Self::upsert_from_dlq(
                    db,
                    topic,
                    *partition,
                    record,
                    cutoff_ms,
                    cfg.max_evidence_chars.max(1) as usize,
                )
                .await?
                {
                    total += 1;
                }
            }
            if let Some(last) = batch.last() {
                cursors.insert(cursor_key, last.offset + 1);
            }
            drop(cursors);
        }
        Ok(total)
    }

    /// # 把一条 DLQ 记录落成页面索引
    ///
    /// 重复同步（多副本、进程重启后重扫）时按
    /// `(connector_id, topic, partition, offset)` 查到已存在就直接返回：DLQ 记录
    /// 是不可变的，重扫没有新信息，更不该把「已人工处理」重置回「待处理」。
    ///
    /// 返回是否**新增**了一行，供同步计数使用。
    async fn upsert_from_dlq(
        db: &DatabaseConnection,
        dlq_topic: &str,
        dlq_partition: i32,
        entry: &rskafka::record::RecordAndOffset,
        cutoff_ms: i64,
        max_evidence_chars: usize,
    ) -> anyhow::Result<bool> {
        let headers = &entry.record.headers;
        // 早于保留期的记录直接跳过。清理只删页面索引，而游标在进程内 —— 重启后游标回到
        // earliest 重扫，被清掉的行会以「待处理」重新插回来，人工处置结论白做一遍。
        // 用同一条时间线拦掉，重扫才真的幂等。
        let occurred_ms = entry.record.timestamp.timestamp_millis();
        if occurred_ms < cutoff_ms {
            return Ok(false);
        }
        // 没开 context headers 时拿不到源坐标，用 DLQ 自身坐标兜底，保证仍能入库；
        // 但“用于幂等的兜底值”不能被标记成完整的源证据。
        let source_topic_context = header_text(headers, HDR_TOPIC);
        let source_partition_context =
            header_text(headers, HDR_PARTITION).and_then(|text| text.parse::<i32>().ok());
        let source_offset_context =
            header_text(headers, HDR_OFFSET).and_then(|text| text.parse::<i64>().ok());
        let source_topic_has_context = source_topic_context.is_some();
        let source_partition_has_context = source_partition_context.is_some();
        let source_offset_has_context = source_offset_context.is_some();
        let source_topic =
            source_topic_context.unwrap_or_else(|| format!("{dlq_topic}:no-context"));
        let source_partition = source_partition_context.unwrap_or(dlq_partition);
        let source_offset = source_offset_context.unwrap_or(entry.offset);
        let connector_name = header_text(headers, HDR_CONNECTOR_NAME).unwrap_or_default();
        let exception_class = header_text(headers, HDR_EXCEPTION_CLASS).unwrap_or_default();
        let exception_message = header_text(headers, HDR_EXCEPTION_MESSAGE).unwrap_or_default();
        let full_stacktrace = header_text(headers, HDR_EXCEPTION_STACKTRACE).unwrap_or_default();
        let stacktrace_truncated = full_stacktrace.chars().count() > max_evidence_chars;
        let stacktrace = truncate(&full_stacktrace, max_evidence_chars);

        // 幂等键必须包含连接器：同一源 topic 常被多条 sink 连接器订阅，同一条源记录
        // 在每条连接器上失败都会各自写一条 DLQ 记录。连接器名反查不到本地记录时
        // connector_id 记 0，此时只有连接器名能把「未纳管的多个连接器」区分开。
        let connector_id = Self::find_sink_id(db, &connector_name).await;
        let connector_name_key = truncate(&connector_name, 255);
        // 已经被人工清理过的记录不再插回索引：清理只删行，坐标记在墓碑里；重启后游标
        // 回到 earliest 会重扫到这里，没有这道拦截清理结论就白做一遍。
        if Self::dead_letter_tombstoned(
            db,
            &connector_name_key,
            connector_id,
            &source_topic,
            source_partition,
            source_offset,
        )
        .await?
        {
            return Ok(false);
        }
        if Self::dead_letter_exists(
            db,
            &connector_name_key,
            connector_id,
            &source_topic,
            source_partition,
            source_offset,
        )
        .await?
        {
            return Ok(false);
        }
        let payload_bytes = entry.record.value.as_deref().unwrap_or_default();
        let payload_truncated =
            String::from_utf8_lossy(payload_bytes).chars().count() > max_evidence_chars;
        let classification = classify_error_detail(&exception_class, &exception_message);
        let category = i16::from(classification.category);
        let subtype = i16::from(classification.subtype);
        let evidence_complete = source_topic_has_context
            && source_partition_has_context
            && source_offset_has_context
            && !exception_class.is_empty()
            && !exception_message.is_empty()
            && !stacktrace.is_empty()
            && !payload_truncated
            && !stacktrace_truncated;
        let detail = format!(
            "Kafka Connect DLQ<{dlq_topic}:{dlq_partition}:{}>\n异常类: {exception_class}\n异常消息: {exception_message}\n堆栈: {stacktrace}",
            entry.offset
        );
        let payload = if payload_truncated {
            let preview = truncate(&String::from_utf8_lossy(payload_bytes), max_evidence_chars);
            serde_json::json!({
                "__raw_utf8": preview,
                "__truncated": true,
                "__original_bytes": payload_bytes.len(),
            })
        } else {
            payload_value(payload_bytes)
        };
        let record_key = entry
            .record
            .key
            .as_deref()
            .map(|bytes| truncate(&String::from_utf8_lossy(bytes), 512))
            .unwrap_or_default();
        let now = now_ms() as i64;

        let active = DeadLetterActiveModel {
            connector_type: Set(i16::from(DeadLetterConnectorType::Sink)),
            connector_id: Set(connector_id),
            connector_name: Set(connector_name_key.clone()),
            topic: Set(source_topic.clone()),
            record_key: Set(record_key),
            partition: Set(Some(source_partition)),
            offset: Set(Some(source_offset)),
            payload: Set(payload),
            failure_category: Set(category),
            failure_subtype: Set(subtype),
            group_id: Set(None),
            error_code: Set(classification.error_code),
            error_family: Set(classification.error_family),
            stage: Set(crate::svc::dbz_dead_letter_analysis_svc::STAGE_SINK_WRITE.to_string()),
            normalized_reason: Set(classification.normalized_reason),
            exception_class: Set((!exception_class.is_empty()).then_some(exception_class)),
            exception_message: Set((!exception_message.is_empty()).then_some(exception_message)),
            dlq_topic: Set(Some(dlq_topic.to_string())),
            dlq_partition: Set(Some(dlq_partition)),
            dlq_offset: Set(Some(entry.offset)),
            evidence_complete: Set(evidence_complete),
            payload_truncated: Set(Some(payload_truncated)),
            stacktrace_truncated: Set(Some(stacktrace_truncated)),
            reason: Set(classification.reason),
            failure_detail: Set(detail),
            retry_count: Set(0),
            first_seen_ms: Set(occurred_ms),
            last_seen_ms: Set(occurred_ms),
            status: Set(i16::from(DeadLetterStatus::Pending)),
            handled_by: Set(None),
            handled_ms: Set(None),
            remark: Set(None),
            pending_payload: Set(None),
            payload_edited_by: Set(None),
            payload_edited_ms: Set(None),
            creater_id: Set(0),
            create_ms: Set(now),
            updater_id: Set(0),
            update_ms: Set(now),
            ..Default::default()
        };
        let inserted = match DbzDeadLetterDao::insert(active, db).await {
            Ok(model) => Some(model),
            Err(e) => {
                // 多副本的 jobx 可能同时同步到同一条 DLQ 记录，落库会撞唯一索引。
                // 复查到行就当成本轮跳过；其它错误照常上抛，不吞真实故障。
                if Self::dead_letter_exists(
                    db,
                    &connector_name_key,
                    connector_id,
                    &source_topic,
                    source_partition,
                    source_offset,
                )
                .await?
                {
                    return Ok(false);
                }
                return Err(e.into());
            }
        };
        if let Some(model) = inserted {
            DbzDeadLetterAnalysisSvc::after_insert(db, &model).await;
        }
        info!(
            "同步 Connect 死信: connector={connector_name}(id={connector_id}) dlq={dlq_topic}:{dlq_partition}:{} source={source_partition}/{source_offset}",
            entry.offset
        );
        Ok(true)
    }

    /// 按幂等键查重；查重与插入之间不持分布式锁，靠这里的复查兜并发
    async fn dead_letter_exists(
        db: &DatabaseConnection,
        connector_name: &str,
        connector_id: i64,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> anyhow::Result<bool> {
        Ok(DeadLetterEntity::find()
            .filter(
                Condition::all()
                    .add(DeadLetterColumn::ConnectorName.eq(connector_name))
                    .add(DeadLetterColumn::ConnectorId.eq(connector_id))
                    .add(DeadLetterColumn::Topic.eq(topic))
                    .add(DeadLetterColumn::Partition.eq(partition))
                    .add(DeadLetterColumn::Offset.eq(offset)),
            )
            .one(db)
            .await?
            .is_some())
    }

    /// 按墓碑坐标判定这条 DLQ 记录是否已被清理过
    ///
    /// 与 [`Self::dead_letter_exists`] 同样按幂等键匹配：墓碑的坐标口径必须和索引
    /// 完全一致，否则重扫时对不上、清理结论又会跑回来。
    async fn dead_letter_tombstoned(
        db: &DatabaseConnection,
        connector_name: &str,
        connector_id: i64,
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> anyhow::Result<bool> {
        Ok(TombstoneEntity::find()
            .filter(
                Condition::all()
                    .add(TombstoneColumn::ConnectorName.eq(connector_name))
                    .add(TombstoneColumn::ConnectorId.eq(connector_id))
                    .add(TombstoneColumn::Topic.eq(topic))
                    .add(TombstoneColumn::Partition.eq(partition))
                    .add(TombstoneColumn::Offset.eq(offset)),
            )
            .one(db)
            .await?
            .is_some())
    }

    /// 按 Connect 头里的连接器名反查本地下游连接器 ID，用于页面角标与筛选
    async fn find_sink_id(db: &DatabaseConnection, connector_name: &str) -> i64 {
        if connector_name.is_empty() {
            return 0;
        }
        SinkEntity::find()
            .filter(SinkColumn::ConnectorName.eq(connector_name))
            .one(db)
            .await
            .ok()
            .flatten()
            .map(|one| one.id)
            .unwrap_or(0)
    }

    /// # 分页查询死信
    pub async fn page(dto: DbzDeadLetterQueryDto) -> Result<Ro<PageRx<DbzDeadLetterVo>>, SvcError> {
        Self::page_with_extra(dto, Condition::all(), None).await
    }

    /// 同 `page`，额外叠加一组由 `search/page` 口径翻译出的列筛选条件。
    pub async fn page_with_extra(
        dto: DbzDeadLetterQueryDto,
        extra: Condition,
        order_by: Option<&str>,
    ) -> Result<Ro<PageRx<DbzDeadLetterVo>>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;

        let mut condition = Condition::all();
        // Connect 的 DLQ 只对下游连接器有效，不传类型时默认只看下游；
        // 显式传了类型就以调用方为准，不能和固定条件叠加（叠加后必然恒为空）。
        match dto.connector_type {
            Some(connector_type) => {
                condition =
                    condition.add(DeadLetterColumn::ConnectorType.eq(i16::from(connector_type)));
            }
            None => {
                condition = condition.add(
                    DeadLetterColumn::ConnectorType.eq(i16::from(DeadLetterConnectorType::Sink)),
                );
            }
        }
        if let Some(connector_id) = dto.connector_id {
            condition = condition.add(DeadLetterColumn::ConnectorId.eq(i64::from(connector_id)));
        }
        if let Some(status) = dto.status {
            condition = condition.add(DeadLetterColumn::Status.eq(i16::from(status)));
        }
        if let Some(topic) = dto.topic.filter(|topic| !topic.trim().is_empty()) {
            condition = condition.add(DeadLetterColumn::Topic.eq(topic.trim()));
        }
        if let Some(category) = dto.failure_category {
            condition = condition.add(DeadLetterColumn::FailureCategory.eq(i16::from(category)));
        }
        if let Some(subtype) = dto.failure_subtype {
            condition = condition.add(DeadLetterColumn::FailureSubtype.eq(i16::from(subtype)));
        }
        if let Some(reason) = dto.reason.filter(|reason| !reason.trim().is_empty()) {
            condition = condition.add(DeadLetterColumn::Reason.contains(reason.trim()));
        }
        if let Some(start_ms) = dto.start_ms {
            condition = condition.add(DeadLetterColumn::LastSeenMs.gte(start_ms));
        }
        if let Some(end_ms) = dto.end_ms {
            condition = condition.add(DeadLetterColumn::LastSeenMs.lte(end_ms));
        }

        let page_num = dto._page.unwrap_or(U64(1));
        let page_size = U64(dto
            ._size
            .map(|size| size.value())
            .unwrap_or(20)
            .clamp(1, 200));

        condition = condition.add(extra);

        let (page_num, total, models) = DbzDeadLetterDao::page_by_condition::<_, DeadLetterModel>(
            condition,
            &Some(dead_letter_order(order_by)),
            page_num,
            page_size,
            db.as_ref(),
        )
        .await?;

        Ok(Ro::success("查询死信记录成功".to_string()).extra(Some(
            PageRx::builder()
                .page_num(page_num)
                .total(total)
                .list(models.into_iter().map(to_vo).collect())
                .build(),
        )))
    }

    /// # 待处理计数
    ///
    /// 不传连接器时按连接器分组返回全部，前端一次请求即可给每张卡片挂角标。
    pub async fn pending_count(
        dto: DbzDeadLetterCountDto,
    ) -> Result<Ro<Vec<DbzDeadLetterCountVo>>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;

        let mut condition = Condition::all()
            .add(DeadLetterColumn::Status.eq(i16::from(DeadLetterStatus::Pending)))
            .add(DeadLetterColumn::ConnectorType.eq(i16::from(DeadLetterConnectorType::Sink)));
        if let Some(connector_type) = dto.connector_type {
            condition =
                condition.add(DeadLetterColumn::ConnectorType.eq(i16::from(connector_type)));
        }
        if let Some(connector_id) = dto.connector_id {
            condition = condition.add(DeadLetterColumn::ConnectorId.eq(i64::from(connector_id)));
        }

        let rows = DeadLetterEntity::find()
            .select_only()
            .column(DeadLetterColumn::ConnectorType)
            .column(DeadLetterColumn::ConnectorId)
            .expr_as(
                sea_orm::sea_query::Func::count(Expr::col(DeadLetterColumn::Id)),
                "count",
            )
            .filter(condition)
            .group_by(DeadLetterColumn::ConnectorType)
            .group_by(DeadLetterColumn::ConnectorId)
            .into_tuple::<(i16, i64, i64)>()
            .all(db.as_ref())
            .await
            .map_err(|e| anyhow!("统计待处理死信失败: {e}"))?;

        let list = rows
            .into_iter()
            .map(
                |(connector_type, connector_id, count)| DbzDeadLetterCountVo {
                    connector_type: connector_type.into(),
                    connector_id: U64::from(connector_id),
                    count: count.max(0) as u64,
                },
            )
            .collect();
        Ok(Ro::success("查询待处理死信数量成功".to_string()).extra(Some(list)))
    }

    /// # 批量重投
    ///
    /// 把报文重新生产回**源 topic**（写回 Kafka，让 Connect 再消费一次），不是绕过
    /// Connect 直接 POST 下游 HTTP 地址。成功转「已重投」，失败保持原状态并回写原因。
    ///
    /// `payload` 不传时按 DLQ 里的原始报文重投；传入修改后的报文时只允许单条，
    /// 且必须符合分类白名单。修改后的报文另存，原始报文不覆盖。
    pub async fn retry(
        dto: DbzDeadLetterRetryDto,
        operator_id: U64,
    ) -> Result<Ro<Vec<DbzDeadLetterRetryResultVo>>, SvcError> {
        if dto.ids.is_empty() {
            return Err(anyhow!("ids 不能为空").into());
        }
        if dto.payload.is_some() && dto.ids.len() > 1 {
            return Err(anyhow!("修改报文后重投只支持单条记录").into());
        }
        let edited_payload = match dto.payload.as_deref() {
            Some(text) => {
                Some(Self::parse_payload_text(text).map_err(|e| anyhow!("待投报文校验失败: {e}"))?)
            }
            None => None,
        };
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;

        let mut results = Vec::with_capacity(dto.ids.len());
        for id in dto.ids {
            let result = match Self::retry_one(
                db.as_ref(),
                id,
                operator,
                now,
                dto.remark.as_deref(),
                edited_payload.as_ref(),
            )
            .await
            {
                Ok(result) => result,
                // 仅捕获 retry_one 提前返回的 Err。Kafka 写回失败已经在内部转换为
                // Ok(success=false)，不会进入这里，也不会重复写 last_retry/尝试历史。
                Err(error) => Self::retry_error_result(id, error),
            };
            results.push(result);
        }

        Ok(Ro::success("重投完成".to_string()).extra(Some(results)))
    }

    /// 将单条重投的前置校验/数据库异常转换为批量结果，避免中断后续 ID。
    fn retry_error_result(id: U64, error: anyhow::Error) -> DbzDeadLetterRetryResultVo {
        DbzDeadLetterRetryResultVo {
            id,
            success: false,
            message: format!("重投死信<{}>失败: {error}", id.value()),
        }
    }

    /// # 保存待投报文（不重投）
    ///
    /// 原始报文 `payload` 永不覆盖，这里只写 `pending_payload` 与编辑审计字段。
    /// 只有「异常分类为字段不合规」的记录允许调用。
    pub async fn edit_payload(
        dto: DbzDeadLetterEditPayloadDto,
        operator_id: U64,
    ) -> Result<Ro<DbzDeadLetterVo>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;

        let model = DeadLetterEntity::find_by_id(i64::from(dto.id))
            .one(db.as_ref())
            .await
            .map_err(|e| anyhow!("查询死信记录失败: {e}"))?
            .ok_or_else(|| anyhow!("死信记录不存在"))?;
        if model.status == i16::from(DeadLetterStatus::ManualHandled) {
            return Err(anyhow!("该记录已标记「已人工处理」，如需修改请先撤销").into());
        }

        Self::ensure_editable(&model)?;
        let payload =
            Self::parse_payload_text(&dto.payload).map_err(|e| anyhow!("待投报文校验失败: {e}"))?;
        Self::validate_field_payload(&payload, None)
            .map_err(|e| SvcError::from(anyhow!("待投报文校验失败: {e}")))?;

        let mut active: DeadLetterActiveModel = model.into();
        // 序号只由 begin_retry 的原子 UPDATE 推进，普通编辑不得用旧快照回写。
        active.last_attempt_no = sea_orm::ActiveValue::NotSet;
        active.last_retry_ms = sea_orm::ActiveValue::NotSet;
        active.pending_payload = Set(Some(payload.clone()));
        active.payload_edited_by = Set(Some(operator));
        active.payload_edited_ms = Set(Some(now));
        active.updater_id = Set(operator);
        active.update_ms = Set(now);
        let model = DbzDeadLetterDao::update(active, db.as_ref()).await?;

        Ok(Ro::success("待投报文已保存".to_string()).extra(Some(to_vo(model))))
    }

    /// # 批量废弃
    ///
    /// 只改状态与处理信息，不删行，保留追溯。注意 DLQ topic 里的原始记录仍在，
    /// 废弃只是 dbz 页面上的结论。
    pub async fn discard(
        dto: DbzDeadLetterDiscardDto,
        operator_id: U64,
    ) -> Result<Ro<()>, SvcError> {
        if dto.ids.is_empty() {
            return Err(anyhow!("ids 不能为空").into());
        }
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;
        let remark = dto.remark.as_deref().map(|value| truncate(value, 500));
        let ids: Vec<i64> = dto.ids.into_iter().map(i64::from).collect();

        let updated = DeadLetterEntity::update_many()
            .col_expr(
                DeadLetterColumn::Status,
                Expr::value(i16::from(DeadLetterStatus::Discarded)),
            )
            .col_expr(DeadLetterColumn::HandledBy, Expr::value(operator))
            .col_expr(DeadLetterColumn::HandledMs, Expr::value(now))
            .col_expr(DeadLetterColumn::Remark, Expr::value(remark))
            .col_expr(DeadLetterColumn::UpdaterId, Expr::value(operator))
            .col_expr(DeadLetterColumn::UpdateMs, Expr::value(now))
            .filter(DeadLetterColumn::Id.is_in(ids.clone()))
            .filter(DeadLetterColumn::Status.ne(i16::from(DeadLetterStatus::Retried)))
            .exec(db.as_ref())
            .await
            .map_err(|e| anyhow!("更新死信状态失败: {e}"))?;
        DbzDeadLetterAnalysisSvc::after_records_changed(db.as_ref(), &ids).await;

        // 计数按实际影响行数：重复 ID 或不存在/已重投的记录不算进去
        Ok(Ro::success(format!(
            "已废弃 {} 条死信（跳过 {} 条不存在或已重投的记录）",
            updated.rows_affected,
            (ids.len() as u64).saturating_sub(updated.rows_affected)
        )))
    }

    /// # 批量标记「已人工处理」
    pub async fn mark_handled(
        dto: DbzDeadLetterMarkHandledDto,
        operator_id: U64,
    ) -> Result<Ro<()>, SvcError> {
        if dto.ids.is_empty() {
            return Err(anyhow!("ids 不能为空").into());
        }
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;
        let remark = dto.remark.as_deref().map(|value| truncate(value, 500));
        let ids: Vec<i64> = dto.ids.into_iter().map(i64::from).collect();

        let updated = DeadLetterEntity::update_many()
            .col_expr(
                DeadLetterColumn::Status,
                Expr::value(i16::from(DeadLetterStatus::ManualHandled)),
            )
            .col_expr(DeadLetterColumn::HandledBy, Expr::value(operator))
            .col_expr(DeadLetterColumn::HandledMs, Expr::value(now))
            .col_expr(DeadLetterColumn::Remark, Expr::value(remark))
            .col_expr(DeadLetterColumn::UpdaterId, Expr::value(operator))
            .col_expr(DeadLetterColumn::UpdateMs, Expr::value(now))
            .filter(DeadLetterColumn::Id.is_in(ids.clone()))
            .filter(DeadLetterColumn::Status.eq(i16::from(DeadLetterStatus::Pending)))
            .exec(db.as_ref())
            .await
            .map_err(|e| anyhow!("标记已人工处理失败: {e}"))?;
        DbzDeadLetterAnalysisSvc::after_records_changed(db.as_ref(), &ids).await;

        Ok(Ro::success(format!(
            "已标记 {} 条死信为人工处理（跳过 {} 条非待处理记录）",
            updated.rows_affected,
            ids.len() as u64 - updated.rows_affected.min(ids.len() as u64)
        )))
    }

    /// # 批量撤销「已人工处理」
    pub async fn unmark_handled(
        dto: DbzDeadLetterUnmarkHandledDto,
        operator_id: U64,
    ) -> Result<Ro<()>, SvcError> {
        if dto.ids.is_empty() {
            return Err(anyhow!("ids 不能为空").into());
        }
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;
        let ids: Vec<i64> = dto.ids.into_iter().map(i64::from).collect();

        let updated = DeadLetterEntity::update_many()
            .col_expr(
                DeadLetterColumn::Status,
                Expr::value(i16::from(DeadLetterStatus::Pending)),
            )
            .col_expr(
                DeadLetterColumn::HandledBy,
                Expr::value(sea_orm::Value::BigInt(None)),
            )
            .col_expr(
                DeadLetterColumn::HandledMs,
                Expr::value(sea_orm::Value::BigInt(None)),
            )
            .col_expr(
                DeadLetterColumn::Remark,
                Expr::value(sea_orm::Value::String(None)),
            )
            .col_expr(DeadLetterColumn::UpdaterId, Expr::value(operator))
            .col_expr(DeadLetterColumn::UpdateMs, Expr::value(now))
            .filter(DeadLetterColumn::Id.is_in(ids.clone()))
            .filter(DeadLetterColumn::Status.eq(i16::from(DeadLetterStatus::ManualHandled)))
            .exec(db.as_ref())
            .await
            .map_err(|e| anyhow!("撤销人工处理失败: {e}"))?;
        DbzDeadLetterAnalysisSvc::after_records_changed(db.as_ref(), &ids).await;

        Ok(Ro::success(format!(
            "已撤销 {} 条死信的人工处理结论",
            updated.rows_affected
        )))
    }

    /// # 单条重投（人工触发）
    ///
    /// 把报文写回源 topic，交给 Kafka Connect 重新走一遍完整的 sink 链路。
    /// 无论成败都回写 `last_retry_*`，原始 `payload` 始终不动。
    async fn retry_one(
        db: &DatabaseConnection,
        id: U64,
        operator: i64,
        now: i64,
        remark: Option<&str>,
        edited_payload: Option<&Value>,
    ) -> anyhow::Result<DbzDeadLetterRetryResultVo> {
        let Some(model) = DeadLetterEntity::find_by_id(i64::from(id)).one(db).await? else {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "死信记录不存在".to_string(),
            });
        };

        if model.status == i16::from(DeadLetterStatus::Retried) {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "该记录已重投成功，无需重复重投".to_string(),
            });
        }
        if model.status == i16::from(DeadLetterStatus::ManualHandled) {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "该记录已标记「已人工处理」，如需重投请先撤销".to_string(),
            });
        }
        // 已废弃是明确的人工结论，单条与批量口径一致：都不再重投
        if model.status == i16::from(DeadLetterStatus::Discarded) {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "该记录已废弃，不再重投".to_string(),
            });
        }
        if model.payload_truncated == Some(true) && edited_payload.is_none() {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "原始报文超过保存上限且已截断，禁止直接重投不完整快照；请从 DLQ 核对完整原文，或在允许修改时提交完整报文".to_string(),
            });
        }

        let mut payload_to_post = model.payload.clone();
        if let Some(payload) = edited_payload {
            Self::ensure_editable(&model)?;
            Self::validate_field_payload(payload, None)
                .map_err(|e| anyhow!("待投报文校验失败: {e}"))?;
            payload_to_post = payload.clone();
        }

        let payload_mode = if edited_payload.is_some() {
            "modified"
        } else {
            "original"
        };
        let Some(attempt_no) =
            DbzDeadLetterAnalysisSvc::begin_retry(db, model.id, operator, now).await?
        else {
            return Ok(DbzDeadLetterRetryResultVo {
                id,
                success: false,
                message: "死信记录已被清理，取消本次重投".to_string(),
            });
        };
        let post_result = Self::produce_back(db, &model, &payload_to_post).await;
        let success = post_result.is_ok();
        let message = match &post_result {
            Ok(()) => "已写回源 topic，等待 Kafka Connect 重新消费".to_string(),
            Err(error) => error.clone(),
        };

        let outcome = update_retry_result(
            db,
            model.id,
            attempt_no,
            operator,
            now,
            remark,
            edited_payload,
            success,
            &message,
        )
        .await?;
        if let RetryResultUpdate::Updated(updated) = &outcome {
            if updated.group_id.is_none() {
                DbzDeadLetterAnalysisSvc::after_insert(db, updated).await;
            }
        }

        // 三种更新结果都保存本次不可变尝试；insert_retry_and_refresh 会重新锁主记录，
        // 若记录已删除则跳过孤儿 retry，不影响 Kafka 的真实写回结果。
        let history_model = DeadLetterEntity::find_by_id(model.id)
            .one(db)
            .await?
            .unwrap_or_else(|| model.clone());
        DbzDeadLetterAnalysisSvc::after_retry(
            db,
            &history_model,
            attempt_no,
            operator,
            payload_mode,
            &payload_to_post,
            success,
            &message,
            now,
        )
        .await;

        let result_message = match outcome {
            RetryResultUpdate::Updated(_) => message,
            RetryResultUpdate::Superseded => {
                format!("{message}；已有更新尝试或人工处置，当前状态未覆盖")
            }
            RetryResultUpdate::Missing => {
                format!("{message}；死信索引已被清理，处置状态与尝试历史未保存")
            }
        };
        Ok(DbzDeadLetterRetryResultVo {
            id,
            success,
            message: result_message,
        })
    }

    /// # 把报文写回源 topic
    ///
    /// broker 归属由 `connector_id → sink → connect → broker` 推导，接口从不接受
    /// 调用方直接传地址。源 topic 可能同时被多条下游连接器消费，重投会让它们都
    /// 再收到一次 —— 这是写回原始 topic 的固有语义，页面与文档都会提示。
    async fn produce_back(
        db: &DatabaseConnection,
        model: &DeadLetterModel,
        payload: &Value,
    ) -> Result<(), String> {
        if model.topic.is_empty() || model.topic.ends_with(":no-context") {
            return Err("DLQ 记录缺少源 topic 上下文，无法确定重投目标".to_string());
        }
        if model.connector_id == 0 {
            return Err(
                "DLQ 记录未归属到下游连接器（连接器名未在本系统登记），无法确定重投目标集群"
                    .to_string(),
            );
        }
        let sink = SinkEntity::find()
            .filter(SinkColumn::Id.eq(model.connector_id))
            .one(db)
            .await
            .map_err(|e| format!("查询下游连接器失败: {e}"))?
            .ok_or_else(|| format!("下游连接器(id={})不存在", model.connector_id))?;
        let connect = ConnectEntity::find_by_id(sink.kafka_connect_id)
            .one(db)
            .await
            .map_err(|e| format!("查询 Kafka Connect 失败: {e}"))?
            .ok_or_else(|| "下游连接器所属的 Kafka Connect 不存在".to_string())?;
        let broker = BrokerEntity::find_by_id(connect.kafka_broker_id)
            .one(db)
            .await
            .map_err(|e| format!("查询 Kafka 集群失败: {e}"))?
            .ok_or_else(|| "Kafka Connect 所属的 Kafka 集群不存在".to_string())?;

        let conn = BrokerConn::from_model(&broker);
        let client = KafkaBrokerUtils::connect(&conn)
            .await
            .map_err(|e| format!("连接 Kafka 集群<{}>失败: {e}", broker.name))?;
        let partition = model.partition.unwrap_or(0);
        let partition_client = client
            .partition_client(&model.topic, partition, UnknownTopicHandling::Error)
            .await
            .map_err(|e| format!("定位源 topic<{}>分区<{partition}>失败: {e}", model.topic))?;
        let record = Record {
            // 源记录本来没有 key 时必须重投成 null key：空字节数组是「有效 key」，
            // 会让下游把「无 key」当成 `""`，分区与去重语义都和原始记录不一致。
            key: (!model.record_key.is_empty()).then(|| model.record_key.as_bytes().to_vec()),
            value: Some(payload_bytes(payload)),
            headers: BTreeMap::new(),
            timestamp: chrono::Utc::now(),
        };
        partition_client
            .produce(
                vec![record],
                rskafka::client::partition::Compression::default(),
            )
            .await
            .map_err(|e| format!("写回源 topic<{}>失败: {e}", model.topic))?;
        Ok(())
    }

    /// # 是否允许修改报文
    fn ensure_editable(model: &DeadLetterModel) -> anyhow::Result<()> {
        if Self::can_edit_payload(model.failure_category, model.failure_subtype) {
            Ok(())
        } else {
            Err(anyhow!("该死信的异常不属于字段不合规类，禁止修改报文"))
        }
    }

    /// 白名单判定：数据/格式类（1）且子类为字段不合规（1）
    pub(crate) fn can_edit_payload(failure_category: i16, failure_subtype: i16) -> bool {
        failure_category == i16::from(DeadLetterFailureCategory::Deterministic)
            && failure_subtype == i16::from(DeadLetterFailureSubtype::FieldValidation)
    }

    /// # 死信记录给人看的一句失败原因
    ///
    /// 保留旧分类文案，供既有测试验证；新入库记录使用错误归因服务生成的更具体建议。
    #[cfg(test)]
    fn dead_letter_reason(failure_category: i16, failure_subtype: i16) -> String {
        if failure_category == i16::from(DeadLetterFailureCategory::Deterministic) {
            if failure_subtype == i16::from(DeadLetterFailureSubtype::FieldValidation) {
                "报文结构或字段不合规，请核对并修改报文后重投".to_string()
            } else {
                "Kafka Connect 无法转换或写入该记录，请核对数据与转换器配置".to_string()
            }
        } else if failure_category == i16::from(DeadLetterFailureCategory::Transient) {
            "下游投递失败且 Connect 重试耗尽，请确认目标服务恢复后重投".to_string()
        } else {
            "Kafka Connect 处理该记录时失败，请查看失败详情".to_string()
        }
    }

    /// 解析待投报文文本，错误信息直接可读
    fn parse_payload_text(text: &str) -> Result<Value, String> {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return Err("待投报文不能为空".to_string());
        }
        serde_json::from_str::<Value>(trimmed).map_err(|e| {
            format!(
                "不是合法 JSON：{e}（第 {} 行第 {} 列）",
                e.line(),
                e.column()
            )
        })
    }

    /// 待投报文必须是 JSON 对象；DLQ 记录若本来不是 JSON 文本，不允许改写
    fn validate_field_payload(payload: &Value, _config: Option<&Value>) -> Result<(), String> {
        if payload.get("__raw_utf8").is_some() {
            return Err("原始报文不是 JSON，不能修改后重投".to_string());
        }
        if !payload.is_object() {
            return Err("待投报文必须是 JSON 对象（{...}）".to_string());
        }
        Ok(())
    }

    /// # 清理死信
    ///
    /// 按条件物理删除 `dbz_dead_letter` 里的页面索引，是**唯一**按条件删的入口：
    /// 条件全部不传等于清空整张索引表。删之前把命中行的坐标写进墓碑，重扫时才不会
    /// 把它们以「待处理」插回来；墓碑不影响 Kafka，DLQ topic 里的报文仍在。
    ///
    /// `clear_topic=true` 时额外把 DLQ topic 的历史报文整段清掉——Kafka 只能按分区
    /// 前缀截断，那一步**没有条件可言**，清的是整个 topic，不只是本次命中的记录。
    ///
    /// 与 [`Self::discard`] 的区别：废弃只改状态、保留追溯；清理不可恢复，用于
    /// 处置历史噪声（例如某条链路长期 400 攒下的大量死信）。
    pub async fn purge(dto: DbzDeadLetterPurgeDto, operator_id: U64) -> Result<Ro<()>, SvcError> {
        Self::purge_with_extra(dto, operator_id, Condition::all()).await
    }

    /// 同 `purge`，额外叠加一组由 `search/page` 口径翻译出的列筛选条件。
    ///
    /// 页面上的清理范围就是列表当前条件，两处必须用同一份参数，否则会出现
    /// 「看到的是这几条、删掉的是另外几条」。
    pub async fn purge_with_extra(
        dto: DbzDeadLetterPurgeDto,
        operator_id: U64,
        extra: Condition,
    ) -> Result<Ro<()>, SvcError> {
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let operator = i64::from(operator_id);
        let now = now_ms() as i64;
        let remark = dto.remark.as_deref().map(|value| truncate(value, 500));

        let mut condition = Condition::all();
        if let Some(connector_type) = dto.connector_type {
            condition =
                condition.add(DeadLetterColumn::ConnectorType.eq(i16::from(connector_type)));
        }
        if let Some(connector_id) = dto.connector_id {
            condition = condition.add(DeadLetterColumn::ConnectorId.eq(i64::from(connector_id)));
        }
        if let Some(status) = dto.status {
            condition = condition.add(DeadLetterColumn::Status.eq(i16::from(status)));
        }
        if let Some(topic) = dto.topic.filter(|topic| !topic.trim().is_empty()) {
            condition = condition.add(DeadLetterColumn::Topic.eq(topic.trim()));
        }
        if let Some(category) = dto.failure_category {
            condition = condition.add(DeadLetterColumn::FailureCategory.eq(i16::from(category)));
        }
        if let Some(subtype) = dto.failure_subtype {
            condition = condition.add(DeadLetterColumn::FailureSubtype.eq(i16::from(subtype)));
        }
        if let Some(reason) = dto.reason.filter(|reason| !reason.trim().is_empty()) {
            condition = condition.add(DeadLetterColumn::Reason.contains(reason.trim()));
        }
        if let Some(start_ms) = dto.start_ms {
            condition = condition.add(DeadLetterColumn::LastSeenMs.gte(start_ms));
        }
        if let Some(end_ms) = dto.end_ms {
            condition = condition.add(DeadLetterColumn::LastSeenMs.lte(end_ms));
        }

        condition = condition.add(extra);

        // 分批：先查这一批命中的行 → 写墓碑 → 按 id 删除。按 id 删而不是按同一条件再删一次，
        // 是为了让「墓碑记下的坐标」和「实际删掉的行」严格是同一批，不会漏记。
        let mut rows = 0u64;
        let mut retry_rows = 0u64;
        let mut group_rows = 0u64;
        loop {
            let batch = DeadLetterEntity::find()
                .filter(condition.clone())
                .order_by_asc(DeadLetterColumn::Id)
                .limit(PURGE_BATCH)
                .all(db.as_ref())
                .await
                .map_err(|e| anyhow!("查询待清理死信失败: {e}"))?;
            if batch.is_empty() {
                break;
            }
            let batch_len = batch.len();
            Self::write_tombstones(db.as_ref(), &batch, operator, now, remark.as_deref()).await?;

            let ids: Vec<i64> = batch.into_iter().map(|one| one.id).collect();
            let deleted = DbzDeadLetterAnalysisSvc::delete_dead_letter_batch(db.as_ref(), &ids)
                .await
                .map_err(|e| anyhow!("清理死信、重投历史或问题组失败: {e:#}"))?;
            rows += deleted.dead_letters;
            retry_rows += deleted.retries;
            group_rows += deleted.groups;
            // 槽位没删掉就别再选同一批，否则会在这里空转
            if deleted.dead_letters == 0 {
                warn!("清理死信：墓碑已写入但索引未删除，停止本轮清理");
                break;
            }
            if batch_len < PURGE_BATCH as usize {
                break;
            }
        }

        let purged = if dto.clear_topic {
            Self::purge_dlq_topic()
                .await
                .map_err(|e| anyhow!("清空 DLQ topic 失败: {e}"))?
        } else {
            0
        };

        let analysis_summary =
            format!("，同步清理重投尝试 {retry_rows} 条、空问题组 {group_rows} 个");
        Ok(Ro::success(if dto.clear_topic {
            format!(
                "已删除 {rows} 条死信索引（坐标已记入墓碑）{analysis_summary}，并清空 DLQ topic 历史记录 {purged} 条"
            )
        } else {
            format!(
                "已删除 {rows} 条死信索引（坐标已记入墓碑，DLQ topic 未改动）{analysis_summary}"
            )
        }))
    }

    /// # 把被删记录的坐标写成墓碑
    ///
    /// 批量 upsert：同一坐标重复清理只留一行（`ON CONFLICT DO NOTHING`），落库失败
    /// 直接上抛——墓碑没写成功就不该继续删索引，否则这些记录重启后会被重扫插回来。
    async fn write_tombstones(
        db: &DatabaseConnection,
        models: &[DeadLetterModel],
        operator: i64,
        now: i64,
        remark: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut rows = Vec::with_capacity(models.len());
        for model in models {
            let id = idworker::next_id().map_err(|e| anyhow!("生成墓碑主键失败: {e}"))? as i64;
            rows.push(TombstoneActiveModel {
                id: Set(id),
                connector_type: Set(model.connector_type),
                connector_id: Set(model.connector_id),
                connector_name: Set(model.connector_name.clone()),
                topic: Set(model.topic.clone()),
                partition: Set(model.partition.unwrap_or_default()),
                offset: Set(model.offset.unwrap_or_default()),
                purged_by: Set(Some(operator)),
                purged_ms: Set(now),
                remark: Set(remark.map(str::to_string)),
                creater_id: Set(operator),
                create_ms: Set(now),
                updater_id: Set(operator),
                update_ms: Set(now),
            });
        }

        TombstoneEntity::insert_many(rows)
            .on_conflict(
                OnConflict::columns([
                    TombstoneColumn::ConnectorName,
                    TombstoneColumn::ConnectorId,
                    TombstoneColumn::Topic,
                    TombstoneColumn::Partition,
                    TombstoneColumn::Offset,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec(db)
            .await
            .map_err(|e| anyhow!("写入死信清理墓碑失败: {e}"))?;
        Ok(())
    }

    /// # 清空 DLQ topic 的历史记录
    ///
    /// 用 Kafka 的 `DeleteRecords` 把每个分区的 log start offset 推到末尾：报文被
    /// 物理删除，topic 与分区结构保留（不会触发 Connect 重建 topic，也不会让下游
    /// 连接器重扫）。顺手把进程内游标推进到末尾，否则下一次同步又会从 earliest
    /// 把刚删掉的记录读回来。
    ///
    /// ## 返回值
    /// * `Ok(u64)` - 本次被清掉的记录条数（各分区 `latest - earliest` 之和）
    async fn purge_dlq_topic() -> anyhow::Result<u64> {
        let cfg = current_config();
        let topic = dlq_topic(&cfg).to_string();
        let db = get_db_conn().map_err(|e| anyhow!("获取数据库连接失败: {e}"))?;
        let brokers = BrokerEntity::find()
            .filter(BrokerColumn::Enabled.eq(true))
            .all(db.as_ref())
            .await?;

        let mut seen = HashSet::new();
        let mut purged = 0u64;
        for broker in brokers {
            if !seen.insert(broker.bootstrap_servers.clone()) {
                continue;
            }
            let conn = BrokerConn::from_model(&broker);
            let client = KafkaBrokerUtils::connect(&conn).await?;
            let topics = client.list_topics().await?;
            // topic 还没被 Connect 创建过（从未出现坏记录）时无事可做
            let Some(metadata) = topics.iter().find(|one| one.name == topic) else {
                continue;
            };
            for partition in &metadata.partitions {
                let partitioned = client
                    .partition_client(&topic, *partition, UnknownTopicHandling::Error)
                    .await?;
                let earliest = partitioned.get_offset(OffsetAt::Earliest).await?;
                let latest = partitioned.get_offset(OffsetAt::Latest).await?;
                if latest > earliest {
                    partitioned.delete_records(latest, 30_000).await?;
                    purged += (latest - earliest) as u64;
                }
                let cursor_key = format!("{}|{}|{}", broker.bootstrap_servers, topic, partition);
                DLQ_CURSORS.lock().await.insert(cursor_key, latest);
            }
        }
        Ok(purged)
    }

    /// # 保留清理
    ///
    /// 只清页面索引：DLQ topic 里的原始记录由 Kafka 的 retention 管理，dbz 不碰。
    async fn maybe_cleanup(db: &DatabaseConnection, cfg: &DeadLetterConfig) -> anyhow::Result<()> {
        static LAST_CLEANUP: LazyLock<Mutex<i64>> = LazyLock::new(|| Mutex::new(0));
        let now = now_ms() as i64;
        {
            let mut last = LAST_CLEANUP.lock().await;
            if now - *last < CLEANUP_INTERVAL_MS {
                return Ok(());
            }
            *last = now;
        }

        let cutoff = retention_cutoff(cfg);
        let mut analysis = DbzDeadLetterAnalysisSvc::cleanup_expired(db, cutoff).await?;

        // 墓碑与死信同一口径过期：命中墓碑的记录一定早于保留期起点，那时同步按 cutoff
        // 本来就会跳过，墓碑没有继续占位的必要。
        TombstoneEntity::delete_many()
            .filter(TombstoneColumn::PurgedMs.lt(cutoff))
            .exec(db)
            .await?;

        // 单连接器上限：按最后失败时间保留最新的 N 条。每轮重新选择并删除一批，
        // 直到无候选/无实际删除/不足一批或达到有界轮数；仍受近期尝试保护。
        let mut capacity_exhausted = false;
        for round in 0..CAPACITY_CLEANUP_MAX_ROUNDS {
            let capacity_rounds = round + 1;
            let rows = db
                .query_all_raw(sea_orm::Statement::from_sql_and_values(
                    sea_orm::DatabaseBackend::Postgres,
                    OVER_LIMIT_CANDIDATES_SQL,
                    [
                        sea_orm::Value::BigInt(Some(cfg.max_per_connector as i64)),
                        sea_orm::Value::BigInt(Some(cutoff)),
                        sea_orm::Value::BigInt(Some(PURGE_BATCH as i64)),
                    ],
                ))
                .await?;
            let candidate_count = rows.len();
            let ids = rows
                .into_iter()
                .map(|row| row.try_get::<i64>("", "id"))
                .collect::<Result<Vec<_>, _>>()?;
            if ids.is_empty() {
                break;
            }
            let deleted = DbzDeadLetterAnalysisSvc::delete_over_limit_dead_letter_batch(
                db,
                &ids,
                cutoff,
                cfg.max_per_connector,
            )
            .await?;
            analysis.dead_letters += deleted.dead_letters;
            analysis.retries += deleted.retries;
            analysis.groups += deleted.groups;
            let stop = should_stop_capacity_cleanup(
                candidate_count,
                deleted.dead_letters,
                PURGE_BATCH as usize,
            );
            capacity_exhausted = capacity_limit_reached(
                capacity_rounds,
                CAPACITY_CLEANUP_MAX_ROUNDS,
                candidate_count,
                deleted.dead_letters,
                PURGE_BATCH as usize,
            );
            if stop {
                capacity_exhausted = false;
                break;
            }
        }
        if capacity_exhausted {
            info!(
                max_rounds = CAPACITY_CLEANUP_MAX_ROUNDS,
                "死信容量清理达到本轮批次数上限，剩余超额记录留给下一周期"
            );
        }
        info!(
            "死信保留清理完成: dead_letters={}, retries={}, groups={}",
            analysis.dead_letters, analysis.retries, analysis.groups
        );
        Ok(())
    }
}

#[derive(Debug)]
enum RetryResultUpdate {
    Updated(DeadLetterModel),
    Superseded,
    Missing,
}

fn latest_attempt_condition(dead_letter_id: i64, attempt_no: i32) -> Condition {
    DbzDeadLetterDao::scoped_condition(
        Condition::all()
            .add(DeadLetterColumn::Id.eq(dead_letter_id))
            .add(DeadLetterColumn::LastAttemptNo.eq(attempt_no)),
    )
}

fn pending_case(then: Expr, otherwise: DeadLetterColumn) -> Expr {
    Expr::case(
        DeadLetterColumn::Status.eq(i16::from(DeadLetterStatus::Pending)),
        then,
    )
    .finally(Expr::col(otherwise))
    .into()
}

fn pending_success_case(then: Expr) -> Expr {
    pending_case(then, DeadLetterColumn::Status)
}

/// 仅当前最新 attempt 能写本次结果摘要；成功处置与编辑审计还要求当前仍为 Pending。
fn retry_result_update_many(
    dead_letter_id: i64,
    attempt_no: i32,
    operator: i64,
    now: i64,
    remark: Option<&str>,
    edited_payload: Option<&Value>,
    success: bool,
    message: &str,
) -> sea_orm::UpdateMany<DeadLetterEntity> {
    let mut update = DeadLetterEntity::update_many()
        .col_expr(
            DeadLetterColumn::LastRetrySuccess,
            Expr::value(Some(success)),
        )
        .col_expr(
            DeadLetterColumn::LastRetryMessage,
            Expr::value(Some(message.to_string())),
        )
        .col_expr(DeadLetterColumn::UpdaterId, Expr::value(operator))
        .col_expr(DeadLetterColumn::UpdateMs, Expr::value(now))
        .filter(latest_attempt_condition(dead_letter_id, attempt_no));

    if success {
        update = update
            .col_expr(
                DeadLetterColumn::Status,
                pending_success_case(Expr::value(i16::from(DeadLetterStatus::Retried))),
            )
            .col_expr(
                DeadLetterColumn::HandledBy,
                pending_case(Expr::value(Some(operator)), DeadLetterColumn::HandledBy),
            )
            .col_expr(
                DeadLetterColumn::HandledMs,
                pending_case(Expr::value(Some(now)), DeadLetterColumn::HandledMs),
            )
            .col_expr(
                DeadLetterColumn::Remark,
                pending_case(
                    Expr::value(remark.map(|value| truncate(value, 500))),
                    DeadLetterColumn::Remark,
                ),
            );
        if let Some(payload) = edited_payload {
            update = update
                .col_expr(
                    DeadLetterColumn::PendingPayload,
                    pending_case(
                        Expr::value(Some(payload.clone())),
                        DeadLetterColumn::PendingPayload,
                    ),
                )
                .col_expr(
                    DeadLetterColumn::PayloadEditedBy,
                    pending_case(
                        Expr::value(Some(operator)),
                        DeadLetterColumn::PayloadEditedBy,
                    ),
                )
                .col_expr(
                    DeadLetterColumn::PayloadEditedMs,
                    pending_case(Expr::value(Some(now)), DeadLetterColumn::PayloadEditedMs),
                );
        }
    }
    // 失败时刻意不出现 status/handled_*/remark/payload_edited_* 赋值。
    update
}

async fn update_retry_result(
    db: &DatabaseConnection,
    dead_letter_id: i64,
    attempt_no: i32,
    operator: i64,
    now: i64,
    remark: Option<&str>,
    edited_payload: Option<&Value>,
    success: bool,
    message: &str,
) -> anyhow::Result<RetryResultUpdate> {
    let update = retry_result_update_many(
        dead_letter_id,
        attempt_no,
        operator,
        now,
        remark,
        edited_payload,
        success,
        message,
    );
    let result = update.exec(db).await?;
    let visible =
        DbzDeadLetterDao::get_by_id::<_, DeadLetterModel>(U64::from(dead_letter_id as u64), db)
            .await?;
    Ok(classify_retry_result_update(result.rows_affected, visible))
}

fn classify_retry_result_update(
    rows_affected: u64,
    visible: Option<DeadLetterModel>,
) -> RetryResultUpdate {
    match (rows_affected, visible) {
        (0, Some(_)) => RetryResultUpdate::Superseded,
        (0, None) => RetryResultUpdate::Missing,
        (_, None) => RetryResultUpdate::Missing,
        (_, Some(model)) => RetryResultUpdate::Updated(model),
    }
}

fn should_stop_capacity_cleanup(
    candidate_count: usize,
    deleted_dead_letters: u64,
    batch_size: usize,
) -> bool {
    candidate_count == 0 || deleted_dead_letters == 0 || candidate_count < batch_size
}

fn capacity_limit_reached(
    completed_rounds: usize,
    max_rounds: usize,
    candidate_count: usize,
    deleted_dead_letters: u64,
    batch_size: usize,
) -> bool {
    completed_rounds == max_rounds
        && !should_stop_capacity_cleanup(candidate_count, deleted_dead_letters, batch_size)
}

/// # 死信保留期的起点（毫秒）
///
/// 同步与清理共用这一个口径：早于它的记录既不入库，也会被删掉。两边算法一旦分叉，
/// 就会出现「同步插进来、清理删掉、重启重扫再插进来」的来回抖动。
fn retention_cutoff(cfg: &DeadLetterConfig) -> i64 {
    now_ms() as i64 - cfg.retention_days as i64 * 24 * 60 * 60 * 1_000
}

/// 读取当前死信配置；尚未加载配置时回落默认值
fn current_config() -> DeadLetterConfig {
    get_dbz_config()
        .map(|config| config.dead_letter.clone())
        .unwrap_or_default()
}

/// 模型转 VO
///
/// `Model` 与 `DbzDeadLetterVo` 都在 `dbz-api` 里，本 crate 不能为它们实现
/// `From`（孤儿规则），所以用本地函数。
pub(crate) fn to_vo(model: DeadLetterModel) -> DbzDeadLetterVo {
    DbzDeadLetterVo {
        id: U64::from(model.id),
        connector_type: model.connector_type.into(),
        connector_id: U64::from(model.connector_id),
        topic: model.topic,
        record_key: model.record_key,
        partition: model.partition,
        offset: model.offset,
        payload: model.payload,
        failure_category: model.failure_category.into(),
        failure_subtype: model.failure_subtype.into(),
        can_edit_payload: DbzDeadLetterSvc::can_edit_payload(
            model.failure_category,
            model.failure_subtype,
        ),
        pending_payload: model.pending_payload,
        payload_edited_by: model.payload_edited_by.map(U64::from),
        payload_edited_ms: model.payload_edited_ms,
        last_retry_success: model.last_retry_success,
        last_retry_ms: model.last_retry_ms,
        last_retry_message: model.last_retry_message,
        reason: model.reason,
        failure_detail: model.failure_detail,
        retry_count: model.retry_count.max(0) as u32,
        first_seen_ms: model.first_seen_ms,
        last_seen_ms: model.last_seen_ms,
        status: model.status.into(),
        handled_by: model.handled_by.map(U64::from),
        handled_ms: model.handled_ms,
        remark: model.remark,
        create_ms: model.create_ms,
        update_ms: model.update_ms,
        group_id: model.group_id.map(U64::from),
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
    }
}

/// 按字符截断，避免超长字段撞库列长度
fn truncate(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dic::{DeadLetterFailureCategory, DeadLetterFailureSubtype};
    use robotech::api::U64;
    use sea_orm::QueryTrait;

    fn sample_dead_letter() -> DeadLetterModel {
        DeadLetterModel {
            id: 42,
            status: i16::from(DeadLetterStatus::Pending),
            ..Default::default()
        }
    }

    fn build_retry_result_sql(success: bool, edited: bool) -> String {
        let payload = serde_json::json!({"id": 7});
        retry_result_update_many(
            42,
            7,
            9,
            1234,
            Some("处理完成"),
            edited.then_some(&payload),
            success,
            if success { "written" } else { "kafka down" },
        )
        .build(sea_orm::DatabaseBackend::Postgres)
        .to_string()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('"', "")
        .to_lowercase()
    }

    #[test]
    fn retry_success_update_is_limited_to_latest_attempt_and_pending_status() {
        let sql = build_retry_result_sql(true, true);
        assert!(sql.starts_with("update dbz_dead_letter set"));
        assert!(sql.contains("where dbz_dead_letter.id = 42"));
        assert!(sql.contains("and dbz_dead_letter.last_attempt_no = 7"));
        assert!(
            sql.contains("case when (dbz_dead_letter.status = 0) then 1 else status end"),
            "status CASE 不匹配: {sql}"
        );
        for column in ["handled_by", "handled_ms", "remark"] {
            assert!(sql.contains("case when (dbz_dead_letter.status = 0) then"));
            assert!(sql.contains(&format!("else {column} end")));
        }
        for column in [
            "pending_payload",
            "payload_edited_by",
            "payload_edited_ms",
            "last_retry_success",
            "last_retry_message",
            "updater_id",
            "update_ms",
        ] {
            assert!(sql.contains(column), "UPDATE 缺少 {column}: {sql}");
        }
        assert!(!sql.contains("last_attempt_no = last_attempt_no"));
        assert!(!sql.contains("last_retry_ms ="));
    }

    #[test]
    fn retry_failure_update_does_not_touch_handling_or_payload_fields() {
        let sql = build_retry_result_sql(false, false);
        for column in [
            "status",
            "handled_by",
            "handled_ms",
            "remark",
            "pending_payload",
            "payload_edited_by",
            "payload_edited_ms",
        ] {
            let assignment = format!("{column} =");
            assert!(!sql.contains(&assignment), "失败更新不得写 {column}: {sql}");
        }
        assert!(sql.contains("last_retry_success ="));
        assert!(sql.contains("last_retry_message ="));
        assert!(sql.contains("last_attempt_no = 7"));
    }

    #[test]
    fn zero_rows_distinguishes_superseded_attempt_or_manual_change_from_missing() {
        let current = sample_dead_letter();
        for status in [
            DeadLetterStatus::Pending,
            DeadLetterStatus::ManualHandled,
            DeadLetterStatus::Discarded,
            DeadLetterStatus::Retried,
        ] {
            let mut changed = current.clone();
            changed.status = i16::from(status);
            assert!(matches!(
                classify_retry_result_update(0, Some(changed)),
                RetryResultUpdate::Superseded
            ));
        }
        assert!(matches!(
            classify_retry_result_update(0, None),
            RetryResultUpdate::Missing
        ));
        assert!(matches!(
            classify_retry_result_update(1, Some(current)),
            RetryResultUpdate::Updated(_)
        ));
        assert!(matches!(
            classify_retry_result_update(1, None),
            RetryResultUpdate::Missing
        ));
    }

    #[test]
    fn capacity_cleanup_stops_at_batch_and_zero_progress_boundaries() {
        assert!(should_stop_capacity_cleanup(0, 0, 500));
        assert!(should_stop_capacity_cleanup(500, 0, 500));
        assert!(should_stop_capacity_cleanup(499, 499, 500));
        assert!(!should_stop_capacity_cleanup(500, 500, 500));
        assert!(!capacity_limit_reached(19, 20, 500, 500, 500));
        assert!(!capacity_limit_reached(20, 20, 499, 499, 500));
        assert!(!capacity_limit_reached(20, 20, 500, 0, 500));
        assert!(!capacity_limit_reached(20, 20, 0, 0, 500));
        assert!(capacity_limit_reached(20, 20, 500, 500, 500));
        assert_eq!(CAPACITY_CLEANUP_MAX_ROUNDS, 20);
        assert_eq!(CAPACITY_CLEANUP_MAX_ROUNDS * PURGE_BATCH as usize, 10_000);
        let sql = OVER_LIMIT_CANDIDATES_SQL
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .replace('"', "")
            .to_lowercase();
        assert!(sql.contains("partition by d.connector_type, d.connector_id"));
        assert!(sql.contains("ranked.rn > $1"));
        assert!(sql.contains("r.create_ms >= $2"));
        assert!(sql.contains("ranked.last_retry_ms is null or ranked.last_retry_ms < $2"));
        assert!(sql.contains("limit $3"));
    }

    #[test]
    fn only_deterministic_field_validation_can_edit() {
        assert!(DbzDeadLetterSvc::can_edit_payload(
            i16::from(DeadLetterFailureCategory::Deterministic),
            i16::from(DeadLetterFailureSubtype::FieldValidation),
        ));
        assert!(!DbzDeadLetterSvc::can_edit_payload(
            i16::from(DeadLetterFailureCategory::Transient),
            i16::from(DeadLetterFailureSubtype::FieldValidation),
        ));
        assert!(!DbzDeadLetterSvc::can_edit_payload(
            i16::from(DeadLetterFailureCategory::Deterministic),
            i16::from(DeadLetterFailureSubtype::Other),
        ));
    }

    #[test]
    fn invalid_json_has_readable_error() {
        let error = DbzDeadLetterSvc::parse_payload_text("{oops").unwrap_err();
        assert!(error.contains("不是合法 JSON"));
    }

    #[test]
    fn empty_payload_rejected() {
        assert!(DbzDeadLetterSvc::parse_payload_text("  ").is_err());
    }

    #[test]
    fn payload_must_be_object() {
        let value = serde_json::json!([1, 2]);
        assert!(DbzDeadLetterSvc::validate_field_payload(&value, None).is_err());
    }

    #[test]
    fn raw_payload_cannot_be_edited() {
        let value = serde_json::json!({ "__raw_utf8": "id,name\n1,a" });
        assert!(DbzDeadLetterSvc::validate_field_payload(&value, None).is_err());
    }

    #[test]
    fn retry_error_result_keeps_id_and_readable_message() {
        let result = DbzDeadLetterSvc::retry_error_result(
            U64(42),
            anyhow::anyhow!("待投报文校验失败: 字段不允许修改"),
        );
        assert_eq!(result.id, U64(42));
        assert!(!result.success);
        assert_eq!(
            result.message,
            "重投死信<42>失败: 待投报文校验失败: 字段不允许修改"
        );
    }

    #[test]
    fn dead_letter_reason_is_human_readable_by_category() {
        let reason = DbzDeadLetterSvc::dead_letter_reason(
            i16::from(DeadLetterFailureCategory::Transient),
            i16::from(DeadLetterFailureSubtype::Other),
        );
        assert!(reason.contains("重试耗尽"));
        let reason = DbzDeadLetterSvc::dead_letter_reason(
            i16::from(DeadLetterFailureCategory::Deterministic),
            i16::from(DeadLetterFailureSubtype::FieldValidation),
        );
        assert!(reason.contains("字段不合规"));
    }

    #[test]
    fn dead_letter_order_accepts_snake_case_combo_fields() {
        assert_eq!(
            dead_letter_order(Some("error_code:asc,failure_category:asc,last_seen_ms:desc")),
            "error_code:asc,failure_category:asc,last_seen_ms:desc"
        );
        assert_eq!(
            dead_letter_order(Some("errorCode:desc,failureCategory:asc")),
            "error_code:desc,failure_category:asc"
        );
    }
}

/// 排序白名单：把前端列头传来的 `字段:dir` 翻成 SQL 列名。
///
/// 认 snake_case 也认 camelCase（列 key），认不出的段直接丢弃、全部丢弃时回落
/// `last_seen_ms:desc`；排序参数不允许拼出白名单以外的列名。
fn dead_letter_order(raw: Option<&str>) -> String {
    let allowed = HashMap::from([
        ("id", "id"),
        ("status", "status"),
        ("lastseenms", "last_seen_ms"),
        ("last_seen_ms", "last_seen_ms"),
        ("firstseenms", "first_seen_ms"),
        ("first_seen_ms", "first_seen_ms"),
        ("retrycount", "retry_count"),
        ("retry_count", "retry_count"),
        ("createms", "create_ms"),
        ("create_ms", "create_ms"),
        ("errorcode", "error_code"),
        ("error_code", "error_code"),
        ("failurecategory", "failure_category"),
        ("failure_category", "failure_category"),
    ]);
    let mut parts = Vec::new();
    for expr in raw.unwrap_or_default().split(',') {
        let mut fields = expr.split(':');
        let Some(field) = fields.next() else { continue };
        let column = allowed.get(field.trim().to_lowercase().as_str());
        let Some(column) = column else { continue };
        let dir = match fields.next().map(str::trim) {
            Some(dir) if dir.eq_ignore_ascii_case("asc") => "asc",
            _ => "desc",
        };
        parts.push(format!("{column}:{dir}"));
    }
    if parts.is_empty() {
        return "last_seen_ms:desc".to_string();
    }
    parts.join(",")
}
