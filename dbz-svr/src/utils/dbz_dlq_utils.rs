//! # Kafka Connect 死信队列（DLQ）工具
//!
//! 死信的唯一事实来源是 Kafka Connect 写进 DLQ topic 的记录。本模块只做两件事：
//!
//! 1. **下发配置**：部署下游连接器前，把 `errors.tolerance=all`、
//!    `errors.deadletterqueue.*`、`errors.retry.*`、`errors.log.*` 合并进
//!    `connector_config`。坏记录的判定、重试、原始报文保全、offset 提交全部由
//!    Connect 完成，dbz 不再自己判定「哪条消息失败了」。
//! 2. **解读记录**：把 DLQ 记录的 `__connect.errors.*` 上下文头解析成页面能展示的
//!    字段，并按异常类名做粗粒度分类。
//!
//! ## 为什么不再让业务脚本上报
//!
//! 旧实现里，magic 脚本 HTTP 200 + `{"result":-2}` 时 Connect 认为成功并提交偏移，
//! 于是要求脚本主动调 dbz 的 `/report` 写死信。这等于把「坏记录有没有被记下来」
//! 交给被监控方自觉：脚本漏报、进程崩、网络断，数据就静默丢了，而且 Kafka 里
//! 连原始报文都没有。正确做法是让失败在 Connect 层可见（业务失败必须返回非 2xx），
//! 由框架把原始记录连同错误上下文写进 DLQ topic。
//!
//! ## 覆盖的边界
//!
//! Connect 的 DLQ 只适用于 **sink** 连接器；source 连接器没有「把外部记录转成
//! Kafka 记录」这一步，框架不提供 DLQ。另外 `errors.tolerance=all` 会跳过错误并
//! 继续消费，所以必须同时打开 DLQ 与 context headers，否则同样等于丢数据。
//!
//! ## 已知限制（记录，不修）
//!
//! * **非 UTF-8 报文会被有损还原**：[`payload_value`] 对解码失败的字节用
//!   `String::from_utf8_lossy` 包装，非法字节变成 U+FFFD，重投时这些字节已经变了。
//!   业务报文绝大多数是 UTF-8 JSON；真遇到二进制报文，需要在重投前人工确认，
//!   或直接去 DLQ topic 重放原始记录。
//! * **`__raw_utf8` 是保留键**：报文本身恰好是 `{"__raw_utf8": "..."}` 形状时会被
//!   当作「原文包装」拆开，[`payload_bytes`] 只发出其中的字符串。常规业务 JSON
//!   不会使用这个键，属可接受的极端边界。

use crate::config::DeadLetterConfig;
use crate::dic::{DeadLetterFailureCategory, DeadLetterFailureSubtype};
use crate::utils::dbz_sink_config_utils::ConnectorClass;
use anyhow::{anyhow, bail};
use md5::{Digest, Md5};
use regex::Regex;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::LazyLock;

/// `errors.tolerance`：必须 `all`，否则一条坏记录就会让 task FAILED
pub const KEY_ERRORS_TOLERANCE: &str = "errors.tolerance";
/// DLQ topic 名
pub const KEY_DLQ_TOPIC: &str = "errors.deadletterqueue.topic.name";
/// DLQ topic 副本数
pub const KEY_DLQ_REPLICATION_FACTOR: &str = "errors.deadletterqueue.topic.replication.factor";
/// 是否把原始 topic/partition/offset、异常类与堆栈写进 DLQ 记录头
pub const KEY_DLQ_CONTEXT_HEADERS: &str = "errors.deadletterqueue.context.headers.enable";
/// 框架层重试总时长
pub const KEY_ERRORS_RETRY_TIMEOUT: &str = "errors.retry.timeout";
/// 框架层重试最大退避
pub const KEY_ERRORS_RETRY_DELAY_MAX: &str = "errors.retry.delay.max.ms";
/// 是否写 Connect 日志
pub const KEY_ERRORS_LOG_ENABLE: &str = "errors.log.enable";
/// 日志是否包含原始报文
pub const KEY_ERRORS_LOG_INCLUDE_MESSAGES: &str = "errors.log.include.messages";

/// DLQ 记录头前缀。Apache Kafka 用双下划线，Confluent 文档里出现过单下划线，
/// 读取时两种都认。
pub const DLQ_HEADER_PREFIXES: [&str; 2] = ["__connect.errors.", "_connect.errors."];

/// 源 topic / 分区 / offset / 异常类名 / 异常消息 / 堆栈 / 连接器名
pub const HDR_TOPIC: &str = "topic";
pub const HDR_PARTITION: &str = "partition";
pub const HDR_OFFSET: &str = "offset";
pub const HDR_EXCEPTION_CLASS: &str = "exception.class.name";
pub const HDR_EXCEPTION_MESSAGE: &str = "exception.message";
pub const HDR_EXCEPTION_STACKTRACE: &str = "exception.stacktrace";
pub const HDR_CONNECTOR_NAME: &str = "connector.name";

/// # 把 DLQ 配置合并进下游连接器配置
///
/// 这些 key 由控制面统一决定并**强制覆盖**：只要有一条连接器没开 DLQ，
/// 页面就会少一类坏记录，退回到「静默丢数据」。用户手写的其它 key 一个不丢。
/// HTTP Sink 额外补请求级重试参数，键名按实现区分（见
/// [`ConnectorClass::retry_keys`]）：只有键名对得上，页面上的重试配置才是真的生效。
///
/// ## 返回值
/// * `Ok(String)` - 补齐后的配置（pretty JSON）
/// * `Err` - 配置不是合法 JSON 对象，或 DLQ topic 名不合法
pub fn ensure_sink_dlq_config(
    connector_config: &str,
    cfg: &DeadLetterConfig,
) -> anyhow::Result<String> {
    let topic = cfg.topic.trim();
    validate_topic_name(topic)?;

    let mut object: Map<String, Value> = serde_json::from_str(connector_config)
        .map_err(|e| anyhow!("连接器配置不是合法的 JSON 对象: {e}"))?;
    reject_dlq_in_subscriptions(&object, topic)?;

    object.insert(KEY_ERRORS_TOLERANCE.into(), json!("all"));
    object.insert(KEY_DLQ_TOPIC.into(), json!(topic));
    object.insert(
        KEY_DLQ_REPLICATION_FACTOR.into(),
        json!(cfg.replication_factor.to_string()),
    );
    object.insert(KEY_DLQ_CONTEXT_HEADERS.into(), json!("true"));
    object.insert(
        KEY_ERRORS_RETRY_TIMEOUT.into(),
        json!(cfg.retry_timeout_ms.to_string()),
    );
    object.insert(
        KEY_ERRORS_RETRY_DELAY_MAX.into(),
        json!(cfg.retry_delay_max_ms.to_string()),
    );
    object.insert(
        KEY_ERRORS_LOG_ENABLE.into(),
        json!(cfg.log_enable.to_string()),
    );
    object.insert(
        KEY_ERRORS_LOG_INCLUDE_MESSAGES.into(),
        json!(cfg.log_include_messages.to_string()),
    );

    // 重试参数的键名因实现而异，写错不会报错、只会变成 unused 告警 ——
    // 页面上看着生效、实际没人读，比不写更坏
    if let Some((max_retries_key, backoff_key)) = ConnectorClass::detect(&object).retry_keys() {
        object.insert(
            max_retries_key.into(),
            json!(cfg.http_max_retries.to_string()),
        );
        object.insert(
            backoff_key.into(),
            json!(cfg.http_retry_backoff_ms.to_string()),
        );
    }

    serde_json::to_string_pretty(&object).map_err(|e| anyhow!("序列化连接器配置失败: {e}"))
}

/// # 生效中的 DLQ topic 名
pub fn dlq_topic(cfg: &DeadLetterConfig) -> &str {
    cfg.topic.trim()
}

/// Kafka topic 名只允许字母数字与 `.` `_` `-`，避免把非法字符下发到 Connect
fn validate_topic_name(topic: &str) -> anyhow::Result<()> {
    if topic.is_empty() || topic.len() > 249 {
        bail!("DLQ topic 名不能为空且不能超过 249 个字符");
    }
    if !topic
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
    {
        bail!("DLQ topic 名<{topic}>只能包含字母、数字、点、下划线和连字符");
    }
    Ok(())
}

/// DLQ topic 不能被连接器自己的订阅范围圈进去，否则 Connect 会拒绝下发配置
/// （即便下发成功，也会把死信再当业务消息消费一次）。
///
/// `topics` 是逗号分隔的精确列表，直接比对；`topics.regex` 是 Java 正则，Rust 的
/// `regex` 语法与之不完全相同，因此这里只在**能编译且确实命中**时拦下，编译不了就
/// 交给 Connect 自己判断，避免用 Rust 方言误拒合法配置。
fn reject_dlq_in_subscriptions(config: &Map<String, Value>, topic: &str) -> anyhow::Result<()> {
    if let Some(topics) = config.get("topics").and_then(Value::as_str)
        && topics
            .split(',')
            .map(str::trim)
            .any(|one| !one.is_empty() && one == topic)
    {
        bail!(
            "连接器的 topics<{topics}>包含 DLQ topic<{topic}>，会造成循环消费，请修改 DLQ topic 名"
        );
    }
    if let Some(pattern) = config
        .get("topics.regex")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        && let Ok(re) = regex::Regex::new(pattern)
        && re.is_match(topic)
    {
        bail!("连接器的 topics.regex<{pattern}>会匹配到 DLQ topic<{topic}>，会造成循环消费");
    }
    Ok(())
}

/// # 读取一个 DLQ 上下文头
///
/// 头值是字节串，按 UTF-8 宽松解码；两种前缀都试一遍。
pub fn header_text(headers: &BTreeMap<String, Vec<u8>>, name: &str) -> Option<String> {
    for prefix in DLQ_HEADER_PREFIXES {
        let key = format!("{prefix}{name}");
        if let Some(bytes) = headers.get(&key) {
            return Some(String::from_utf8_lossy(bytes).into_owned());
        }
    }
    None
}

/// 错误归因结果。旧分类字段继续由同一结果生成，新增字段用于稳定归并。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorClassification {
    pub category: DeadLetterFailureCategory,
    pub subtype: DeadLetterFailureSubtype,
    pub error_code: String,
    pub error_family: String,
    pub normalized_reason: String,
    pub reason: String,
}

const FAMILY_TRANSPORT: &str = "transport_timeout";
const FAMILY_DATA_FORMAT: &str = "data_format";
const FAMILY_FIELD: &str = "field_validation";
const FAMILY_CONSTRAINT: &str = "constraint_violation";
const FAMILY_SERIALIZATION: &str = "serialization";
const FAMILY_CONFIG: &str = "connection_config";
const FAMILY_DOWNSTREAM: &str = "downstream_business";
const FAMILY_UNKNOWN: &str = "unknown";

static UUID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b").unwrap()
});
static LONG_HEX_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b[0-9a-f]{16,}\b").unwrap());
static SQL_STRING_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"'(?:''|[^'])*'").unwrap());
static TOPIC_COORDS_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\b([a-z0-9._-]+)[-_]\d+[-_]\d+\b").unwrap());
static NUMBER_RE: LazyLock<Regex> = LazyLock::new(|| {
    // 不使用 look-around：Rust regex 不支持。前置边界不消费数字之后的字符，
    // 因而以空格分隔的连续数字也能逐个归一化。
    Regex::new(r"(^|[^A-Za-z0-9_])(-?\d+(?:\.\d+)?)\b").unwrap()
});
static WHITESPACE_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").unwrap());
static REASON_HEAD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?s)(.{0,2000}).*$").unwrap());
static HTTP_STATUS_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:http(?:[/ _-]?status)?|response(?:\s+code)?|status(?:\s+code)?)\s*[:=]?\s*([45]\d{2})\b",
    )
    .unwrap()
});

/// # 归一化异常原因
///
/// 只替换独立的易变值；字段名、约束名、服务名与异常类型保留。例如
/// `order_id=1001` 中的值会被替换，而 `field42`、`ck_order_2` 不会被破坏。
pub fn normalize_error_reason(class_name: &str, message: &str) -> String {
    let class_simple = class_name
        .rsplit(['.', '$'])
        .next()
        .unwrap_or(class_name)
        .trim();
    let raw = if class_simple.is_empty() {
        message.trim().to_string()
    } else if message.trim().is_empty() {
        class_simple.to_string()
    } else {
        format!("{class_simple}: {}", message.trim())
    };
    let mut text = UUID_RE.replace_all(&raw, "<uuid>").into_owned();
    text = LONG_HEX_RE.replace_all(&text, "<hex>").into_owned();
    text = SQL_STRING_RE
        .replace_all(&text, "'<sql_literal>'")
        .into_owned();
    text = TOPIC_COORDS_RE
        .replace_all(&text, "$1-<partition>-<offset>")
        .into_owned();
    text = NUMBER_RE.replace_all(&text, "$1<number>").into_owned();
    text = WHITESPACE_RE.replace_all(&text, " ").trim().to_string();
    REASON_HEAD_RE
        .captures(&text)
        .and_then(|captures| captures.get(1))
        .map(|matched| matched.as_str().to_string())
        .unwrap_or(text)
}

/// 稳定指纹：使用字节长度前缀，避免分隔符出现在字段值中造成碰撞。
pub fn error_fingerprint(
    connector_id: i64,
    connector_name: &str,
    topic: &str,
    stage: &str,
    error_code: &str,
    error_family: &str,
    normalized_reason: &str,
) -> String {
    let mut canonical = String::new();
    for value in [
        connector_id.to_string().as_str(),
        connector_name,
        topic,
        stage,
        error_code,
        error_family,
        normalized_reason,
    ] {
        canonical.push_str(&value.as_bytes().len().to_string());
        canonical.push(':');
        canonical.push_str(value);
        canonical.push(';');
    }
    let digest = Md5::digest(canonical.as_bytes());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// # 从异常类名与消息推导错误码、错误族与旧展示分类
///
/// 这是**展示/归因分类**，不参与任何重试决策。具体异常类与约束优先于消息中的
/// 泛化词，HTTP 状态只在没有更具体的数据/配置/约束结论时决定下游业务错误。
pub fn classify_error_detail(class_name: &str, message: &str) -> ErrorClassification {
    let class = class_name.to_ascii_lowercase();
    let text = message.to_ascii_lowercase();
    let combined = format!("{class}\n{text}");

    let (family, code, _, _, reason) = if contains_any(
        &combined,
        &[
            "configexception",
            "invalid value for configuration",
            "connector configuration is invalid",
            "invalid configuration",
            "bootstrap.servers",
        ],
    ) {
        (
            FAMILY_CONFIG,
            "config_invalid",
            DeadLetterFailureCategory::Deterministic,
            DeadLetterFailureSubtype::Other,
            "连接器或客户端配置无效，请核对 Connect、序列化与目标端配置",
        )
    } else if contains_any(
        &combined,
        &[
            "constraintviolation",
            "violates unique constraint",
            "violates foreign key constraint",
            "violates check constraint",
            "violates not-null constraint",
            "duplicate key violates",
            "duplicate entry",
            "foreign key constraint fails",
            "unique constraint violation",
        ],
    ) {
        let code = if contains_any(&combined, &["unique", "duplicate key", "duplicate entry"]) {
            "unique_violation"
        } else if contains_any(&combined, &["foreign key"]) {
            "foreign_key_violation"
        } else if contains_any(&combined, &["not-null", "not null"]) {
            "not_null_violation"
        } else if contains_any(&combined, &["check constraint"]) {
            "check_violation"
        } else {
            "constraint_violation"
        };
        (
            FAMILY_CONSTRAINT,
            code,
            DeadLetterFailureCategory::Deterministic,
            DeadLetterFailureSubtype::Other,
            "目标端约束冲突，请核对唯一键、关联数据、必填列与约束定义",
        )
    } else if contains_any(
        &class,
        &[
            "serializationexception",
            "deserializationexception",
            "serializationerror",
            "deserializationerror",
            "avroserialization",
            "avrodeserialization",
        ],
    ) || contains_any(
        &combined,
        &[
            "serialization failed",
            "deserialization failed",
            "error serializing",
            "error deserializing",
        ],
    ) {
        let code = if class.contains("deserial") || text.contains("deserial") {
            "deserialization_failed"
        } else {
            "serialization_failed"
        };
        (
            FAMILY_SERIALIZATION,
            code,
            DeadLetterFailureCategory::Deterministic,
            DeadLetterFailureSubtype::Other,
            "序列化或反序列化失败，请核对消息格式、Schema 与转换器配置",
        )
    } else if contains_any(
        &text,
        &[
            "required field",
            "missing field",
            "unknown field",
            "field validation",
            "not nullable",
            "must not be null",
            "null value for required",
            "invalid field value",
            "field is required",
        ],
    ) {
        let code = if text.contains("unknown field") {
            "unknown_field"
        } else if text.contains("missing field") || text.contains("required field") {
            "required_field_missing"
        } else {
            "invalid_field_value"
        };
        (
            FAMILY_FIELD,
            code,
            DeadLetterFailureCategory::Deterministic,
            DeadLetterFailureSubtype::FieldValidation,
            "报文结构或字段值不合规，请核对并修改报文后重投",
        )
    } else if contains_any(
        &combined,
        &[
            "jsonparseexception",
            "json mapping exception",
            "numberformatexception",
            "datetimeparseexception",
            "dataexception",
            "invalid json",
            "unrecognized token",
            "cannot parse",
            "failed to parse",
        ],
    ) {
        let code = if combined.contains("json") {
            "json_parse"
        } else if combined.contains("numberformat") {
            "number_format"
        } else if combined.contains("datetime") {
            "datetime_parse"
        } else {
            "data_format"
        };
        (
            FAMILY_DATA_FORMAT,
            code,
            DeadLetterFailureCategory::Deterministic,
            DeadLetterFailureSubtype::Other,
            "报文格式或数据类型无法解析，请核对原始报文与字段类型",
        )
    } else if let Some(status) = HTTP_STATUS_RE
        .captures(&message)
        .and_then(|captures| captures.get(1))
        .map(|matching| matching.as_str())
    {
        let is_server_error = status.starts_with('5');
        (
            FAMILY_DOWNSTREAM,
            if is_server_error {
                "downstream_http_5xx"
            } else {
                "downstream_http_4xx"
            },
            if is_server_error {
                DeadLetterFailureCategory::Transient
            } else {
                DeadLetterFailureCategory::Deterministic
            },
            DeadLetterFailureSubtype::Other,
            if is_server_error {
                "下游服务返回 5xx 且 Connect 重试耗尽，请确认下游恢复后重投"
            } else {
                "下游返回 4xx 业务/请求错误，请核对请求内容、权限与目标端状态"
            },
        )
    } else if contains_any(
        &combined,
        &[
            "timeoutexception",
            "timeoutException".to_ascii_lowercase().as_str(),
            "timed out",
            "timeout",
            "sockettimeout",
        ],
    ) {
        (
            FAMILY_TRANSPORT,
            "timeout",
            DeadLetterFailureCategory::Transient,
            DeadLetterFailureSubtype::Other,
            "连接或请求超时且 Connect 重试耗尽，请确认网络与目标服务恢复后重投",
        )
    } else if contains_any(
        &combined,
        &[
            "unknownhostexception",
            "connectexception",
            "ioexception",
            "connection refused",
            "connection reset",
            "network is unreachable",
            "broken pipe",
            "retriableexception",
            "retriable error",
        ],
    ) {
        let code = if combined.contains("unknownhost") {
            "unknown_host"
        } else if combined.contains("connection refused") {
            "connection_refused"
        } else if combined.contains("retriable") {
            "retriable_failure"
        } else {
            "connection_io"
        };
        (
            FAMILY_TRANSPORT,
            code,
            DeadLetterFailureCategory::Transient,
            DeadLetterFailureSubtype::Other,
            "网络、连接或可重试故障且 Connect 重试耗尽，请确认链路恢复后重投",
        )
    } else {
        (
            FAMILY_UNKNOWN,
            "unknown",
            DeadLetterFailureCategory::Unknown,
            DeadLetterFailureSubtype::Other,
            "Kafka Connect 处理该记录时失败，无法自动归类，请查看异常原文",
        )
    };

    // 旧分类同时决定“是否允许修改报文”，必须逐字保留既有判定，不能因新增错误族
    // 或调整优先级而扩大/收紧操作白名单。
    let (category, subtype) = legacy_classify_error(class_name, message);
    let normalized_reason = normalize_error_reason(class_name, message);
    ErrorClassification {
        category,
        subtype,
        error_code: code.to_string(),
        error_family: family.to_string(),
        normalized_reason,
        reason: reason.to_string(),
    }
}

fn contains_any(haystack: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| haystack.contains(needle))
}

/// 既有展示/操作分类规则；保持原有关键词优先级。
fn legacy_classify_error(
    class_name: &str,
    message: &str,
) -> (DeadLetterFailureCategory, DeadLetterFailureSubtype) {
    let lower = class_name.to_ascii_lowercase();
    let deterministic = [
        "dataexception",
        "serializationexception",
        "deserializationexception",
        "jsonparse",
        "numberformat",
        "illegalargument",
        "constraintviolation",
        "schemabuilder",
        "configexception",
    ]
    .iter()
    .any(|marker| lower.contains(marker));
    let transient = [
        "retriable",
        "timeout",
        "ioexception",
        "connectexception",
        "http",
        "network",
        "unknownhost",
    ]
    .iter()
    .any(|marker| lower.contains(marker));

    let category = if deterministic {
        DeadLetterFailureCategory::Deterministic
    } else if transient {
        DeadLetterFailureCategory::Transient
    } else {
        DeadLetterFailureCategory::Unknown
    };

    let text = message.to_ascii_lowercase();
    let field_validation = [
        "required field",
        "missing field",
        "invalid value",
        "field validation",
        "not nullable",
        "must not be null",
        "unknown field",
    ]
    .iter()
    .any(|marker| text.contains(marker));
    let subtype = if field_validation {
        DeadLetterFailureSubtype::FieldValidation
    } else {
        DeadLetterFailureSubtype::Other
    };
    (category, subtype)
}

/// 兼容旧调用：只返回旧分类枚举。
pub fn classify_error(
    class_name: &str,
    message: &str,
) -> (DeadLetterFailureCategory, DeadLetterFailureSubtype) {
    legacy_classify_error(class_name, message)
}

/// # 把 DLQ 记录体转成可存 JSONB 的值
///
/// Connect 写进 DLQ 的是**原始字节**：多数场景是 JSON 文本，直接解析；不是 JSON
/// 或不是 UTF-8 时包一层 `{"__raw_utf8": ...}`，重投时再原样取回，不静默丢弃。
///
/// 注意：非 UTF-8 字节经 `from_utf8_lossy` 后不可逆（见模块文档「已知限制」）。
pub fn payload_value(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) => {
            serde_json::from_str::<Value>(text).unwrap_or_else(|_| json!({ "__raw_utf8": text }))
        }
        Err(_) => json!({ "__raw_utf8": String::from_utf8_lossy(bytes) }),
    }
}

/// # 把存下来的报文还原成投递字节
///
/// 与 [`payload_value`] 对称：普通 JSON 重新序列化，包装过的原文直接取回。
pub fn payload_bytes(payload: &Value) -> Vec<u8> {
    if let Some(raw) = payload.get("__raw_utf8").and_then(Value::as_str) {
        return raw.as_bytes().to_vec();
    }
    serde_json::to_vec(payload).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> DeadLetterConfig {
        DeadLetterConfig::default()
    }

    #[test]
    fn injects_standard_dlq_keys_and_keeps_user_keys() {
        let source = r#"{"connector.class":"io.confluent.connect.http.HttpSinkConnector","topics":"dbz.orders","http.api.url":"http://magic/sync","tasks.max":"2"}"#;
        let result = ensure_sink_dlq_config(source, &config()).unwrap();
        let value: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value[KEY_ERRORS_TOLERANCE], "all");
        assert_eq!(value[KEY_DLQ_TOPIC], "dbz-connect-dlq");
        assert_eq!(value[KEY_DLQ_CONTEXT_HEADERS], "true");
        assert_eq!(value["http.api.url"], "http://magic/sync");
        assert_eq!(value["tasks.max"], "2");
        assert_eq!(value["max.retries"], "10");
        assert_eq!(value["retry.backoff.ms"], "3000");
    }

    /// 新实现改了键名：写旧键不会报错，只会变成一条 unused 告警
    #[test]
    fn rebue_sink_gets_http_retry_keys() {
        let source = r#"{"connector.class":"rebue.kafka.httpsink.HttpSinkConnector","topics":"dbz.orders","http.url":"http://magic/sync"}"#;
        let result = ensure_sink_dlq_config(source, &config()).unwrap();
        let value: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value["http.retry.max"], "10");
        assert_eq!(value["http.retry.backoff.ms"], "3000");
        // 旧键名不能被塞进新实现：那只会产生 unused 告警
        assert!(value.get("max.retries").is_none());
        assert!(value.get("retry.backoff.ms").is_none());
    }

    /// 反过来也要对：插件还没升级时按新键名注入，重试配置就静默失效了
    #[test]
    fn rebue_legacy_sink_keeps_old_retry_keys() {
        for class in ["rebue.wheel.kafka.httpsink.HttpSinkConnector"] {
            let source = format!(
                r#"{{"connector.class":"{class}","topics":"dbz.orders","http.url":"http://magic/sync"}}"#
            );
            let result = ensure_sink_dlq_config(&source, &config()).unwrap();
            let value: Value = serde_json::from_str(&result).unwrap();
            assert_eq!(value["max.retries"], "10", "{class}");
            assert_eq!(value["retry.backoff.ms"], "3000", "{class}");
            assert!(value.get("http.retry.max").is_none(), "{class}");
        }
    }

    #[test]
    fn overrides_user_supplied_tolerance_and_topic() {
        let source = r#"{"connector.class":"io.confluent.connect.jdbc.JdbcSinkConnector","errors.tolerance":"none","errors.deadletterqueue.topic.name":"other-dlq"}"#;
        let result = ensure_sink_dlq_config(source, &config()).unwrap();
        let value: Value = serde_json::from_str(&result).unwrap();
        assert_eq!(value[KEY_ERRORS_TOLERANCE], "all");
        assert_eq!(value[KEY_DLQ_TOPIC], "dbz-connect-dlq");
        // 非 HTTP Sink 不写 HTTP Sink 专有的重试参数
        assert!(value.get("max.retries").is_none());
        assert!(value.get("http.retry.max").is_none());
    }

    #[test]
    fn rejects_invalid_json_and_topic_name() {
        assert!(ensure_sink_dlq_config("not-json", &config()).is_err());
        let mut cfg = config();
        cfg.topic = "bad topic!".into();
        assert!(ensure_sink_dlq_config("{}", &cfg).is_err());
    }

    #[test]
    fn dlq_topic_must_not_be_in_subscriptions() {
        let list = r#"{"topics":"dbz.orders, dbz-connect-dlq"}"#;
        assert!(ensure_sink_dlq_config(list, &config()).is_err());
        let regex = r#"{"topics.regex":"dbz-.*"}"#;
        assert!(ensure_sink_dlq_config(regex, &config()).is_err());
        let safe = r#"{"topics":"dbz.orders","topics.regex":"dbz\\.orders\\..*"}"#;
        assert!(ensure_sink_dlq_config(safe, &config()).is_ok());
        // Java 支持后行断言、Rust regex 不支持：编译不了就交给 Connect 判断，不误拒
        let java_only = r#"{"topics.regex":"(?<=dbz).*"}"#;
        assert!(ensure_sink_dlq_config(java_only, &config()).is_ok());
    }

    #[test]
    fn header_prefixes_are_both_accepted() {
        let mut headers = BTreeMap::new();
        headers.insert("__connect.errors.topic".into(), b"dbz.orders".to_vec());
        headers.insert(
            "_connect.errors.exception.class.name".into(),
            b"org.apache.kafka.connect.errors.DataException".to_vec(),
        );
        assert_eq!(
            header_text(&headers, HDR_TOPIC).as_deref(),
            Some("dbz.orders")
        );
        assert_eq!(
            header_text(&headers, HDR_EXCEPTION_CLASS).as_deref(),
            Some("org.apache.kafka.connect.errors.DataException")
        );
    }

    /// Apache Kafka `DeadLetterQueueReporter` 里 `HEADER_PREFIX + <suffix>` 的实际常量，
    /// 这里按真实 key 锁一遍，避免常量改动后线上同步静默拿不到源坐标/连接器名。
    #[test]
    fn header_constants_match_connect_dlq_reporter_keys() {
        let mut headers = BTreeMap::new();
        let pairs = [
            ("topic", "dbz.orders"),
            ("partition", "3"),
            ("offset", "42"),
            ("connector.name", "http-sink-orders"),
            (
                "exception.class.name",
                "org.apache.kafka.connect.errors.DataException",
            ),
            ("exception.message", "missing field id"),
            ("exception.stacktrace", "at ..."),
        ];
        for (suffix, value) in pairs {
            headers.insert(
                format!("__connect.errors.{suffix}"),
                value.as_bytes().to_vec(),
            );
        }
        assert_eq!(
            header_text(&headers, HDR_TOPIC).as_deref(),
            Some("dbz.orders")
        );
        assert_eq!(header_text(&headers, HDR_PARTITION).as_deref(), Some("3"));
        assert_eq!(header_text(&headers, HDR_OFFSET).as_deref(), Some("42"));
        assert_eq!(
            header_text(&headers, HDR_CONNECTOR_NAME).as_deref(),
            Some("http-sink-orders")
        );
        assert_eq!(
            header_text(&headers, HDR_EXCEPTION_CLASS).as_deref(),
            Some("org.apache.kafka.connect.errors.DataException")
        );
        assert_eq!(
            header_text(&headers, HDR_EXCEPTION_MESSAGE).as_deref(),
            Some("missing field id")
        );
        assert_eq!(
            header_text(&headers, HDR_EXCEPTION_STACKTRACE).as_deref(),
            Some("at ...")
        );
    }

    #[test]
    fn classification_is_display_only_but_stable() {
        assert_eq!(
            classify_error(
                "org.apache.kafka.connect.errors.DataException",
                "missing field id"
            )
            .0,
            DeadLetterFailureCategory::Deterministic
        );
        assert_eq!(
            classify_error(
                "org.apache.kafka.connect.errors.RetriableException",
                "timeout"
            )
            .0,
            DeadLetterFailureCategory::Transient
        );
        assert_eq!(
            classify_error("java.lang.RuntimeException", "oops").0,
            DeadLetterFailureCategory::Unknown
        );
        assert_eq!(
            classify_error(
                "org.apache.kafka.connect.errors.DataException",
                "missing field id"
            )
            .1,
            DeadLetterFailureSubtype::FieldValidation
        );
    }

    #[test]
    fn classification_covers_each_family_and_conflicting_keywords() {
        let cases = [
            (
                "java.net.SocketTimeoutException",
                "timed out after 3000ms",
                "timeout",
                "transport_timeout",
            ),
            (
                "org.postgresql.util.PSQLException",
                "ERROR: duplicate key violates unique constraint ux_order_no",
                "unique_violation",
                "constraint_violation",
            ),
            (
                "org.apache.kafka.connect.errors.DataException",
                "missing field order_id",
                "required_field_missing",
                "field_validation",
            ),
            (
                "org.apache.kafka.connect.errors.DataException",
                "failed to parse JSON: Unrecognized token 'x'",
                "json_parse",
                "data_format",
            ),
            (
                "org.apache.kafka.connect.errors.SerializationException",
                "serialization failed for Avro record",
                "serialization_failed",
                "serialization",
            ),
            (
                "org.apache.kafka.common.config.ConfigException",
                "Invalid value for configuration bootstrap.servers",
                "config_invalid",
                "connection_config",
            ),
            (
                "io.confluent.connect.http.HttpSinkConnector",
                "downstream HTTP status 503",
                "downstream_http_5xx",
                "downstream_business",
            ),
            (
                "io.confluent.connect.http.HttpSinkConnector",
                "downstream response code 400",
                "downstream_http_4xx",
                "downstream_business",
            ),
            (
                "java.lang.RuntimeException",
                "unexpected oops",
                "unknown",
                "unknown",
            ),
        ];
        for (class, message, code, family) in cases {
            let result = classify_error_detail(class, message);
            assert_eq!(result.error_code, code, "{class} / {message}");
            assert_eq!(result.error_family, family, "{class} / {message}");
            assert!(!result.normalized_reason.is_empty());
            assert!(!result.reason.is_empty());
        }
    }

    #[test]
    fn legacy_editable_classification_is_unchanged_for_conflicting_messages() {
        let config = classify_error_detail(
            "org.apache.kafka.common.config.ConfigException",
            "Invalid value for configuration required field",
        );
        assert_eq!(config.error_family, "connection_config");
        assert_eq!(config.category, DeadLetterFailureCategory::Deterministic);
        assert_eq!(
            config.subtype,
            DeadLetterFailureSubtype::FieldValidation,
            "旧规则只看类名确定性与消息字段词，不能因新归因收紧可编辑白名单"
        );

        let serialization = classify_error_detail(
            "org.apache.kafka.connect.errors.SerializationException",
            "missing field id during serialization failed",
        );
        assert_eq!(serialization.error_family, "serialization");
        assert_eq!(
            serialization.subtype,
            DeadLetterFailureSubtype::FieldValidation,
            "新错误族可归为序列化，但旧编辑白名单仍由旧 subtype 决定"
        );
    }

    #[test]
    fn normalization_removes_only_variable_values_and_keeps_identifiers() {
        let normalized = normalize_error_reason(
            "io.debezium.DebeziumException",
            "order_id=1001 field42 violates ck_order_2; id=550e8400-e29b-41d4-a716-446655440000 at dbz.orders-3-987654",
        );
        assert!(normalized.contains("order_id=<number>"));
        assert!(normalized.contains("field42"));
        assert!(normalized.contains("ck_order_2"));
        assert!(normalized.contains("<uuid>"));
        assert!(normalized.contains("dbz.orders-<partition>-<offset>"));
        assert!(!normalized.contains("1001"));
        assert!(normalized.starts_with("DebeziumException: "));
    }

    #[test]
    fn fingerprint_is_stable_length_prefixed_and_connector_scoped() {
        let args = (
            7,
            "orders-sink",
            "dbz.orders",
            "sink_write",
            "missing_field",
            "field_validation",
            "DataException: missing field id",
        );
        let fingerprint = error_fingerprint(args.0, args.1, args.2, args.3, args.4, args.5, args.6);
        assert_eq!(fingerprint, "6a9d89001b7a83062802e04e2a08d1a1");
        assert_eq!(
            fingerprint,
            error_fingerprint(args.0, args.1, args.2, args.3, args.4, args.5, args.6)
        );
        assert_ne!(
            fingerprint,
            error_fingerprint(8, args.1, args.2, args.3, args.4, args.5, args.6)
        );
        assert_ne!(
            fingerprint,
            error_fingerprint(
                args.0,
                "orders-sink|x",
                args.2,
                args.3,
                args.4,
                args.5,
                args.6
            )
        );
    }

    #[test]
    fn non_json_payload_is_kept_as_raw_text() {
        let bytes = b"id,order_no\n1001,SO-1".to_vec();
        let value = payload_value(&bytes);
        assert_eq!(
            value.get("__raw_utf8").and_then(Value::as_str),
            Some("id,order_no\n1001,SO-1")
        );
        assert_eq!(payload_bytes(&value), bytes);
    }

    #[test]
    fn non_utf8_payload_does_not_panic_or_disappear() {
        let value = payload_value(&[0xff, 0xfe, 0x00]);
        assert!(value.get("__raw_utf8").is_some());
        assert!(!payload_bytes(&value).is_empty());
    }

    #[test]
    fn json_payload_round_trips() {
        let bytes = br#"{"id":1001,"order_no":"SO-1"}"#.to_vec();
        let value = payload_value(&bytes);
        assert_eq!(value["id"], 1001);
        let restored = payload_bytes(&value);
        let parsed: Value = serde_json::from_slice(&restored).unwrap();
        assert_eq!(parsed["order_no"], "SO-1");
    }
}
