//! `SearchParams` → `Condition` + 分页排序的唯一翻译点。
//!
//! dbz 的列表端点全是手写 DTO（只认固定字段的等值/区间），表头列筛选用的是
//! 框架 `search/page` 那套 `字段-op` / `字段-0…` 口径。这里统一翻一次，避免每个
//! ctrl 各写一遍：`/dbz/{资源}/search/page` 取参数都走本模块。
//!
//! 排序不在这里解析成元组：dbz 的 DAO `page_by_condition` 认 `字段:asc,字段:desc`
//! 这样的字符串，`_orderBy` 原文直接透传即可。

use std::collections::HashMap;

use robotech::dao::{build_search_condition, SearchParams};
use sea_orm::{ColumnTrait, Condition};

/// 一次列表查询需要的三件事：筛选条件、分页、排序。
pub struct ListSearch {
    /// 列筛选条件；没有条件时是空 `Condition::all()`。
    pub condition: Condition,
    /// 页码，从 1 开始。
    pub page: u64,
    /// 每页条数，已 clamp 到 `[1, 200]`。
    pub size: u64,
    /// `_orderBy` / `_order_by` 原文，交给 DAO 解析。
    pub order_by: Option<String>,
}

impl ListSearch {
    /// 兜底 20 条/页，与各端点 DTO 的默认值一致。
    pub fn page_size(&self) -> (u64, u64) {
        (self.page.max(1), self.size.clamp(1, 200))
    }
}

/// 把扁平查询参数翻成筛选 / 分页 / 排序。
///
/// `like` 是 `_keyword` 参与模糊匹配的列；列名走 snake_case，与实体列同名。
pub fn list_search<C: ColumnTrait>(query: &HashMap<String, String>, like: &[C]) -> ListSearch {
    let params = SearchParams::from_query(query);
    let flat = params.to_query_map();
    let order_by = flat
        .get("_orderBy")
        .or_else(|| flat.get("_order_by"))
        .filter(|expr| !expr.trim().is_empty())
        .cloned();
    let size = params.size().value();
    ListSearch {
        condition: build_search_condition(&params, like),
        page: params.page().value(),
        size: if size == 0 { 20 } else { size },
        order_by,
    }
}

/// 把扁平查询参数里 DTO 声明过的字段还原成 DTO。
///
/// `search/page` 用 `Query<HashMap<String, String>>` 取参数（`Query<Dto>` 只能有一个
/// 提取器），业务字段（连接器、状态、时间窗）会因此丢掉；这里用 serde 把同一份 map
/// 转回 DTO，未知键（`字段-op` / `字段-0` / `_keyword`）由 serde 忽略。
///
/// 实现上把 map 重新编码成 query string 再交给 `serde_urlencoded`，和 `Query<Dto>`
/// 走同一条反序列化路径：数字枚举、`U64`、布尔、字符串的解析结果与 `/page` 逐字段
/// 一致，不需要按字段类型各写一遍。解析不出来时回落默认值（等价于没传）。
pub fn dto_from_query<D>(query: &HashMap<String, String>) -> D
where
    D: serde::de::DeserializeOwned + Default,
{
    match serde_urlencoded::to_string(query) {
        Ok(encoded) => serde_urlencoded::from_str(&encoded).unwrap_or_default(),
        Err(_) => D::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dto::DbzDeadLetterQueryDto;

    #[test]
    fn dto_from_query_keeps_business_fields_and_ignores_column_ops() {
        let mut query = HashMap::new();
        query.insert("connectorType".to_string(), "2".to_string());
        query.insert("status".to_string(), "0".to_string());
        query.insert("topic-op".to_string(), "ct".to_string());
        query.insert("topic-0".to_string(), "dbz".to_string());
        query.insert("_page".to_string(), "3".to_string());
        let dto: DbzDeadLetterQueryDto = dto_from_query(&query);
        assert_eq!(dto.status.map(|s| s as i32), Some(0));
        assert_eq!(dto.connector_type.map(|t| t as i32), Some(2));
        assert_eq!(dto._page.map(|p| p.value()), Some(3));
        assert!(dto.topic.is_none());
    }

    #[test]
    fn list_search_parses_column_ops_and_paging() {
        let mut query = HashMap::new();
        query.insert("topic-op".to_string(), "ct".to_string());
        query.insert("topic-0".to_string(), "dbz".to_string());
        query.insert("_page".to_string(), "2".to_string());
        query.insert("_size".to_string(), "50".to_string());
        query.insert("_orderBy".to_string(), "last_seen_ms:desc".to_string());
        let search = list_search::<crate::mo::dbz_dead_letter::Column>(&query, &[]);
        assert_eq!(search.page_size(), (2, 50));
        assert_eq!(search.order_by.as_deref(), Some("last_seen_ms:desc"));
    }
}
