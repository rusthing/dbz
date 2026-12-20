//! 死信错误分析只读路由，全部复用“同步死信”查询权限。

#![allow(unused_imports)]

use robotech::macros::router;

#[router(routes [
    ("/dbz/dead-letter/overview", get(overview)),
    ("/dbz/dead-letter/group/page", get(group_page)),
    ("/dbz/dead-letter/search/group/page", get(search_group_page)),
    ("/dbz/dead-letter/group/{id}", get(group_detail)),
    ("/dbz/dead-letter/group/{id}/records", get(group_records)),
    ("/dbz/dead-letter/search/group/{id}/records", get(search_group_records)),
    ("/dbz/dead-letter/group/{id}/attempts", get(group_attempts)),
    ("/dbz/dead-letter/record/{id}", get(record_detail)),
    ("/dbz/dead-letter/record/{id}/attempts", get(record_attempts)),
    ("/dbz/dead-letter/runtime-faults", get(runtime_faults)),
])]
struct DbzDeadLetterAnalysisRouter;
