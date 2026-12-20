/**
 * # 死信接口
 *
 * 对应 `DbzDeadLetterRouter`，路径前缀 `/dbz/dead-letter`。
 *
 * 死信由 Kafka Connect 写进 DLQ topic，系统负责增量同步；页面只做查询、重投与
 * 处置。重投是把报文写回源 topic 让 Connect 重新消费，不再直接 POST 下游地址。
 */

import { apiDeleteWithBody, apiGet, apiGetPage, apiPost, type QueryParams } from './client';
import type {
  DbzDeadLetterCountVo,
  DbzDeadLetterDiscardInput,
  DbzDeadLetterEditPayloadInput,
  DbzDeadLetterMarkHandledInput,
  DbzDeadLetterPurgeInput,
  DbzDeadLetterRetryInput,
  DbzDeadLetterUnmarkHandledInput,
  DbzDeadLetterRetryResultVo,
  DbzDeadLetterVo,
  DbzDeadLetterAttemptVo,
  DbzDeadLetterGroupVo,
  DbzDeadLetterOverviewVo,
  DbzDeadLetterRecordSummaryVo,
  DbzDeadLetterRuntimeFaultsVo,
  PageRx,
} from './types';

const BASE = '/dbz/dead-letter';

export const deadLetterApi = {
  /** 立即从 Kafka Connect 的 DLQ topic 同步一次，返回新落库条数 */
  sync: (): Promise<number> => apiPost(BASE + '/sync', {}),

  /** 分页查询（`connectorType` / `connectorId` / `status` / `topic` / `startMs` / `endMs`） */
  page: (params?: QueryParams): Promise<PageRx<DbzDeadLetterVo>> =>
    apiGetPage(BASE + '/page', params),

  /**
   * 分页查询（表头列筛选口径）。
   *
   * 与 `page` 同一份数据，额外解析 `字段-op` / `字段-0…` / `_keyword`：列筛选的字段
   * 必须是实体列名（snake_case），驼峰业务参数在这里不生效（业务参数仍走 `page`）。
   */
  search: (params?: QueryParams): Promise<PageRx<DbzDeadLetterVo>> =>
    apiGetPage(BASE + '/search/page', params),

  /** 当前保留死信的错误分析概览；connectorId/connectorName 可限定连接器 */
  overview: (params?: QueryParams): Promise<DbzDeadLetterOverviewVo> =>
    apiGet(BASE + '/overview', params),

  /** 问题组分页；时间筛选作用于最近失败时间 */
  groupPage: (params?: QueryParams): Promise<PageRx<DbzDeadLetterGroupVo>> =>
    apiGetPage(BASE + '/group/page', params),

  /** 问题组分页（表头列筛选口径，`字段-op` 走实体列名） */
  groupSearch: (params?: QueryParams): Promise<PageRx<DbzDeadLetterGroupVo>> =>
    apiGetPage(BASE + '/search/group/page', params),

  groupDetail: (id: string): Promise<DbzDeadLetterGroupVo> =>
    apiGet(`${BASE}/group/${encodeURIComponent(id)}`),

  groupRecords: (id: string, params?: QueryParams): Promise<PageRx<DbzDeadLetterRecordSummaryVo>> =>
    apiGetPage(`${BASE}/group/${encodeURIComponent(id)}/records`, params),

  /** 组内记录分页（表头列筛选口径） */
  groupRecordsSearch: (id: string, params?: QueryParams): Promise<PageRx<DbzDeadLetterRecordSummaryVo>> =>
    apiGetPage(`${BASE}/search/group/${encodeURIComponent(id)}/records`, params),

  groupAttempts: (id: string, params?: QueryParams): Promise<PageRx<DbzDeadLetterAttemptVo>> =>
    apiGetPage(`${BASE}/group/${encodeURIComponent(id)}/attempts`, params),

  /** 完整原始/待投报文、异常全文与 DLQ 坐标，只在单记录详情按需请求 */
  recordDetail: (id: string): Promise<DbzDeadLetterVo> =>
    apiGet(`${BASE}/record/${encodeURIComponent(id)}`),

  recordAttempts: (id: string, params?: QueryParams): Promise<PageRx<DbzDeadLetterAttemptVo>> =>
    apiGetPage(`${BASE}/record/${encodeURIComponent(id)}/attempts`, params),

  /** Connect 当前运行故障；单台不可用会在 connects 内降级，不拖垮死信查询 */
  runtimeFaults: (params?: QueryParams): Promise<DbzDeadLetterRuntimeFaultsVo> =>
    apiGet(BASE + '/runtime-faults', params),

  /** 待处理计数：不传连接器时按连接器分组返回全部 */
  pendingCount: (params?: QueryParams): Promise<DbzDeadLetterCountVo[]> =>
    apiGet(BASE + '/pending-count', params),

  /** 单条或批量重投；`payload` 传修改后的 JSON 文本时仅支持单条 */
  retry: (input: DbzDeadLetterRetryInput): Promise<DbzDeadLetterRetryResultVo[]> =>
    apiPost(BASE + '/retry', input),

  /** 保存修改后的待投报文（不重投），原始报文不覆盖 */
  editPayload: (input: DbzDeadLetterEditPayloadInput): Promise<DbzDeadLetterVo> =>
    apiPost(BASE + '/edit-payload', input),

  /**
   * 按列筛选口径清理：清理范围与 `search` 同源。
   *
   * 页面「清理」必须走这一支 —— 否则列表按列筛选缩小了范围，清理仍按旧的
   * 业务参数执行，会出现「看到的是这几条、删掉的是另外几条」。
   */
  searchPurge: (input: DbzDeadLetterPurgeInput, params?: QueryParams): Promise<void> =>
    apiDeleteWithBody(BASE + '/search/purge', input, params),

  /** 单条或批量废弃 */
  discard: (input: DbzDeadLetterDiscardInput): Promise<void> =>
    apiPost(BASE + '/discard', input),

  /** 标记「已人工处理」：问题已在别处修好，记录处理说明 */
  markHandled: (input: DbzDeadLetterMarkHandledInput): Promise<void> =>
    apiPost(BASE + '/mark-handled', input),

  /** 撤销「已人工处理」，恢复为「待处理」 */
  unmarkHandled: (input: DbzDeadLetterUnmarkHandledInput): Promise<void> =>
    apiPost(BASE + '/unmark-handled', input),

  /**
   * 清理死信：按连接器/状态/topic/分类/原因/时间区间物理删除页面索引（条件全空即
   * 清空整张表），被删记录的坐标会写成墓碑，同步重扫不会再插回来；
   * `clearTopic` 为真时同时清空 DLQ topic 的历史报文，不可恢复且不受筛选条件限制。
   */
  purge: (input: DbzDeadLetterPurgeInput): Promise<void> =>
    apiDeleteWithBody(BASE + '/purge', input),
};
