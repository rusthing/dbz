/**
 * # 下游（sink）连接器接口
 *
 * 对应 `DbzSinkConnectorRouter`，路径前缀 `/dbz/sink-connector`。
 */

import { apiDelete, apiGetPage, apiGetList, apiPost, apiPut, type QueryParams } from './client';
import type {
  DbzSinkConnectorAddInput,
  DbzSinkConnectorModifyInput,
  DbzSinkConnectorVo,
  Id,
  PageRx,
} from './types';

const BASE = '/dbz/sink-connector';

export const sinkConnectorApi = {
  /**
   * 分页查询：走框架 `search/page`，列筛选的 `字段-op` / `字段-0…` 才解析得到。
   * QueryDto：`name` / `connectorName` / `run_status` / `enabled` + 分页参数。
   */
  page: (params?: QueryParams): Promise<PageRx<DbzSinkConnectorVo>> => apiGetPage(BASE + '/search/page', params),

  /** 全量列表 */
  list: (params?: QueryParams): Promise<DbzSinkConnectorVo[]> => apiGetList(BASE + '/list', params),

  /** 新增 */
  add: (input: DbzSinkConnectorAddInput): Promise<DbzSinkConnectorVo> => apiPost(BASE, input),

  /** 修改 */
  modify: (input: DbzSinkConnectorModifyInput): Promise<DbzSinkConnectorVo> => apiPut(BASE, input),

  /** 删除（需审核/登录口令 SM3 摘要） */
  remove: (id: Id, auditPswd: string): Promise<DbzSinkConnectorVo> =>
    apiDelete(`${BASE}/${id}`, undefined, { "X-Audit-Pswd": auditPswd }),
};
