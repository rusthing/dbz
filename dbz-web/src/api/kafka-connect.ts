/**
 * # Kafka Connect 集群接口
 *
 * 对应 `#[router(crud)]` 的 `DbzKafkaConnectRouter`，路径前缀 `/dbz/kafka-connect`。
 */

import { apiDelete, apiGet, apiGetPage, apiGetList, apiPost, apiPut, type QueryParams } from './client';
import type {
  DbzKafkaConnectAddInput,
  DbzKafkaConnectDetectVo,
  DbzKafkaConnectHealthVo,
  DbzKafkaConnectModifyInput,
  DbzKafkaConnectVo,
  Id,
  PageRx,
} from './types';

const BASE = '/dbz/kafka-connect';

export const kafkaConnectApi = {
  /**
   * 分页查询：走框架 `search/page`，列筛选的 `字段-op` / `字段-0…` 才解析得到。
   * QueryDto：`name` / `url` / `run_status` / `enabled` + 分页参数。
   */
  page: (params?: QueryParams): Promise<PageRx<DbzKafkaConnectVo>> => apiGetPage(BASE + '/search/page', params),

  /** 全量列表，用于下拉选项与总览统计 */
  list: (params?: QueryParams): Promise<DbzKafkaConnectVo[]> => apiGetList(BASE + '/list', params),

  /** 新增 */
  add: (input: DbzKafkaConnectAddInput): Promise<DbzKafkaConnectVo> => apiPost(BASE, input),

  /** 修改 */
  modify: (input: DbzKafkaConnectModifyInput): Promise<DbzKafkaConnectVo> => apiPut(BASE, input),

  /** 删除（需审核/登录口令 SM3 摘要；名下仍有连接器时系统会拒绝） */
  remove: (id: Id, auditPswd: string): Promise<DbzKafkaConnectVo> =>
    apiDelete(`${BASE}/${id}`, undefined, { "X-Audit-Pswd": auditPswd }),

  /**
   * 探测 Connect 自身健康状态（只读，不回写库内 run_status）
   *
   * 连不上也是 200，用 `reachable` 与 `message` 表达结论；版本、worker 数来自集群。
   */
  health: (kafkaConnectId: Id): Promise<DbzKafkaConnectHealthVo> =>
    apiGet(BASE + '/health', { kafkaConnectId }),

  /**
   * 检测并同步 Connect 上的连接器（写接口）
   *
   * 只看 `connectorConfig` 与远端存在性，不看运行状态：远端有库内没有 → 补录；
   * 配置不一致 → 标记 `inconsistent`；远端已不存在 → 置禁用并标记。
   */
  detect: (kafkaConnectId: Id): Promise<DbzKafkaConnectDetectVo> =>
    apiPost(BASE + '/detect', { kafkaConnectId }),
};
