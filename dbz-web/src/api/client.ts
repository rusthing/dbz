/**
 * 业务 API 的兼容出口：统一使用 kit HTTP / auth-core / Ro 拆封。
 * 旧调用方仍拿到 `extra` 和带 code/detail 的 ApiError；特殊响应不套 CRUD 解析器。
 */
import { ApiError, request, toQueryString } from '@/lib/http';
import type { PageQuery } from '@/lib/api-types';
import type { PageRx, Ro } from './types';

export { ApiError, toQueryString };

/**
 * 业务查询参数：与框架 `search/page` 的口径一致（`字段-op` / `字段-0…`），
 * 所以值可以是数组 —— 列筛选的枚举多选就是 `字段-0=a&字段-1=b`。
 */
export type QueryParams = PageQuery;

async function call<T>(
  method: string,
  path: string,
  options: { params?: QueryParams; body?: unknown; headers?: Record<string, string> } = {},
): Promise<T> {
  return request<T>(path, {
    method,
    query: options.params,
    body: options.body,
    headers: options.headers,
  }) as Promise<T>;
}

/** GET，返回业务数据。 */
export async function apiGet<T>(path: string, params?: QueryParams): Promise<T> {
  return call<T>('GET', path, { params });
}

/** GET 列表，extra 缺失时返回空数组。 */
export async function apiGetList<T>(path: string, params?: QueryParams): Promise<T[]> {
  return (await call<T[] | undefined>('GET', path, { params })) ?? [];
}

/** GET 分页，extra 缺失时返回空页。 */
export async function apiGetPage<T>(path: string, params?: QueryParams): Promise<PageRx<T>> {
  return (
    (await call<PageRx<T> | undefined>('GET', path, { params })) ?? {
      pageNum: 1,
      total: 0,
      list: [],
    }
  );
}

/** POST，返回业务数据。 */
export async function apiPost<T>(path: string, body?: unknown): Promise<T> {
  return call<T>('POST', path, { body });
}

/** PUT；params 供 stop/resume 等无请求体但目标在 query 的接口使用。 */
export async function apiPut<T>(path: string, body?: unknown, params?: QueryParams): Promise<T> {
  return call<T>('PUT', `${path}${toQueryString(params)}`, { body });
}

/** DELETE，参数走 query；受控删除通过 headers 传审核口令 SM3 摘要。 */
export async function apiDelete<T>(path: string, params?: QueryParams, headers?: Record<string, string>): Promise<T> {
  return call<T>('DELETE', path, { params, headers });
}

/**
 * DELETE 携带 JSON body（节点删除、死信 purge）。
 *
 * `params` 走 query：列筛选口径的写操作把 `字段-op` 放在这里，body 只放业务字段。
 */
export async function apiDeleteWithBody<T>(
  path: string,
  body?: unknown,
  params?: QueryParams,
): Promise<T> {
  return call<T>('DELETE', path, { params, body });
}

/** 需要完整 Ro.msg 的特殊调用可显式使用；普通业务仍用上面的 extra 方法。 */
export type { Ro };
