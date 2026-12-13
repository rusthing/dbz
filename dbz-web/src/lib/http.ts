import { authHeaders, handleUnauthorized } from "@/lib/auth-core";
import type { PageQuery, Ro } from "@/lib/api-types";

const API_BASE = (import.meta.env.VITE_API_BASE ?? "").replace(/\/+$/, "");

/** 业务接口前缀（`VITE_API_BASE`），跨服务调用（如上传头像到 oss-rs-svr）也拼在它后面 */
export { API_BASE };

export class ApiError extends Error {
  readonly result?: number;
  readonly code?: string;
  readonly detail?: string;
  readonly status: number;

  constructor(message: string, options: { result?: number; code?: string; detail?: string; status?: number } = {}) {
    super(message);
    this.name = "ApiError";
    this.result = options.result;
    this.code = options.code;
    this.detail = options.detail;
    this.status = options.status ?? 0;
  }
}

export interface RequestOptions extends Omit<RequestInit, "body"> {
  body?: unknown;
  /** 跳过空值的 query 序列化；也可直接把查询串拼在 path 上。 */
  query?: PageQuery;
  /** 默认带 X-User-Id；鉴权以 Authorization 为准，服务端中间件会用令牌里的用户覆盖该头 */
  userHeader?: boolean;
  /** 覆盖业务 API 基址；adm 账户接口使用独立的 AUTH_BASE。 */
  baseUrl?: string;
}

/** 把查询对象拼成 query string，跳过空值。 */
export function toQueryString(query?: PageQuery): string {
  if (!query) return "";
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) {
    if (value === undefined || value === null || value === "") continue;
    params.set(key, String(value));
  }
  const text = params.toString();
  return text ? `?${text}` : "";
}

/**
 * 发送请求并拆 Ro 信封。
 *
 * - HTTP 非 2xx、`result !== 1` 一律抛 `ApiError`
 * - 成功时返回 `extra`（列表/对象/登录结果都在这里）
 */
export async function request<T>(path: string, options: RequestOptions = {}): Promise<T | undefined> {
  const { body, query, userHeader = true, baseUrl = API_BASE, headers: inputHeaders, ...rest } = options;
  const requestBase = baseUrl.replace(/\/+$/, "");
  const requestUrl = `${requestBase}${path}${toQueryString(query)}`;
  const headers = new Headers(inputHeaders);

  if (body !== undefined && !headers.has("Content-Type")) {
    headers.set("Content-Type", "application/json");
  }
  // 统一从 auth-core 取认证头：required 模式带 Bearer，disabled 模式固定 X-User-Id=0。
  const auth = authHeaders();
  for (const [name, value] of Object.entries(auth)) {
    if (name === "X-User-Id" && !userHeader) continue;
    headers.set(name, value);
  }

  let response: Response;
  try {
    response = await fetch(requestUrl, {
      ...rest,
      // 认证走 adm 下发的 HttpOnly Cookie，浏览器只在带凭据时才会自动附带
      credentials: "include",
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch (error) {
    throw new ApiError(
      requestBase
        ? `无法连接接口（${requestUrl}）：${error instanceof Error ? error.message : "网络错误"}`
        : `无法连接接口（${path}）：${error instanceof Error ? error.message : "网络错误"}`,
      { status: 0 },
    );
  }

  // 先处理 401 再解析响应体：网关/登录页可能返回空体或 HTML，不能让 JSON 解析
  // 错误抢先阻断会话清理。
  if (response.status === 401) {
    // 令牌无效/过期/已登出：即使构建成 disabled 也要清掉本地会话并回登录页。
    handleUnauthorized();
  }

  const text = await response.text();
  let payload: Ro<T> | null = null;
  if (text) {
    try {
      payload = JSON.parse(text) as Ro<T>;
    } catch {
      throw new ApiError(`接口返回的不是 JSON（HTTP ${response.status}）`, {
        status: response.status,
        detail: text.slice(0, 200),
      });
    }
  }

  if (!response.ok) {
    const statusHint =
      response.status === 401
        ? "登录状态已失效，请重新登录"
        : response.status === 403
          ? "当前账号没有执行该操作的权限"
          : `请求失败（HTTP ${response.status}）`;
    throw new ApiError(payload?.msg || statusHint, {
      status: response.status,
      result: payload?.result,
      code: payload?.code,
      detail: payload?.detail,
    });
  }
  if (!payload) {
    throw new ApiError("服务器没有返回内容，请稍后重试", { status: response.status });
  }
  if (payload.result !== 1) {
    // 少数认证接口在 HTTP 200 里用 ADM00005 表达令牌失效，语义与 401 一致。
    if (payload.code === "ADM00005") handleUnauthorized();
    throw new ApiError(payload.msg || "操作没有成功，请稍后重试", {
      status: response.status,
      result: payload.result,
      code: payload.code,
      detail: payload.detail,
    });
  }
  return payload.extra;
}
