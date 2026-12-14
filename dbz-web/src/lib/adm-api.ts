import { AUTH_BASE, authHeaders, handleUnauthorized } from "@/lib/auth-core";
import { ApiError, request, type RequestOptions } from "@/lib/http";
import { sm3 } from "@/lib/sm3";
import type {
  AdmAppOption,
  AdmLoginResult,
  AdmMeContract,
  AdmAccountUser,
  ChangePasswordInput,
  VerifyAuditPasswordResult,
} from "@/lib/adm-contract";

/**
 * adm 账户与应用目录适配层。
 *
 * `VITE_AUTH_BASE` 历史上有两种填法：
 * - `/adm-rs-svr`（网关服务名，auth-core 再补 `/adm`）
 * - `/adm-rs-svr/adm` 或 `/adm`（已经含 adm 内部前缀）
 * 这里统一规范化为含 `/adm` 的 base，避免拼出 `/adm/adm/auth/me`。
 */
export const ADM_API_BASE = `${AUTH_BASE}/adm`;

function admRequest<T>(path: string, init: RequestOptions = {}) {
  return request<T>(path, { ...init, baseUrl: ADM_API_BASE });
}

export const admAuthApi = {
  me: <T = AdmMeContract>() => admRequest<T>("/auth/me"),
  login: (input: { account: string; loginPswd: string; deviceId?: string; clientType?: string }) =>
    admRequest<AdmLoginResult>("/auth/login", { method: "POST", body: input, userHeader: false }),
  logout: () => admRequest<unknown>("/auth/logout", { method: "POST", userHeader: false }),
  changePassword: (body: ChangePasswordInput) =>
    admRequest<void>("/auth/change-password", { method: "POST", body }),
  verifyAuditPassword: (auditPswd: string) =>
    admRequest<VerifyAuditPasswordResult>("/auth/verify-audit-password", {
      method: "POST",
      body: { auditPswd },
    }),
};

/**
 * 侧栏/路由取当前用户可见的应用目录。
 *
 * `/app/list` 是应用管理 CRUD，需要 GET:/adm/app/list；普通业务账号未必有该权限。
 * `/app/directory` 在认证白名单内按当前用户菜单/授权范围返回，并带 appId，
 * 适合所有联邦外壳定位自身应用。管理页的完整 CRUD 仍走各仓自己的业务 API。
 */
export async function listActiveAppOptions(): Promise<AdmAppOption[]> {
  const rows = await admRequest<Array<AdmAppOption & { appId?: string }>>(
    "/app/directory?clientType=1",
  );
  return (rows ?? [])
    .map((app) => ({ ...app, id: app.appId ?? app.id, enabled: true }))
    .filter((app) => Boolean(app.id))
    .sort((a, b) => a.sortOrder - b.sortOrder);
}

/** 当前账号资料；只能按当前 session 的 userId 读取。 */
export const currentUserApi = {
  get: (userId: string) => admRequest<AdmAccountUser>(`/user/${encodeURIComponent(userId)}`),
  modifyProfile: (userId: string, body: Record<string, unknown>) =>
    admRequest<void>("/user", { method: "PUT", body: { id: userId, ...body } }),
};

export async function verifyAuditPassword(plain: string): Promise<VerifyAuditPasswordResult | undefined> {
  const text = plain.trim();
  if (!text) throw new Error("请输入审核口令");
  try {
    return await admAuthApi.verifyAuditPassword(sm3(text));
  } catch (error) {
    if (!(error instanceof ApiError)) throw error;
    switch (error.code) {
      case "ADM00008":
        throw new Error("口令尝试过于频繁，请稍后再试");
      case "ADM00009":
        throw new Error("当前账号不可用，无法完成审核");
      default:
        throw error;
    }
  }
}

/** 供头像上传等 FormData 通道复用 adm 认证与 401 处理。 */
export async function admFetch(path: string, init: RequestInit = {}): Promise<Response> {
  const headers = new Headers(init.headers);
  for (const [name, value] of Object.entries(authHeaders())) headers.set(name, value);
  const response = await fetch(`${ADM_API_BASE}${path}`, {
    ...init,
    credentials: "include",
    headers,
  });
  if (response.status === 401) handleUnauthorized();
  return response;
}
