import type { AppConfig, Authz } from "@/lib/app-config";
import { AUTH_MODE } from "@/lib/auth-core";
import { BUILTIN_MENUS, BUILTIN_PERM_URNS } from "@/components/layout/builtin-menus";

/** dbz 应用壳差异；业务 API、画布与连接器编辑器留在本仓。 */
export const appConfig: AppConfig = {
  code: "dbz",
  scopeClass: "dbz-federated",
  brandName: "Debezium 控制台",
  brandSubtitle: "Kafka · Connect · 连接器",
  footerName: "dbz-svr",
  footerDescription: "拓扑 · 连接器 · 死信",
  commandBrand: "dbz-web",
  shellPrefsKey: "dbz.shell.collapsed",
  renderRootMenu: false,
  homePath: "/control-panel",
  authzFallback: (userId: string, reason: string): Authz | null => {
    if (!import.meta.env.DEV || AUTH_MODE !== "disabled") return null;
    return {
      userId,
      roles: [],
      perms: [],
      menus: BUILTIN_MENUS,
      permUrns: BUILTIN_PERM_URNS,
      scopes: [],
      loadedAt: String(Date.now()),
      ephemeral: true,
      ...({ reason } as object),
    };
  },
  authzNotice: (authz: Authz): string | null =>
    authz.ephemeral
      ? "adm 暂不可用，当前以开发内置菜单运行；联调动态菜单与权限请启动 adm-svr。"
      : null,
  headerAccessory: null,
  fullBleed: (pathname: string) => pathname.replace(/\/+$/, "") === "/control-panel",
  customShell: false,
};
