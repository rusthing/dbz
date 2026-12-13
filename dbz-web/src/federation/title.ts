import type { AdmMenuContract as AdmMenuVo } from "@/lib/adm-contract";
import { PAGE_TITLES } from "@/pages/registry";
import { DEFAULT_HOME_PATH, LEGACY_PAGE_COMPONENTS } from "@/routes";

const STATIC_TITLES: Record<string, string> = {
  "/": "控制面板",
  "/login": "登录",
  "/profile": "个人资料",
  "/kafka-connector": PAGE_TITLES["kafka-connector"],
};

function normalizePath(path: string): string {
  if (!path.startsWith("/")) return "";
  return path.length > 1 ? path.replace(/\/+$/, "") : path;
}

function pathMatches(menuPath: string, pathname: string): boolean {
  return menuPath === "/"
    ? pathname === "/"
    : pathname === menuPath || pathname.startsWith(`${menuPath}/`);
}

/** 静态隐藏页优先，其次后端菜单真实名称（最长路径），最后回退到控制面板。 */
export function titleOfPath(pathname: string, menus: AdmMenuVo[] = []): string {
  const normalized = normalizePath(pathname) || "/";
  if (STATIC_TITLES[normalized]) return STATIC_TITLES[normalized];
  let matchedName = "";
  let matchedPath = "";
  for (const menu of menus) {
    if (menu.linkType !== 1 || menu.enabled === false) continue;
    const path = normalizePath(menu.path ?? "");
    if (!path || path === "/" || !pathMatches(path, normalized)) continue;
    if (path.length > matchedPath.length) {
      matchedName = menu.name;
      matchedPath = path;
    }
  }
  const component = LEGACY_PAGE_COMPONENTS[normalized];
  return matchedName || (component ? PAGE_TITLES[component] : undefined) || PAGE_TITLES["control-panel"] || DEFAULT_HOME_PATH;
}
