import { createElement, useEffect, useMemo } from "react";
import { Navigate, Route, Routes, useLocation } from "react-router-dom";
import { useAuth } from "@/auth/AuthContext";
import { RequireAuth, RequirePerm } from "@/auth/RequireAuth";
import { AppShell } from "@/components/layout/AppShell";
import { useScopedAppMenus } from "@/components/layout/use-shell-apps";
import { Button, EmptyState, Spinner } from "@/components/ui/primitives";
import { NotFoundPage } from "@/pages/NotFoundPage";
import { ProfilePage } from "@/pages/ProfilePage";
import LoginPage from "@/pages/login";
import {
  PAGE_COMPONENTS,
  PAGE_PERMS,
  isRegisteredComponent,
} from "@/pages/registry";
import { isCrossShell } from "@/lib/shell";
import { reportView } from "@/lib/embed-bridge";
import { titleOfPath } from "@/federation/title";
import {
  DEFAULT_HOME_PATH,
  LEGACY_PAGE_COMPONENTS,
  LEGACY_REDIRECTS,
} from "@/routes";
import type { AdmMenuContract } from "@/lib/adm-contract";

function UnregisteredPage({ menu }: { menu: AdmMenuContract }) {
  return (
    <EmptyState
      title="页面暂不可用"
      description={`菜单「${menu.name}」的组件 ${menu.component ?? "(空)"} 尚未登记，请升级前端或核对菜单配置。`}
    />
  );
}

function AuthzPendingPage() {
  return (
    <div className="flex flex-col items-center gap-3 py-16">
      <Spinner label="正在加载账号菜单与权限…" />
    </div>
  );
}

function AuthzErrorPage({ message, onRetry }: { message?: string | null; onRetry: () => void }) {
  return (
    <EmptyState
      title="账号权限加载失败"
      description={message ? `无法读取账号权限信息：${message}` : "页面与菜单暂时不可用。"}
      action={<Button onClick={onRetry}>重新加载</Button>}
    />
  );
}

function LoginRoute() {
  const { session } = useAuth();
  return session ? <Navigate to={DEFAULT_HOME_PATH} replace /> : <LoginPage />;
}

function EmbedRouteReporter() {
  const { pathname } = useLocation();
  const { authz } = useAuth();
  const { menus: scopedMenus } = useScopedAppMenus(authz?.menus, authz?.ephemeral === true);
  const title = titleOfPath(pathname, scopedMenus);
  useEffect(() => {
    if (pathname !== "/login") reportView(title, pathname);
  }, [pathname, title]);
  return null;
}

function pageElement(component: string) {
  const Page = PAGE_COMPONENTS[component];
  const perm = PAGE_PERMS[component];
  const page = createElement(Page);
  return perm ? <RequirePerm perm={perm}>{page}</RequirePerm> : page;
}

export function AppRoutes() {
  const { authz, authzError, authzLoading, refreshAuthz } = useAuth();
  const {
    menus: scopedMenus,
    pending: appsPending,
    error: appsError,
    retry: retryApps,
  } = useScopedAppMenus(authz?.menus, authz?.ephemeral === true);
  const location = useLocation();

  const menuRoutes = useMemo(() => {
    const reserved = new Set([
      ...Object.keys(LEGACY_PAGE_COMPONENTS).map((path) => path.slice(1)),
      ...Object.keys(LEGACY_REDIRECTS).map((path) => path.slice(1)),
      "profile",
    ]);
    const seen = new Set<string>();
    return [...(scopedMenus)]
      .sort((a, b) => a.treeCode.localeCompare(b.treeCode) || a.id.localeCompare(b.id))
      .flatMap((menu) => {
        if (!menu.component || menu.linkType !== 1 || menu.enabled === false) return [];
        if (isCrossShell(menu)) return [];
        const path = menu.path.startsWith("/") ? menu.path.slice(1) : menu.path;
        if (!path || path === "/" || reserved.has(path) || seen.has(path)) return [];
        seen.add(path);
        return [{ path, menu }];
      });
  }, [scopedMenus]);

  const pending = (authzLoading && !authz) || appsPending;
  const failed = (Boolean(authzError) && !authz) || Boolean(appsError);
  const scopeErrorMessage = appsError instanceof Error ? appsError.message : authzError;
  const retryScope = () => { if (appsError) retryApps(); else void refreshAuthz(); };
  const unknown = pending ? (
    <AuthzPendingPage />
  ) : failed ? (
    <AuthzErrorPage message={scopeErrorMessage} onRetry={retryScope} />
  ) : (
    <Navigate to={DEFAULT_HOME_PATH} replace />
  );


  // 目录未就绪/失败时，静态业务路由和权限门也不能抢先渲染。
  if (appsPending) return <AuthzPendingPage />;
  if (appsError) return <AuthzErrorPage message={scopeErrorMessage} onRetry={retryScope} />;
  return (
    <Routes location={location}>
      <Route path="login" element={<LoginRoute />} />
      <Route element={<RequireAuth><AppShell /></RequireAuth>}>
        <Route index element={unknown} />
        <Route path="profile" element={<ProfilePage />} />
        {Object.entries(LEGACY_PAGE_COMPONENTS).map(([path, component]) => (
          <Route key={path} path={path.slice(1)} element={pageElement(component)} />
        ))}
        {Object.entries(LEGACY_REDIRECTS).map(([path, target]) => (
          <Route key={path} path={path.slice(1)} element={<Navigate to={target} replace />} />
        ))}
        {menuRoutes.map(({ path, menu }) => {
          if (!isRegisteredComponent(menu.component)) {
            return <Route key={menu.id} path={path} element={<UnregisteredPage menu={menu} />} />;
          }
          return <Route key={menu.id} path={path} element={pageElement(menu.component!)} />;
        })}
        <Route path="*" element={unknown} />
      </Route>
      <Route path="*" element={<NotFoundPage />} />
    </Routes>
  );
}

export default function App() {
  return (
    <>
      <EmbedRouteReporter />
      <AppRoutes />
    </>
  );
}
