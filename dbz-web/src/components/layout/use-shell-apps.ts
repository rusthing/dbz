import { useEffect, useMemo } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { listActiveAppOptions } from "@/lib/adm-api";
import { appConfig } from "@/app.config";

export const SHELL_APPS_QUERY_KEY = ["/adm/app", "directory"] as const;

/** 当前用户可见的应用目录；不是 `/app/list` 管理 CRUD，不依赖应用管理权限。 */
export function useShellApps(enabled = true) {
  const queryClient = useQueryClient();
  useEffect(() => {
    const invalidate = () => {
      void queryClient.invalidateQueries({ queryKey: SHELL_APPS_QUERY_KEY });
    };
    window.addEventListener("adm:app-directory-changed", invalidate);
    return () => window.removeEventListener("adm:app-directory-changed", invalidate);
  }, [queryClient]);
  return useQuery({
    queryKey: SHELL_APPS_QUERY_KEY,
    queryFn: listActiveAppOptions,
    staleTime: 5 * 60_000,
    retry: 0,
    enabled,
  });
}

interface AppMenuLike {
  id: string;
  appId: string;
}

export interface ScopedAppMenus<T extends AppMenuLike> {
  /** 本应用普通菜单；绝不包含其他应用的普通菜单。 */
  menus: T[];
  /** 侧栏/命令面板使用的菜单；当前与普通路由菜单一致。 */
  navigationMenus: T[];
  /** 动态菜单还在等待目录；此时不能把空集合当成 404/无菜单。 */
  pending: boolean;
  /** 目录请求失败；调用方显示错误与重试，不能回退全量菜单。 */
  error: Error | null;
  retry: () => void;
}

/**
 * 路由、侧栏、命令面板与联邦标题共用的本应用菜单作用域。
 *
 * - ephemeral 菜单的 appId 是本端 code，不依赖目录；
 * - 动态菜单必须按目录中的 selfApp.id 收敛；
 * - 目录失败时 fail closed：普通菜单为空并返回 error，绝不使用全量菜单；
 * - 成功但目录没有本端（例如只剩跨壳引用）不是错误，本端普通菜单为空。
 */
export function useScopedAppMenus<T extends AppMenuLike>(
  menus: T[] | undefined,
  ephemeral = false,
): ScopedAppMenus<T> {
  const list = menus ?? [];
  const ephemeralLocal = ephemeral && list.every((menu) => menu.appId === appConfig.code);
  // 纯本端 ephemeral 不查目录；混入他端行时仍需目录来收敛，不能永久停用查询。
  const appsQuery = useShellApps(Boolean(list.length) && !ephemeralLocal);
  const selfAppId = appsQuery.data?.find((app) => app.code === appConfig.code)?.id;
  const value = useMemo(() => {
    if (ephemeralLocal) {
      return { menus: list, navigationMenus: list, pending: false, error: null };
    }
    const local = selfAppId ? list.filter((menu) => menu.appId === selfAppId) : [];
    return {
      menus: local,
      navigationMenus: local,
      pending: Boolean(list.length) && appsQuery.isPending,
      // 已有成功目录缓存时，后台刷新失败不阻断；从未拿到目录才 fail closed。
      error: appsQuery.data ? null : appsQuery.error ?? null,
    };
  }, [menus, ephemeral, selfAppId, appsQuery.isPending, appsQuery.error]);

  return {
    ...value,
    retry: () => {
      void appsQuery.refetch();
    },
  };
}
