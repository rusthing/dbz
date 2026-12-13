import { useQuery } from "@tanstack/react-query";
import { listActiveAppOptions } from "@/lib/adm-api";

/**
 * 应用外壳的分组信息。
 *
 * queryKey 与各端资源选项约定保持一致：`["/adm/app", "options"]`。
 * 管理页若也使用同一 key，React Query 会复用同一份 `/adm/app/list` 数据；
 * 写操作后按 `["/adm/app"]` 前缀失效即可同时刷新侧栏和表单选项。
 */
export function useShellApps(enabled = true) {
  return useQuery({
    queryKey: ["/adm/app", "options"],
    queryFn: listActiveAppOptions,
    staleTime: 5 * 60_000,
    retry: 0,
    enabled,
  });
}
