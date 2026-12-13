import { QueryClient } from "@tanstack/react-query";

/** 独立站与联邦各自持有 client；账号切换 / 401 时由 AuthProvider 清空。 */
export function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: { retry: 1, staleTime: 10_000, refetchOnWindowFocus: false },
      mutations: { retry: 0 },
    },
  });
}
