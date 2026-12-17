/** 全量列表/选项的 React Query 兼容层；保留 setData 供局部状态合并。 */
import { useCallback, useEffect, useRef, useState } from 'react';
import { useQuery, useQueryClient } from '@tanstack/react-query';
import type { ApiError } from '../api/client';
import { toApiError } from './usePagedQuery';

export interface AsyncState<T> {
  data: T;
  loading: boolean;
  error: ApiError | null;
  reload: () => void;
  setData: (updater: (previous: T) => T) => void;
}

export function useAsync<T>(fetcher: () => Promise<T>, deps: unknown[], initial: T, queryKey = 'dbz-async', keepPrevious = true): AsyncState<T> {
  const client = useQueryClient();
  const [nonce, setNonce] = useState(0);
  const query = useQuery<T, ApiError>({
    queryKey: [queryKey, ...deps, nonce],
    queryFn: fetcher,
    placeholderData: keepPrevious ? (previous) => previous : undefined,
  });
  const [local, setLocal] = useState<T | null>(null);
  const dataRef = useRef<T>(query.data ?? initial);
  useEffect(() => {
    if (query.data !== undefined) {
      dataRef.current = local ? { ...query.data, ...local } : query.data;
      setLocal(null);
    }
  }, [query.data]); // eslint-disable-line react-hooks/exhaustive-deps
  const setData = useCallback((updater: (previous: T) => T) => {
    setLocal((previous) => {
      const next = updater(previous ?? dataRef.current);
      dataRef.current = next;
      return next;
    });
  }, []);
  const reload = useCallback(() => {
    void client.invalidateQueries({ queryKey: [queryKey] });
    setNonce((value) => value + 1);
  }, [client, queryKey]);
  return {
    data: local ?? query.data ?? initial,
    loading: query.isFetching,
    error: query.error ? toApiError(query.error) : null,
    reload,
    setData,
  };
}
