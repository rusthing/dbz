/**
 * 分页查询的兼容状态层：底层改为 React Query，页面仍使用
 * data/loading/error/search/reload/setPageNum/setPageSize。
 */
import { useCallback, useEffect, useRef, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import type { PageRx } from '../api/types';
import { ApiError, type QueryParams } from '../api/client';

export interface PagedQueryState<T> {
  data: PageRx<T>;
  loading: boolean;
  error: ApiError | null;
  filters: QueryParams;
  pageNum: number;
  pageSize: number;
  search: (filters: QueryParams) => void;
  reload: () => void;
  setPageNum: (pageNum: number) => void;
  setPageSize: (pageSize: number) => void;
}

export function toApiError(error: unknown): ApiError {
  if (error instanceof ApiError) return error;
  return new ApiError(error instanceof Error ? error.message : String(error));
}

const EMPTY = { pageNum: 1, total: 0, list: [] };

export function usePagedQuery<T>(
  fetchPage: (params: QueryParams) => Promise<PageRx<T>>,
  defaultFilters: QueryParams = {},
  defaultPageSize = 10,
  queryKey = 'dbz-page',
  initialPageNum = 1,
  enabled = true,
  keepPrevious = true,
): PagedQueryState<T> {
  const [filters, setFilters] = useState<QueryParams>(defaultFilters);
  const [pageNum, setPageNum] = useState(initialPageNum);
  const [pageSize, setPageSize] = useState(defaultPageSize);
  const [nonce, setNonce] = useState(0);
  const fetchRef = useRef(fetchPage);
  fetchRef.current = fetchPage;

  const query = useQuery<PageRx<T>, ApiError>({
    queryKey: [queryKey, 'page', filters, pageNum, pageSize, nonce],
    queryFn: () => fetchRef.current({ ...filters, _page: pageNum, _size: pageSize }),
    enabled,
    placeholderData: keepPrevious ? (previous) => previous : undefined,
  });

  // 禁用查询、旧服务或缺字段的异常响应都不能让调用方读到 undefined.list。
  const data: PageRx<T> = query.data && Array.isArray(query.data.list)
    ? query.data
    : (EMPTY as PageRx<T>);
  useEffect(() => {
    if (data.list.length === 0 && pageNum > 1) {
      const total = Number(data.total) || 0;
      const lastPage = Math.max(1, Math.ceil(total / pageSize));
      setPageNum(total > 0 ? Math.min(pageNum - 1, lastPage) : 1);
    }
  }, [data, pageNum, pageSize]);

  const search = useCallback((next: QueryParams) => {
    setFilters(next);
    setPageNum(1);
    setNonce((value) => value + 1);
  }, []);
  const reload = useCallback(() => setNonce((value) => value + 1), []);
  const changePageSize = useCallback((next: number) => {
    setPageSize(next);
    setPageNum(1);
  }, []);

  return {
    data,
    loading: query.isFetching,
    error: query.error ? toApiError(query.error) : null,
    filters,
    pageNum,
    pageSize,
    search,
    reload,
    setPageNum,
    setPageSize: changePageSize,
  };
}
