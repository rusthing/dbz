import type { SpecSort } from '../components/SpecTable';

/**
 * # 本地排序
 *
 * 走服务端 `_orderBy` 的列表用不上它；只在「一次全量拿到、前端自己分页/不翻页」
 * 的表格上用（画布侧栏、连接器总览这类），让列头三态排序真的生效，而不是只翻箭头。
 *
 * 比较规则：空值永远沉底；数字按数值比；其余按本地化字符串比。
 */
export function sortRows<T>(rows: T[], sort: SpecSort | null): T[] {
  if (!sort) {
    return rows;
  }
  const { field, dir } = sort;
  const sign = dir === 'asc' ? 1 : -1;
  return [...rows].sort((a, b) => {
    const left = (a as Record<string, unknown>)[field];
    const right = (b as Record<string, unknown>)[field];
    if (left == null && right == null) {
      return 0;
    }
    if (left == null) {
      return 1;
    }
    if (right == null) {
      return -1;
    }
    if (typeof left === 'number' && typeof right === 'number') {
      return (left - right) * sign;
    }
    return String(left).localeCompare(String(right), 'zh-CN', { numeric: true }) * sign;
  });
}