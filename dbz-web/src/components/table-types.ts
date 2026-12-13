import type { CSSProperties, HTMLAttributes, ReactNode } from "react";

/** 领域表格仍使用的轻量列描述；由原生 SpecTable 渲染。 */
export interface ColumnType<T> {
  title: ReactNode;
  dataIndex?: keyof T | string | Array<string | number>;
  key?: string;
  width?: number | string;
  fixed?: "left" | "right" | boolean;
  align?: "left" | "right" | "center";
  ellipsis?: boolean | { showTitle?: boolean };
  className?: string;
  sortable?: boolean;
  render?: (value: any, record: T, index: number) => ReactNode;
  onHeaderCell?: () => Record<string, unknown>;
}

export type ColumnsType<T> = ColumnType<T>[];

export interface TablePagination {
  current?: number;
  pageSize?: number;
  total?: number;
  showSizeChanger?: boolean;
  showTotal?: (total: number, range: [number, number]) => ReactNode;
  onChange?: (page: number, pageSize: number) => void;
}

export interface TableRowSelection<T> {
  selectedRowKeys: Array<string | number>;
  onChange?: (keys: Array<string | number>, rows: T[]) => void;
  getCheckboxProps?: (record: T) => { disabled?: boolean };
}

export interface Expandable<T> {
  rowExpandable?: (record: T) => boolean;
  expandedRowRender?: (record: T, index: number) => ReactNode;
}

export interface TableProps<T> {
  columns: ColumnsType<T>;
  dataSource?: T[];
  rowKey?: string | ((record: T) => string);
  loading?: boolean;
  pagination?: false | TablePagination;
  rowSelection?: TableRowSelection<T>;
  expandable?: Expandable<T>;
  onRow?: (record: T, index: number) => HTMLAttributes<HTMLElement>;
  rowClassName?: (record: T, index: number) => string;
  locale?: { emptyText?: ReactNode };
  style?: CSSProperties;
  className?: string;
  onChange?: (...args: any[]) => void;
}
