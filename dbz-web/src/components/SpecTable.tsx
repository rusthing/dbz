/**
 * # SpecTable —— 列表表格统一规范（antd 版）
 *
 * 《前端表格统一规范》在 antd 技术栈上的落地封装。业务页面只保留自己的列定义，
 * 下面这些规范项由本组件统一提供，不再各页各写一套：
 *
 * - 序号列：自动注入第一列（56px，左固定），分页时按页码连续编号；
 * - 表头吸顶：`fill` 模式下表体独立滚动、表头常驻，非 fill 模式退回 `sticky`；
 * - 满高：卡片吃掉剩余高度，高度由 ResizeObserver 实测，不写死 `scroll.y`；
 * - 三态排序：升序 → 降序 → 取消，未激活常显淡箭头；
 * - 工具四件套：刷新 / 列设置 / 密度 / 全屏，固定右上角；
 * - 列宽拖拽：表头右缘 8px 手柄，72–720px，双击复位，按 `pageKey` 存本地；
 * - 列名左对齐：CSS 统一，数字列由列定义自己写 `align: 'right'`。
 *
 * 高度约定：页面容器到卡片这一层必须是 `display:flex; flex-direction:column; min-height:0`，
 * 本组件才能拿到真实剩余高度。用法见 `pages/*.tsx`。
 */
import {
  Button,
  Dropdown,
  Empty,
  Table,
  Tooltip,
  type TableProps,
} from "antd";
import type { ColumnsType, ColumnType } from "antd/es/table";
import {
  createContext,
  useCallback,
  useContext,
  useEffect,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
  type ReactNode,
} from "react";

const SEQ_WIDTH = 56;
const COLUMN_WIDTH_MIN = 72;
const COLUMN_WIDTH_MAX = 720;

type Density = "small" | "middle" | "default";

const DENSITY_KEY = "spec.table.density";

function readDensity(): Density {
  try {
    const raw = typeof window === "undefined" ? null : window.localStorage.getItem(DENSITY_KEY);
    return raw === "small" || raw === "middle" || raw === "default" ? raw : "small";
  } catch {
    return "small";
  }
}

function readJson<T>(key: string, fallback: T): T {
  try {
    const raw = typeof window === "undefined" ? null : window.localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : fallback;
  } catch {
    return fallback;
  }
}

function writeJson(key: string, value: unknown) {
  try {
    if (typeof window !== "undefined") window.localStorage.setItem(key, JSON.stringify(value));
  } catch {
    // 本地偏好写不进去不影响使用
  }
}

function clampWidth(width: number): number {
  return Math.min(COLUMN_WIDTH_MAX, Math.max(COLUMN_WIDTH_MIN, Math.round(width)));
}

function columnKey<T>(column: ColumnType<T>, index: number): string {
  if (column.key != null) return String(column.key);
  if (column.dataIndex != null) {
    return Array.isArray(column.dataIndex) ? column.dataIndex.join(".") : String(column.dataIndex);
  }
  return `col-${index}`;
}

/** 列头排序箭头：上下三角常显淡态，激活方向满色（规范 §1.4：列名靠左、图标靠右） */
function SortIcon({ state }: { state: "asc" | "desc" | null }) {
  const on = (dir: "asc" | "desc") => (state === dir ? 1 : 0.28);
  return (
    <span
      aria-hidden
      style={{ display: "inline-flex", flexDirection: "column", gap: 1, lineHeight: 0, flexShrink: 0 }}
    >
      <svg width="8" height="5" viewBox="0 0 8 5">
        <path d="M4 0 8 5H0z" fill="currentColor" opacity={on("asc")} />
      </svg>
      <svg width="8" height="5" viewBox="0 0 8 5">
        <path d="M4 5 0 0h8z" fill="currentColor" opacity={on("desc")} />
      </svg>
    </span>
  );
}

/** 拖动中的表头手柄需要拿到列信息，用 context 传给自定义 th */
const ResizeContext = createContext<{
  begin: (index: number, startX: number, startWidth: number) => void;
} | null>(null);

function ResizableTh(props: React.ThHTMLAttributes<HTMLTableCellElement>) {
  const ctx = useContext(ResizeContext);
  const thRef = useRef<HTMLTableCellElement | null>(null);
  // antd 不会把 column 对象传给 header.cell，按表头单元格下标定位列（与列定义顺序一致）
  const indexOf = () => {
    const th = thRef.current;
    const row = th?.parentElement;
    if (!th || !row) return -1;
    return Array.prototype.indexOf.call(row.children, th) as number;
  };
  const { children, ...rest } = props;
  const resizable = ctx != null;

  // 固定列的 th 由 antd 的 `.ant-table-cell-fix-*` 给 sticky，不能覆盖成 relative，否则横向滚动时表头会跟着走
  const pinned = String(rest.className ?? "").includes("ant-table-cell-fix-");
  const position = pinned ? rest.style?.position : ("relative" as const);
  return (
    <th {...rest} ref={thRef} style={{ ...rest.style, position }}>
      {children}
      {resizable && (
        <span
          role="separator"
          aria-orientation="vertical"
          aria-label="调整列宽"
          title="拖拽调整列宽，双击恢复"
          style={{
            position: "absolute",
            top: 0,
            right: 0,
            height: "100%",
            width: 8,
            cursor: "col-resize",
            userSelect: "none",
            touchAction: "none",
          }}
          onPointerDown={(event) => {
            event.preventDefault();
            event.stopPropagation();
            const index = indexOf();
            if (index < 0) return;
            const startWidth = thRef.current?.getBoundingClientRect().width ?? 0;
            ctx?.begin(index, event.clientX, startWidth);
          }}
          onDoubleClick={(event) => {
            event.preventDefault();
            event.stopPropagation();
            const index = indexOf();
            if (index >= 0) ctx?.begin(index, Number.NaN, Number.NaN);
          }}
        />
      )}
    </th>
  );
}

/** 列的自定义项：`sortable: false` 表示该列虽然像数据列，但后端不支持排序 */
export type SpecColumn<T> = ColumnType<T> & { sortable?: boolean };

/** dataIndex → 数据库列名：robotech 后端 `_orderBy` 用 snake_case，前端字段是直接 camel 化 */
export function toSnake(field: string): string {
  return field.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`);
}

/** 右上角工具项 */
export type SpecTool = "refresh" | "columns" | "density" | "fullscreen";

export interface SpecSort {
  field: string;
  dir: "asc" | "desc";
}

export interface SpecTableProps<T> extends Omit<TableProps<T>, "size" | "columns" | "scroll" | "sticky"> {
  /** 本地偏好 key：列宽、列显隐按页面分开存 */
  pageKey: string;
  columns: SpecColumn<T>[];
  /** 是否默认给所有数据列开启服务端排序，默认 true；可用列的 `sortable: false` 逐个关掉 */
  sortable?: boolean;
  /** 是否要序号列，默认 true */
  seq?: boolean;
  /** 是否吃掉剩余高度（列表页），默认 true；抽屉里的子表传 false */
  fill?: boolean;
  /** 刷新按钮回调；不传则不显示刷新 */
  onReload?: () => void;
  /** 工具条左侧附加内容 */
  toolbarLeft?: ReactNode;
  /** 右上角工具项，默认四件套；抽屉/摘要表可以只留刷新 */
  tools?: SpecTool[];
  /** 当前排序态（受控） */
  sort?: SpecSort | null;
  /** 点击表头后的三态变化：升序 → 降序 → null */
  onSortChange?: (next: SpecSort | null) => void;
  /** dataIndex → 服务端 `_orderBy` 字段名；不传则按 dataIndex 自动转 snake_case */
  sortFields?: Record<string, string>;
  /** 表格最小宽度，默认 960 */
  minWidth?: number;
}

/**
 * 列表表格：序号 + 吸顶 + 满高 + 三态排序 + 工具四件套 + 列宽拖拽。
 */
export function SpecTable<T extends object>({
  pageKey,
  columns,
  sortable = true,
  seq = true,
  fill = true,
  onReload,
  toolbarLeft,
  tools = ["refresh", "columns", "density", "fullscreen"],
  sort = null,
  onSortChange,
  sortFields,
  minWidth = 960,
  pagination,
  loading,
  dataSource,
  ...rest
}: SpecTableProps<T>) {
  const wrapRef = useRef<HTMLDivElement | null>(null);
  const [bodyHeight, setBodyHeight] = useState<number | undefined>(undefined);
  const [density, setDensity] = useState<Density>(readDensity);
  const [fullscreen, setFullscreen] = useState(false);
  const [widths, setWidths] = useState<Record<number, number>>(() =>
    readJson<Record<number, number>>(`spec.table.widths.${pageKey}`, {}),
  );
  const [hidden, setHidden] = useState<string[]>(() =>
    readJson<string[]>(`spec.table.hidden.${pageKey}`, []),
  );

  // 拖拽用 rAF 节流：逐像素 setState 会让 20 行的表格每次重建列定义
  const dragRef = useRef<{ key: number; startX: number; startWidth: number } | null>(null);
  const frameRef = useRef<number | null>(null);

  const begin = useCallback((key: number, startX: number, startWidth: number) => {
    if (Number.isNaN(startX)) {
      // 双击复位
      setWidths((prev) => {
        const next = { ...prev };
        delete next[key];
        writeJson(`spec.table.widths.${pageKey}`, next);
        return next;
      });
      return;
    }
    dragRef.current = { key, startX, startWidth };
  }, [pageKey]);

  useEffect(() => {
    const onMove = (event: PointerEvent) => {
      const drag = dragRef.current;
      if (!drag) return;
      if (frameRef.current != null) return;
      frameRef.current = window.requestAnimationFrame(() => {
        frameRef.current = null;
        const current = dragRef.current;
        if (!current) return;
        const width = clampWidth(current.startWidth + (event.clientX - current.startX));
        setWidths((prev) => (prev[current.key] === width ? prev : { ...prev, [current.key]: width }));
      });
    };
    const onUp = () => {
      const drag = dragRef.current;
      dragRef.current = null;
      if (!drag) return;
      setWidths((prev) => {
        writeJson(`spec.table.widths.${pageKey}`, prev);
        return prev;
      });
    };
    window.addEventListener("pointermove", onMove);
    window.addEventListener("pointerup", onUp);
    window.addEventListener("pointercancel", onUp);
    return () => {
      window.removeEventListener("pointermove", onMove);
      window.removeEventListener("pointerup", onUp);
      window.removeEventListener("pointercancel", onUp);
      if (frameRef.current != null) window.cancelAnimationFrame(frameRef.current);
    };
  }, [pageKey]);

  // 满高：容器高度 - 工具条 - 表头 - 分页，交给 antd 的 scroll.y
  useLayoutEffect(() => {
    if (!fill) return;
    const el = wrapRef.current;
    if (!el) return;
    const measure = () => {
      const toolbar = el.querySelector<HTMLElement>("[data-spec-toolbar]");
      const header = el.querySelector<HTMLElement>(".ant-table-thead");
      const pager = el.querySelector<HTMLElement>(".ant-pagination");
      const used = (toolbar?.offsetHeight ?? 0) + (header?.offsetHeight ?? 40) + (pager?.offsetHeight ?? 56);
      const available = el.clientHeight - used - 2;
      setBodyHeight(available > 120 ? available : 120);
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => observer.disconnect();
  }, [fill, density, fullscreen]);

  // 列宽写回列定义；排序按 sortFields 注入
  const mergedColumns = useMemo<ColumnsType<T>>(() => {
    const seqColumn: ColumnType<T> = {
      key: "__seq",
      title: "序号",
      width: SEQ_WIDTH,
      fixed: "left",
      align: "right",
      // 序号按当前页顺序 1..N（规范 §4.1）：跨页累加会和分页大小、筛选条件打架
    render: (_value, _row, index) => index + 1,
    };

    const mapped = columns.map((column, index) => {
      const width = widths[index] ?? column.width;
      const dataIndex = "dataIndex" in column ? column.dataIndex : undefined;
      // 可排序列：显式 sortFields 优先，否则按 dataIndex 推断 snake_case；操作/渲染列自己标 sortable:false
      const custom = column as SpecColumn<T>;
      const sortField =
        dataIndex == null || custom.sortable === false || !sortable
          ? undefined
          : (sortFields?.[String(dataIndex)] ?? toSnake(String(dataIndex)));
      const active = sort != null && sortField != null && sort.field === sortField;
      const next: ColumnType<T> = { ...column };
      if (width != null) next.width = width;
      if (sortField && onSortChange) {
        const state = active ? sort!.dir : null;
        const rawTitle = column.title;
        next.title = (
          <span style={{ display: "flex", alignItems: "center", gap: 6, width: "100%" }}>
            <span style={{ flex: 1, minWidth: 0, overflow: "hidden", textOverflow: "ellipsis" }}>
              {rawTitle as ReactNode}
            </span>
            <SortIcon state={state} />
          </span>
        );
        // 三态：未排序 → 升序 → 降序 → 未排序；点整格都能切（列宽手柄自己 stopPropagation）
        next.onHeaderCell = () => ({
          onClick: () => {
            if (state == null) onSortChange({ field: sortField, dir: "asc" });
            else if (state === "asc") onSortChange({ field: sortField, dir: "desc" });
            else onSortChange(null);
          },
          "aria-sort": state === "asc" ? "ascending" : state === "desc" ? "descending" : "none",
          style: { cursor: "pointer", userSelect: "none" as const },
        });
      }
      return next;
    });

    return seq ? [seqColumn, ...mapped] : mapped;
  }, [columns, widths, sort, sortFields, sortable, seq, pagination, onSortChange]);

  const visibleColumns = useMemo(
    () => mergedColumns.filter((column, index) => index === 0 && seq ? true : !hidden.includes(columnKey(column, index))),
    [mergedColumns, hidden, seq],
  );

  const handleChange: TableProps<T>["onChange"] = (nextPagination, filters, sorter, extra) => {
    rest.onChange?.(nextPagination, filters, sorter, extra);
  };

  const total = typeof pagination === "object" && pagination ? pagination.total : undefined;

  const columnMenu = {
    items: columns.map((column, index) => {
      const key = columnKey(column, index);
      return {
        key,
        label: typeof column.title === "string" ? column.title : key,
      };
    }),
    selectedKeys: columns
      .map((column, index) => columnKey(column, index))
      .filter((key) => !hidden.includes(key)),
    onClick: ({ key }: { key: string }) => {
      setHidden((prev) => {
        const next = prev.includes(key) ? prev.filter((item) => item !== key) : [...prev, key];
        writeJson(`spec.table.hidden.${pageKey}`, next);
        return next;
      });
    },
  };

  return (
    <div
      ref={wrapRef}
      data-spec-table={pageKey}
      data-fill={fill ? "true" : "false"}
      style={{
        display: "flex",
        flexDirection: "column",
        minHeight: 0,
        flex: fill ? 1 : undefined,
        // 表体高度由实测值决定：数据少也把表体撑到剩余空间，分页条贴底（规范 §1.7）
        ["--spec-body-h" as string]: bodyHeight != null ? `${bodyHeight}px` : undefined,
        ...(fullscreen
          ? { position: "fixed", inset: 0, zIndex: 1000, background: "var(--ant-color-bg-container, #fff)", padding: 16 }
          : {}),
      }}
    >
      <div
        data-spec-toolbar
        style={{ display: "flex", alignItems: "center", gap: 8, paddingBottom: 8, flexShrink: 0 }}
      >
        {toolbarLeft}
        <div style={{ marginLeft: "auto", display: "flex", alignItems: "center", gap: 4 }}>
          {total != null && <span style={{ fontSize: 12, opacity: 0.65 }}>共 {total} 条</span>}
          {onReload && tools.includes("refresh") && (
            <Tooltip title="刷新">
              <Button size="small" type="text" onClick={onReload} aria-label="刷新">
                刷新
              </Button>
            </Tooltip>
          )}
          {tools.includes("columns") && (
          <Dropdown menu={columnMenu} trigger={["click"]} placement="bottomRight">
            <Button size="small" type="text">列设置</Button>
          </Dropdown>
          )}
          {tools.includes("density") && (
          <Dropdown
            trigger={["click"]}
            placement="bottomRight"
            menu={{
              selectable: true,
              selectedKeys: [density],
              items: [
                { key: "default", label: "宽松" },
                { key: "middle", label: "中等" },
                { key: "small", label: "紧凑" },
              ],
              onClick: ({ key }) => {
                const next = key as Density;
                setDensity(next);
                writeJson(DENSITY_KEY, next);
              },
            }}
          >
            <Button size="small" type="text">密度</Button>
          </Dropdown>
          )}
          {tools.includes("fullscreen") && (
            <Button size="small" type="text" onClick={() => setFullscreen((prev) => !prev)} aria-label="全屏">
              {fullscreen ? "退出全屏" : "全屏"}
            </Button>
          )}
        </div>
      </div>

      <style>{`
        [data-spec-table][data-fill="true"] .ant-table-body { height: var(--spec-body-h); }
      `}</style>
      <ResizeContext.Provider value={{ begin }}>
        <Table<T>
          {...rest}
          rowKey={rest.rowKey ?? ("id" as keyof T & string)}
          loading={loading}
          dataSource={dataSource}
          pagination={pagination}
          size={density === "default" ? "large" : density}
          columns={visibleColumns}
          sticky={fill ? undefined : true}
          // 列宽可拖 + 横向固定列，必须 fixed layout，否则表头表体各算一套列宽会错位
          tableLayout="fixed"
          scroll={fill ? { x: minWidth, y: bodyHeight } : { x: minWidth }}
          onChange={handleChange}
          locale={rest.locale ?? { emptyText: <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="暂无数据" /> }}
          components={{
            header: {
              cell: ResizableTh as unknown as React.ComponentType<
                React.ThHTMLAttributes<HTMLTableCellElement>
              >,
            },
          }}
        />
      </ResizeContext.Provider>
    </div>
  );
}

export default SpecTable;