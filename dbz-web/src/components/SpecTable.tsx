/**
 * 统一原生表格：保留 dbz 领域页使用的 SpecTable API，视觉与基础控件来自 kit。
 * 提供序号、吸顶表头、满高滚动、三态排序、列宽/显隐/密度/全屏、分页与选择行。
 */
import {
  createContext, useCallback, useContext, useEffect, useLayoutEffect, useMemo,
  useRef, useState, type ReactNode,
} from "react";
import { ChevronDown, ChevronUp, Columns3, Maximize2, RefreshCw, X } from "lucide-react";
import { Button, Checkbox, EmptyState, Pagination, Spinner } from "@/components/ui/primitives";
import { cn } from "@/lib/utils";
import type { ColumnType, ColumnsType, TablePagination, TableProps } from "./table-types";

export type SpecColumn<T> = ColumnType<T>;
export interface SpecSort { field: string; dir: "asc" | "desc" }
export type SpecTool = "refresh" | "columns" | "density" | "fullscreen";

const SEQ = "__seq";
const MIN_W = 72;
const MAX_W = 720;
const DENSITY_KEY = "spec.table.density";

function readJson<T>(key: string, fallback: T): T {
  try { const raw = localStorage.getItem(key); return raw ? JSON.parse(raw) as T : fallback; } catch { return fallback; }
}
function writeJson(key: string, value: unknown) { try { localStorage.setItem(key, JSON.stringify(value)); } catch { /* ignore */ } }
function dataValue<T>(record: T, index?: keyof T | string | Array<string | number>) {
  if (index == null) return undefined;
  const path = Array.isArray(index) ? index : String(index).split(".");
  return path.reduce<unknown>((value, key) => value == null ? undefined : (value as any)[key], record);
}
function columnKey<T>(column: ColumnType<T>, index: number) {
  return String(column.key ?? (column.dataIndex != null ? (Array.isArray(column.dataIndex) ? column.dataIndex.join(".") : column.dataIndex) : `col-${index}`));
}
export function toSnake(field: string) { return field.replace(/[A-Z]/g, (c) => `_${c.toLowerCase()}`); }

interface SpecTableProps<T> extends Omit<TableProps<T>, "columns"> {
  pageKey?: string;
  columns: ColumnsType<T>;
  sortable?: boolean;
  seq?: boolean;
  fill?: boolean;
  onReload?: () => void;
  toolbarLeft?: ReactNode;
  tools?: SpecTool[];
  sort?: SpecSort | null;
  onSortChange?: (sort: SpecSort | null) => void;
  sortFields?: Record<string, string>;
  minWidth?: number;
}

const ResizeContext = createContext<{ begin: (index: number, x: number, width: number) => void } | null>(null);

function Th({ children, className, style, ...props }: React.ThHTMLAttributes<HTMLTableCellElement>) {
  const ctx = useContext(ResizeContext);
  const ref = useRef<HTMLTableCellElement>(null);
  return (
    <th ref={ref} className={cn("relative whitespace-nowrap border-b border-line bg-sunken px-2.5 py-2 text-left text-[11.5px] font-semibold text-ink-soft", className)} style={style} {...props}>
      {children}
      {ctx && (
        <span
          role="separator" aria-orientation="vertical" aria-label="调整列宽" title="拖拽调整列宽，双击恢复"
          className="absolute inset-y-0 right-0 w-2 cursor-col-resize touch-none"
          onPointerDown={(event) => {
            event.preventDefault(); event.stopPropagation();
            const row = ref.current?.parentElement;
            const index = row ? Array.prototype.indexOf.call(row.children, ref.current) : -1;
            if (index >= 0) ctx.begin(index, event.clientX, ref.current?.getBoundingClientRect().width ?? 0);
          }}
          onDoubleClick={(event) => {
            event.preventDefault(); event.stopPropagation();
            const row = ref.current?.parentElement;
            const index = row ? Array.prototype.indexOf.call(row.children, ref.current) : -1;
            if (index >= 0) ctx.begin(index, Number.NaN, Number.NaN);
          }}
        />
      )}
    </th>
  );
}

export function SpecTable<T extends object>({
  pageKey = "dbz-table", columns, sortable = true, seq = true, fill = true,
  onReload, toolbarLeft, tools = ["refresh", "columns", "density", "fullscreen"],
  sort = null, onSortChange, sortFields, minWidth = 960, pagination, loading,
  dataSource = [], rowKey, rowSelection, expandable, onRow, rowClassName, locale,
  style, className,
}: SpecTableProps<T>) {
  const wrapRef = useRef<HTMLDivElement>(null);
  const [bodyHeight, setBodyHeight] = useState<number>();
  const [density, setDensity] = useState<"compact" | "normal" | "loose">(() => readJson(DENSITY_KEY, "compact"));
  const [fullscreen, setFullscreen] = useState(false);
  const [widths, setWidths] = useState<Record<number, number>>(() => readJson(`spec.table.widths.${pageKey}`, {}));
  const [hidden, setHidden] = useState<string[]>(() => readJson(`spec.table.hidden.${pageKey}`, []));
  const [expanded, setExpanded] = useState<Set<number>>(new Set());
  const [columnMenu, setColumnMenu] = useState(false);
  const drag = useRef<{ index: number; x: number; width: number } | null>(null);
  const frame = useRef<number | null>(null);
  const columnTriggerRef = useRef<HTMLButtonElement>(null);
  const columnPanelRef = useRef<HTMLDivElement>(null);
  const columnPanelId = `${pageKey}-columns`;

  useEffect(() => {
    if (!columnMenu) return;
    const timer = window.setTimeout(() => columnPanelRef.current?.focus({ preventScroll: true }), 0);
    const onPointerDown = (event: MouseEvent) => {
      const target = event.target as Node | null;
      if (columnPanelRef.current?.contains(target) || columnTriggerRef.current?.contains(target)) return;
      setColumnMenu(false);
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      event.preventDefault();
      event.stopPropagation();
      setColumnMenu(false);
      columnTriggerRef.current?.focus({ preventScroll: true });
    };
    document.addEventListener("mousedown", onPointerDown);
    document.addEventListener("keydown", onKeyDown, true);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener("mousedown", onPointerDown);
      document.removeEventListener("keydown", onKeyDown, true);
    };
  }, [columnMenu]);

  const begin = useCallback((index: number, x: number, width: number) => {
    if (Number.isNaN(x)) {
      setWidths((prev) => { const next = { ...prev }; delete next[index]; writeJson(`spec.table.widths.${pageKey}`, next); return next; });
      return;
    }
    drag.current = { index, x, width };
  }, [pageKey]);

  useEffect(() => {
    const move = (event: PointerEvent) => {
      const current = drag.current;
      if (!current || frame.current != null) return;
      frame.current = requestAnimationFrame(() => {
        frame.current = null;
        const width = Math.min(MAX_W, Math.max(MIN_W, Math.round(current.width + event.clientX - current.x)));
        setWidths((prev) => ({ ...prev, [current.index]: width }));
      });
    };
    const up = () => { drag.current = null; setWidths((prev) => { writeJson(`spec.table.widths.${pageKey}`, prev); return prev; }); };
    window.addEventListener("pointermove", move); window.addEventListener("pointerup", up);
    return () => { window.removeEventListener("pointermove", move); window.removeEventListener("pointerup", up); if (frame.current) cancelAnimationFrame(frame.current); };
  }, [pageKey]);

  useLayoutEffect(() => {
    if (!fill) return;
    const el = wrapRef.current;
    if (!el) return;
    const measure = () => {
      const toolbar = el.querySelector<HTMLElement>("[data-spec-toolbar]");
      const pager = el.querySelector<HTMLElement>("[data-spec-pager]");
      const height = el.clientHeight - (toolbar?.offsetHeight ?? 0) - 38 - (pager?.offsetHeight ?? 0) - 8;
      setBodyHeight(Math.max(120, height));
    };
    measure();
    const observer = new ResizeObserver(measure); observer.observe(el);
    return () => observer.disconnect();
  }, [fill, fullscreen, density]);

  const hasSeq = seq;
  const selectOffset = rowSelection ? 1 : 0;
  const expandOffset = expandable ? 1 : 0;
  const merged = useMemo(() => {
    const result: Array<ColumnType<T> & { field?: string; sourceIndex: number; seq?: boolean }> = [];
    if (hasSeq) result.push({ title: "序号", key: SEQ, width: 56, fixed: "left", align: "right", seq: true, sourceIndex: -1 });
    columns.forEach((column, sourceIndex) => {
      const field = column.dataIndex == null || column.sortable === false || !sortable ? undefined : sortFields?.[String(column.dataIndex)] ?? toSnake(String(column.dataIndex));
      result.push({ ...column, width: widths[sourceIndex + 1 + selectOffset + expandOffset] ?? column.width, field, sourceIndex });
    });
    return result;
  }, [columns, widths, sortable, sortFields, hasSeq, selectOffset, expandOffset]);

  const visible = merged.filter((column, index) => column.seq || !hidden.includes(columnKey(column, index)));
  const pager: TablePagination | null = pagination === false ? null : pagination ?? {};
  const [localPage, setLocalPage] = useState(1);
  const serverPaged = Boolean(pager?.onChange && pager.total != null);
  const page = pager?.current ?? localPage;
  const pageSize = pager?.pageSize ?? 50;
  const total = Number(pager?.total ?? dataSource.length);
  const visibleRows = useMemo(
    () => serverPaged || !pager ? dataSource : dataSource.slice((page - 1) * pageSize, page * pageSize),
    [dataSource, serverPaged, pager, page, pageSize],
  );
  const selectedKeys = rowSelection?.selectedRowKeys ?? [];
  const allSelectable = dataSource.filter((row) => !rowSelection?.getCheckboxProps?.(row).disabled);
  const allChecked = allSelectable.length > 0 && allSelectable.every((row) => selectedKeys.includes(String((row as any).id)));

  const getKey = (row: T, index: number): string => String(typeof rowKey === "function" ? rowKey(row) : rowKey ? (row as any)[rowKey] : (row as any).id ?? index);
  const toggleAll = () => {
    if (!rowSelection) return;
    if (allChecked) rowSelection.onChange?.([], []);
    else {
      const keys = [...new Set([...selectedKeys, ...allSelectable.map((row) => getKey(row, dataSource.indexOf(row)))])];
      rowSelection.onChange?.(keys, dataSource.filter((row) => keys.includes(getKey(row, dataSource.indexOf(row)))));
    }
  };

  const setPage = (next: number, size = pageSize) => {
    if (pager?.onChange) pager.onChange(next, size);
    else { setLocalPage(next); if (size !== pageSize) setLocalPage(1); }
  };
  const cellPadding = density === "loose" ? "px-3 py-3" : density === "normal" ? "px-2.5 py-2" : "px-2 py-1.5";

  return (
    <div
      ref={wrapRef} data-spec-table={pageKey} data-fill={fill} style={style}
      className={cn("flex min-h-0 flex-col", fill && "min-h-0 flex-1", fullscreen && "fixed inset-0 z-[70] bg-surface p-4", className)}
    >
      <div data-spec-toolbar className="flex shrink-0 items-center gap-2 pb-2">
        {toolbarLeft}
        <div className="ml-auto flex items-center gap-1">
          {onReload && tools.includes("refresh") && <Button size="xs" variant="ghost" aria-label="刷新数据" title="刷新数据" icon={<RefreshCw size={13} />} onClick={onReload} />}
          {tools.includes("columns") && (
            <div className="relative">
              <button
                ref={columnTriggerRef} type="button" aria-label="列设置" aria-haspopup="dialog"
                aria-expanded={columnMenu} aria-controls={columnPanelId}
                className="inline-flex h-7 cursor-pointer select-none items-center size-7 justify-center rounded-md border border-transparent text-ink-soft transition-colors hover:bg-sunken"
                onClick={() => setColumnMenu((v) => !v)}
              title="列设置"
              ><Columns3 size={14} /></button>
              {columnMenu && (
                <div
                  ref={columnPanelRef} id={columnPanelId} role="dialog" aria-label="列设置" tabIndex={-1}
                  className="absolute right-0 top-8 z-30 max-h-80 w-48 overflow-y-auto rounded-lg border border-line bg-surface p-2 shadow-float outline-none"
                >
                  {columns.map((column, index) => {
                    const key = columnKey(column, index + 1 + selectOffset + expandOffset);
                    return <label key={key} className="flex items-center gap-2 rounded px-1 py-1.5 text-[12px] text-ink-soft hover:bg-sunken"><Checkbox checked={!hidden.includes(key)} onChange={(checked) => setHidden((prev) => { const next = checked ? prev.filter((x) => x !== key) : [...prev, key]; writeJson(`spec.table.hidden.${pageKey}`, next); return next; })} />{typeof column.title === "string" ? column.title : key}</label>;
                  })}
                </div>
              )}
            </div>
          )}
          {tools.includes("density") && (
            <select aria-label="表格密度" value={density} onChange={(event) => { const next = event.target.value as typeof density; setDensity(next); writeJson(DENSITY_KEY, next); }} className="h-7 rounded-md border border-line bg-surface px-1 text-[11px] text-muted">
              <option value="compact">紧凑</option><option value="normal">中等</option><option value="loose">宽松</option>
            </select>
          )}
          {tools.includes("fullscreen") && <Button size="xs" variant="ghost" aria-label={fullscreen ? "退出全屏" : "全屏"} title={fullscreen ? "退出全屏" : "全屏"} icon={fullscreen ? <X size={13} /> : <Maximize2 size={13} />} onClick={() => setFullscreen((v) => !v)} />}
        </div>
      </div>

      <div className={cn("min-h-0 flex-1 overflow-auto rounded-lg border border-line bg-surface", !fill && "max-h-[70vh]")} style={fill && bodyHeight ? { height: bodyHeight, flex: "none" } : undefined}>
        <ResizeContext.Provider value={{ begin }}>
          <table className="w-full border-separate border-spacing-0 text-[12.5px]" style={{ minWidth }}>
            <thead className="sticky top-0 z-20">
              <tr>
                {rowSelection && <Th className="w-10 text-center"><Checkbox checked={allChecked} onChange={toggleAll} /></Th>}
                {expandable && <Th className="w-10" />}
                {visible.map((column, index) => {
                  const active = sort && (column as any).field === sort.field;
                  const ariaSort = active ? sort.dir === "asc" ? "ascending" : "descending" : "none";
                  return (
                    <Th
                      key={columnKey(column, index)} aria-sort={ariaSort}
                      className={cn(column.align === "right" && "text-right", column.align === "center" && "text-center", column.className)}
                      style={{ width: column.width, minWidth: column.width }}
                      onClick={(event) => {
                        if (!(column as any).field || !onSortChange || (event.target as HTMLElement).closest("[role=separator]")) return;
                        const field = (column as any).field as string;
                        if (!active) onSortChange({ field, dir: "asc" });
                        else if (sort?.dir === "asc") onSortChange({ field, dir: "desc" });
                        else onSortChange(null);
                      }}
                    >
                      <span className="inline-flex max-w-full items-center gap-1">
                        <span className="truncate">{column.title}</span>
                        {(column as any).field && onSortChange && <span className="inline-flex shrink-0 flex-col text-muted">{active && sort?.dir === "asc" ? <ChevronUp size={10} /> : <ChevronDown size={10} className={active ? "text-accent" : "opacity-35"} />}</span>}
                      </span>
                    </Th>
                  );
                })}
              </tr>
            </thead>
            <tbody>
              {loading && <tr><td colSpan={visible.length + selectOffset + expandOffset}><Spinner /></td></tr>}
              {!loading && visibleRows.length === 0 && <tr><td colSpan={visible.length + selectOffset + expandOffset}><EmptyState title={typeof locale?.emptyText === "string" ? locale.emptyText : "暂无数据"} /></td></tr>}
              {!loading && visibleRows.map((record, rowIndex) => {
                const key = getKey(record, rowIndex);
                const disabled = rowSelection?.getCheckboxProps?.(record).disabled;
                const canExpand = expandable?.rowExpandable?.(record) ?? false;
                const isExpanded = expanded.has(rowIndex);
                return (
                  <FragmentRows key={key} expanded={isExpanded} canExpand={canExpand} detail={expandable?.expandedRowRender?.(record, rowIndex)} colSpan={visible.length + selectOffset + expandOffset}>
                    <tr
                      className={cn("dbz-table-row group transition-colors hover:bg-row-hover", rowClassName?.(record, rowIndex))}
                      onClick={(event) => onRow?.(record, rowIndex).onClick?.(event)}
                      {...Object.fromEntries(Object.entries(onRow?.(record, rowIndex) ?? {}).filter(([key]) => key.startsWith("data-") || key.startsWith("aria-")))}
                    >
                      {rowSelection && <td className={cn(cellPadding, "border-b border-line text-center")} onClick={(e) => e.stopPropagation()}><Checkbox checked={selectedKeys.includes(key)} disabled={disabled} onChange={(checked) => { const next = checked ? [...selectedKeys, key] : selectedKeys.filter((x) => x !== key); rowSelection.onChange?.(next, dataSource.filter((row, i) => next.includes(getKey(row, i)))); }} /></td>}
                      {expandable && <td className={cn(cellPadding, "border-b border-line text-center")}>{canExpand && <button type="button" aria-label={isExpanded ? "收起详情" : "展开详情"} onClick={(e) => { e.stopPropagation(); setExpanded((prev) => { const next = new Set(prev); if (next.has(rowIndex)) next.delete(rowIndex); else next.add(rowIndex); return next; }); }}>{isExpanded ? <ChevronUp size={14} /> : <ChevronDown size={14} />}</button>}</td>}
                      {visible.map((column, colIndex) => {
                        const raw = dataValue(record, column.dataIndex);
                        const content = column.seq ? rowIndex + 1 : column.render ? column.render(raw, record, rowIndex) : raw == null || raw === "" ? "—" : String(raw);
                        return (
                          <td
                            key={columnKey(column, colIndex)}
                            className={cn(cellPadding, "border-b border-line text-ink-soft", column.align === "right" && "text-right", column.align === "center" && "text-center", column.ellipsis && "max-w-0 truncate", column.className)}
                            title={column.ellipsis && raw != null ? String(raw) : undefined}
                          >{content}</td>
                        );
                      })}
                    </tr>
                  </FragmentRows>
                );
              })}
            </tbody>
          </table>
        </ResizeContext.Provider>
      </div>
      {!pager && (
        <div className="flex shrink-0 items-center border-t border-line px-3 py-2 text-[12px] text-muted">
          <span>共 {total} 条</span>
        </div>
      )}
      {pager && (
        <div data-spec-pager className="shrink-0">
          <Pagination
            page={page} size={pageSize} total={total}
            onChange={(next) => setPage(next)}
            onSizeChange={pager.showSizeChanger ? (size) => setPage(1, size) : undefined}
          />
        </div>
      )}
    </div>
  );
}

function FragmentRows({ children, expanded, canExpand, detail, colSpan }: { children: ReactNode; expanded: boolean; canExpand: boolean; detail: ReactNode; colSpan: number }) {
  return <>{children}{expanded && canExpand && <tr className="bg-sunken/60"><td colSpan={colSpan} className="p-3">{detail}</td></tr>}</>;
}

export default SpecTable;
