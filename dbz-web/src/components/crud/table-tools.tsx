import { useEffect, useRef, useState } from "react";
import type { CSSProperties, ReactNode } from "react";
import { createPortal } from "react-dom";
import {
  Columns3,
  GripVertical,
  Maximize2,
  Minimize2,
  RefreshCw,
  RotateCcw,
  Rows3,
} from "lucide-react";
import { cn } from "@/lib/utils";
import { overlayPortalTarget } from "@/components/ui/overlay";
import { OptionButtons } from "@/components/ui/OptionButtons";
import { Button, Checkbox } from "@/components/ui/primitives";
import {
  columnRows,
  moveColumn,
  toggleHidden,
  hasCustomPrefs,
  type TableDensity,
  type TablePrefs,
} from "./table-prefs";

/**
 * 表格右上角的统一工具条。
 *
 * 对应老 adm-web `rebue-table-basis` 的 op-tools，按新表格（CrudPage 自绘 table）的
 * 列模型重新实现，并作为所有列表页的统一规范：
 *   刷新 → 紧凑程度 → 列设置 → 全屏
 * 图标按钮固定 28×28、只描不填、hover 才出底色；面板统一右对齐、圆角 12、浮层阴影。
 */

export const TABLE_DENSITIES: { value: TableDensity; label: string }[] = [
  { value: "default", label: "默认" },
  { value: "middle", label: "中等" },
  { value: "compact", label: "紧凑" },
];

/** 行/表头内边距只跟密度走；字号始终 11–12.5px，不随密度变化（设计基因：密度守恒）。 */
export const DENSITY_CELL_CLASS: Record<TableDensity, string> = {
  default: "py-2.5",
  middle: "py-1.5",
  compact: "py-1",
};
export const DENSITY_ACTION_CELL_CLASS: Record<TableDensity, string> = {
  default: "py-2",
  middle: "py-1.5",
  compact: "py-1",
};
export const DENSITY_HEAD_CLASS: Record<TableDensity, string> = {
  default: "py-2",
  middle: "py-1.5",
  compact: "py-1",
};

/** 工具条上一个最小业务列的信息，避免 CrudColumn 与组件互相依赖。 */
export interface TableToolsColumn {
  key: string;
  label: string;
}

export interface TableToolsProps {
  /** 业务列（不含排序列、状态列、操作列） */
  columns: TableToolsColumn[];
  prefs: TablePrefs;
  /** 调整后立即作用于表格；是否落盘由调用方决定 */
  onPrefsChange: (next: TablePrefs) => void;
  /** 紧凑程度即时生效并记住（面板里没有保存按钮） */
  onDensityChange: (density: TableDensity) => void;
  /** 列设置里的「保存」 */
  onSave: () => void;
  /** 列设置里的「重置」 */
  onReset: () => void;
  onRefresh: () => void;
  refreshing?: boolean;
  fullscreen: boolean;
  onToggleFullscreen: () => void;
}

/** 图标按钮：老表格工具就是纯图标 + tooltip，这里保持同一语汇。 */
function ToolButton({
  label,
  icon,
  onClick,
  active = false,
  disabled = false,
}: {
  label: string;
  icon: ReactNode;
  onClick: () => void;
  active?: boolean;
  disabled?: boolean;
}) {
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      aria-pressed={active || undefined}
      disabled={disabled}
      onClick={onClick}
      className={cn(
        "inline-flex size-7 items-center justify-center rounded-md border border-transparent text-muted transition-colors",
        "hover:bg-sunken hover:text-ink disabled:cursor-not-allowed disabled:opacity-40 disabled:hover:bg-transparent disabled:hover:text-muted",
        active && "bg-accent-soft text-accent-strong hover:bg-accent-soft hover:text-accent-strong",
      )}
    >
      {icon}
    </button>
  );
}

type PanelPosition = Pick<CSSProperties, "right" | "top" | "bottom">;

/**
 * 工具栏内的下拉面板。
 *
 * 工具栏本身横向可滚动（`overflow-x-auto`），面板留在原地会被裁掉，所以走 Portal；
 * 同时按触发按钮的位置右对齐，靠近视口底部时向上翻转。
 */
function ToolPopover({
  label,
  panelLabel,
  icon,
  width = 272,
  disabled = false,
  children,
}: {
  label: string;
  panelLabel: string;
  icon: ReactNode;
  width?: number;
  disabled?: boolean;
  children: (close: () => void) => ReactNode;
}) {
  const triggerRef = useRef<HTMLButtonElement>(null);
  const panelRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [position, setPosition] = useState<PanelPosition | null>(null);

  /** 面板关闭并把焦点还给触发按钮：Esc 与面板内操作都走这里，键盘不会掉到页面顶部。 */
  const closeAndFocus = () => {
    setOpen(false);
    triggerRef.current?.focus({ preventScroll: true });
  };

  const openPanel = () => {
    const node = triggerRef.current;
    if (!node) return;
    const rect = node.getBoundingClientRect();
    const right = Math.max(8, window.innerWidth - rect.right);
    const below = rect.bottom + 6;
    // 面板高度上限按 360 估：下方放不下且上方更宽裕就向上翻。
    const flip = below + 360 > window.innerHeight && rect.top > 380;
    setPosition(
      flip
        ? { right, bottom: Math.max(8, window.innerHeight - rect.top + 6) }
        : { right, top: below },
    );
    setOpen(true);
  };

  useEffect(() => {
    if (!open) return;
    // 面板走 Portal，不主动聚焦的话 Tab 顺序仍停在触发按钮后面的工具栏图标上。
    const timer = window.setTimeout(() => panelRef.current?.focus({ preventScroll: true }), 0);
    const inside = (target: EventTarget | null) => {
      const node = target as Node | null;
      return Boolean(node && panelRef.current?.contains(node));
    };
    const onPointerDown = (event: MouseEvent) => {
      const target = event.target as Node;
      if (panelRef.current?.contains(target) || triggerRef.current?.contains(target)) return;
      setOpen(false);
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      // 面板在弹窗里打开时，Esc 只关面板，不把底层表单一起关掉。
      event.stopPropagation();
      closeAndFocus();
    };
    const onDismiss = (event: Event) => {
      if (inside(event.target)) return;
      setOpen(false);
    };
    document.addEventListener("mousedown", onPointerDown);
    document.addEventListener("keydown", onKeyDown, true);
    window.addEventListener("resize", onDismiss);
    window.addEventListener("scroll", onDismiss, true);
    return () => {
      window.clearTimeout(timer);
      document.removeEventListener("mousedown", onPointerDown);
      document.removeEventListener("keydown", onKeyDown, true);
      window.removeEventListener("resize", onDismiss);
      window.removeEventListener("scroll", onDismiss, true);
    };
  }, [open]);

  return (
    <>
      <button
        ref={triggerRef}
        type="button"
        aria-label={label}
        title={label}
        aria-haspopup="dialog"
        aria-expanded={open}
        disabled={disabled}
        onClick={() => (open ? close() : openPanel())}
        className={cn(
          "inline-flex size-7 items-center justify-center rounded-md border border-transparent text-muted transition-colors",
          "hover:bg-sunken hover:text-ink disabled:cursor-not-allowed disabled:opacity-40 disabled:hover:bg-transparent disabled:hover:text-muted",
          open && "bg-sunken text-ink",
        )}
      >
        {icon}
      </button>
      {open &&
        position &&
        createPortal(
          <div
            ref={panelRef}
            role="dialog"
            aria-label={panelLabel}
            tabIndex={-1}
            style={{ ...position, width }}
            className="fixed z-[58] rounded-xl border border-line bg-surface p-2.5 shadow-float outline-none"
          >
            {children(closeAndFocus)}
          </div>,
          overlayPortalTarget(),
        )}
    </>
  );
}

/**
 * 表格工具条：刷新 / 紧凑程度 / 列设置 / 全屏。
 * 由 CrudPage 统一渲染，页面不需要各自实现，也不应该改写顺序与样式。
 */
export function TableTools({
  columns,
  prefs,
  onPrefsChange,
  onDensityChange,
  onSave,
  onReset,
  onRefresh,
  refreshing = false,
  fullscreen,
  onToggleFullscreen,
}: TableToolsProps) {
  const rows = columnRows(columns, prefs);
  const hidden = new Set(prefs.hidden);
  const visibleCount = rows.filter((row) => !hidden.has(row.key)).length;
  const allVisible = rows.length > 0 && visibleCount === rows.length;
  const someVisible = visibleCount > 0 && visibleCount < rows.length;
  const [dragKey, setDragKey] = useState<string | null>(null);
  const [overKey, setOverKey] = useState<string | null>(null);

  const dropOn = (targetKey: string) => {
    if (!dragKey || dragKey === targetKey) return;
    onPrefsChange({ ...prefs, order: moveColumn(prefs.order, columns, dragKey, targetKey) });
  };

  return (
    <div className="flex shrink-0 items-center gap-0.5" role="toolbar" aria-label="表格工具">
      <ToolButton
        label="刷新表格"
        icon={<RefreshCw size={14} className={cn(refreshing && "animate-spin")} />}
        onClick={onRefresh}
        disabled={refreshing}
      />

      <ToolPopover
        label="紧凑程度"
        panelLabel="选择表格紧凑程度"
        icon={<Rows3 size={14} />}
        width={252}
      >
        {(close) => (
          <div className="space-y-2">
            <OptionButtons
              ariaLabel="表格紧凑程度"
              options={TABLE_DENSITIES}
              value={prefs.density}
              onChange={(value) => {
                onDensityChange(value);
                close();
              }}
              className="flex-nowrap"
            />
            <p className="text-[10.5px] leading-4 text-muted">只调整行高与内边距，字号不变。</p>
          </div>
        )}
      </ToolPopover>

      <ToolPopover
        label="列设置"
        panelLabel="列设置"
        icon={
          <span className="relative inline-flex">
            <Columns3 size={14} />
            {hasCustomPrefs(prefs) && (
              <span
                aria-hidden
                className="absolute -right-1 -top-1 size-1.5 rounded-full bg-accent ring-1 ring-surface"
              />
            )}
          </span>
        }
        width={280}
        disabled={rows.length === 0}
      >
        {(close) => (
          <div className="space-y-2">
            <div className="flex items-center justify-between gap-2 px-1">
              <Checkbox
                checked={allVisible}
                indeterminate={someVisible}
                onChange={(checked) =>
                  // 「展示列」取消勾选也至少保留第一列：全隐藏后表格只剩操作列，没有可辨认对象。
                  onPrefsChange({ ...prefs, hidden: checked ? [] : rows.slice(1).map((row) => row.key) })
                }
                label="展示列"
              />
              <span className="text-[11px] tabular-nums text-muted">
                {visibleCount}/{rows.length}
              </span>
            </div>

            <div className="max-h-[248px] overflow-y-auto pr-0.5" role="list">
              {rows.map((row) => {
                const visible = !hidden.has(row.key);
                // 至少保留一列：最后一列可见时禁止取消勾选，避免出现只有操作列的空表。
                const lastVisible = visible && visibleCount === 1;
                return (
                  <div
                    key={row.key}
                    role="listitem"
                    onDragOver={(event) => {
                      event.preventDefault();
                      if (overKey !== row.key) setOverKey(row.key);
                    }}
                    onDragLeave={() => setOverKey((current) => (current === row.key ? null : current))}
                    onDrop={(event) => {
                      event.preventDefault();
                      dropOn(row.key);
                      setDragKey(null);
                      setOverKey(null);
                    }}
                    className={cn(
                      "flex h-7 items-center gap-1.5 rounded-md pr-1 transition-colors",
                      overKey === row.key && dragKey && dragKey !== row.key && "bg-accent-soft",
                      dragKey === row.key && "opacity-50",
                    )}
                  >
                    <span
                      draggable
                      onDragStart={(event) => {
                        setDragKey(row.key);
                        event.dataTransfer.effectAllowed = "move";
                      }}
                      onDragEnd={() => {
                        setDragKey(null);
                        setOverKey(null);
                      }}
                      title="拖拽调整列顺序"
                      aria-label={`拖拽调整「${row.label}」顺序`}
                      className="cursor-grab touch-none rounded p-0.5 text-muted/70 hover:bg-sunken hover:text-ink"
                    >
                      <GripVertical size={12} />
                    </span>
                    <Checkbox
                      checked={visible}
                      disabled={lastVisible}
                      onChange={(checked) =>
                        onPrefsChange({ ...prefs, hidden: toggleHidden(prefs.hidden, row.key, checked) })
                      }
                      label={<span className="truncate text-[12px] text-ink-soft">{row.label}</span>}
                    />
                  </div>
                );
              })}
            </div>

            <p className="px-1 text-[10.5px] leading-4 text-muted">
              调整立即生效；至少保留一列，状态列、排序列与操作列固定显示。
            </p>

            <div className="flex items-center justify-between border-t border-line pt-2">
              <Button
                size="xs"
                variant="ghost"
                icon={<RotateCcw size={12} />}
                onClick={() => {
                  onReset();
                  close();
                }}
              >
                重置
              </Button>
              <Button
                size="xs"
                variant="primary"
                onClick={() => {
                  onSave();
                  close();
                }}
              >
                保存
              </Button>
            </div>
          </div>
        )}
      </ToolPopover>

      <ToolButton
        label={fullscreen ? "退出全屏" : "全屏"}
        icon={fullscreen ? <Minimize2 size={14} /> : <Maximize2 size={14} />}
        onClick={onToggleFullscreen}
        active={fullscreen}
      />
    </div>
  );
}