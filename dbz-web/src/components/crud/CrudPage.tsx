import { useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, PointerEvent as ReactPointerEvent, ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { ArrowDown, ArrowUp, ChevronDown, ChevronRight, ChevronsUpDown, GripVertical, Plus, SquarePen, Trash2, X } from "lucide-react";
import { crudApi } from "@/lib/crud-api";
import type { CrudApi } from "@/lib/crud-api";
import type { FormValues, PageQuery, TreeDeletePreview } from "@/lib/api-types";
import { cn } from "@/lib/utils";
import { Button, EmptyState, ErrorBlock, Field, Input, LoadingBlock, PageHeader, Pagination, ResetFiltersButton, SearchInput, Select, Switch, Textarea } from "@/components/ui/primitives";
import { Modal, useBodyScrollLock, useToast } from "@/components/ui/overlay";
import { OptionButtons } from "@/components/ui/OptionButtons";
import { TreeExpandControls } from "@/components/ui/tree-expand-controls";
import { DateRangePicker } from "@/components/ui/date-range-picker";
import {
  DENSITY_ACTION_CELL_CLASS,
  DENSITY_CELL_CLASS,
  DENSITY_HEAD_CLASS,
  TableTools,
} from "./table-tools";
import {
  applyColumnPrefs,
  COLUMN_WIDTH_MAX,
  COLUMN_WIDTH_MIN,
  readTablePrefs,
  shouldCompactPins,
  setColumnWidth,
  writeTablePrefs,
  type TableDensity,
  type TablePrefs,
} from "./table-prefs";
import { formatOrderBy, nextColumnSort, toSnakeCase } from "./column-sort";
import type { ColumnSort } from "./column-sort";
import { AuditPasswordField, verifyAuditPassword } from "@/components/ui/audit-password";
import { ScopePanel } from "./scope-panel";
import { effectiveScopeValue, scopeCreateValue, scopePanelVisible } from "./scope";
import type { CrudScopeDef } from "./scope";
import { CellValue } from "./cells";
import type { BooleanCellLabels, CrudCellType } from "./cells";
import {
  buildFilterParams,
  hasActiveFilterValues,
  keywordParamName,
  keywordPlaceholder,
  isValidDateRange,
} from "./filters";
import type { CrudDateRange, CrudFilterDef, CrudFilterValue, CrudFilterValues } from "./filters";
import {
  activeColumnFilters,
  buildColumnFilterParams,
  hasActiveColumnFilters,
  isColumnFilterActive,
} from "./column-filter";
import type { ColumnFilterValue, ColumnFilterValues, CrudColumnFilter } from "./column-filter";
import { ColumnFilterTrigger } from "./column-filter-panel";
import {
  applySortPreview,
  buildSortOrderMap,
  buildSortSequence,
  buildTreeSequence,
  moveSortIdTo,
  sortGroupKey,
  swapSortId,
} from "./sort";
import type { CrudSortable } from "./sort";
import {
  applyFieldChange,
  defaultsOf,
  fieldKey,
  optionLabel,
  resolveFieldOptions,
  selectableOptions,
  validateForm,
  visibleFieldsOf,
} from "./fields";
import type { CrudField, FormMode } from "./fields";

export type { CrudCellType } from "./cells";
export type { ColumnFilterValue, ColumnFilterValues, CrudColumnFilter } from "./column-filter";
export type { CrudFilterDef, CrudFilterType, CrudFilterOption } from "./filters";
export type { CrudSortable } from "./sort";
export type { CrudField, CrudFieldOption, FormMode } from "./fields";
export type { CrudScopeDef, CrudScopeOption } from "./scope";

export interface CrudColumn<T> {
  key: string;
  label: string;
  /**
   * 是否允许点表头排序，默认允许。
   *
   * 计算列（URN 列表、权限数、登录时长等）不是数据库列，后端会静默忽略排序字段，
   * 必须显式设 `false`；手动排序的树形表整表关闭表头排序（按列重排会打乱层级）。
   */
  sortable?: boolean;
  /** 服务端排序字段，默认把 key 由 camelCase 转 snake_case（`updateMs` → `update_ms`）。 */
  sortKey?: string;
  /**
   * 表头列筛选（漏斗）。`true` 按列类型推断控件与运算符；对象形式覆盖字段名、
   * 枚举选项与时间精度。只对真实数据库列开放：计算列（URN、权限数、登录时长）
   * 后端解析不出列名会静默忽略，不要声明。
   */
  filter?: boolean | CrudColumnFilter;
  /** 不写时走统一单元格渲染；需要自定义徽标/组合展示时再使用 render。 */
  render?: (row: T) => ReactNode;
  /** 统一格式化类型，默认 text。日期毫秒、布尔、长 ID 一律声明类型，不要每页手写 formatMs。 */
  type?: CrudCellType;
  /** `type: "boolean"` 时的文案，默认「是 / 否」。 */
  booleanLabels?: BooleanCellLabels;
  /**
   * 状态列：单元格内联开关，直接走 modify 落库并刷新列表。
   * 仅用于实体启停状态（enabled / visible 等）；业务配置布尔字段不要用。
   */
  toggle?: { labels?: { on: string; off: string } };
  className?: string;
  align?: "left" | "right";
  /**
   * 超长文案（备注、路径等）设为 true：单元格内单行省略并带 title 悬浮全文，
   * 避免撑宽表格导致横向滚动失控。
   */
  truncate?: boolean;
  /** `truncate` 时的最大宽度类，默认 `max-w-[320px]`；窄屏需要收窄时传响应式类。 */
  truncateClassName?: string;
}

/** 右固定列宽度：开关列按声明顺序叠在操作列左侧，偏移由这两个常量推算。 */
const TOGGLE_COLUMN_WIDTH = 104;
/**
 * 操作列只声明 1px：表格是 auto 布局，声明值参与「多余宽度按比例分配」，
 * 写 160 会让只有一两个图标时也分到几百像素。声明 1px + `whitespace-nowrap`
 * 后该列收敛到内容的 min-content（图标 + 间距 + 内边距，正好放下操作），
 * 剩余宽度全部让给业务列；真实宽度仍由 ResizeObserver 量出来给开关列做 right 偏移。
 */
const ACTION_COLUMN_WIDTH = 1;
/** 排序 / 序号列宽度：树形列要容纳层级缩进和 `1-2-3` 形式的序号。 */
const SORT_COLUMN_WIDTH = 112;
const TREE_SORT_COLUMN_WIDTH = 150;
/** 右固定列投向左边的阴影，分隔可滚动区与固定区。 */
const PIN_RIGHT_SHADOW = "shadow-[-8px_0_10px_-8px_#00000040]";

/**
 * 顶部 tab 的一个选项（领域 / 应用）。`value` 为具体 id；「全部」由组件固定渲染，不在 options 里。
 * 只传启用项：停用主体在维护页以外一律不展示，tab 不再提供「停用仍可见」的形态。
 */
export interface CrudTabOption {
  value: string;
  label: string;
}

/**
 * 顶部 tab 栏。与左侧分组栏（scope）互斥使用：菜单按应用、组织/用户按领域。
 * 选择状态由页面持有，收窄条件由页面折进 `extraQuery`，CrudPage 只负责渲染与切换回调。
 */
export interface CrudTabsDef {
  ariaLabel: string;
  options: CrudTabOption[];
  /** null = 全部 */
  selected: string | null;
  onSelect: (value: string | null) => void;
}

/**
 * 行操作能拿到的能力。`openCreate` 用于树形实体「在此节点下添加子节点」：
 * 传入预填值后直接打开新建表单，不必先点新建、再逐个手选父节点与所属应用/分组。
 */
export interface CrudRowHelpers<T = unknown> {
  reload: () => void;
  /** 打开新建表单；`values` 覆盖默认值，`note` 显示在弹窗说明里。 */
  openCreate: (values?: FormValues, note?: string) => void;
  /** 同步搜索行的某个筛选值，例如创建子节点后自动切到它所属的应用。 */
  setFilter: (name: string, value: CrudFilterValue) => void;
  /** 切换左侧分组栏，例如「添加子级」时先切到父节点所属应用。 */
  setScope: (value: string | null) => void;
  /**
   * 触发内置删除流程（审核口令预检 + 确认弹窗）。页面若把删除收进自定义
   * 「更多操作」菜单并把 canDelete 设为 false，就用它接住删除动作。
   */
  remove: (row: T) => Promise<void>;
  canCreate: boolean;
}

interface CrudPageProps<T extends { id: string }> {
  title: string;
  subtitle?: ReactNode;
  prefix: string;
  /**
   * 表格工具（紧凑程度 / 列设置）的偏好键，默认取 `prefix`。
   * 只有同一接口下存在两张结构不同的表时才需要显式区分。
   */
  tableId?: string;
  columns: CrudColumn<T>[];
  fields: CrudField[];
  itemLabel: (row: T) => string;
  defaultOrderBy?: string;
  searchPlaceholder?: string;
  createLabel?: string;
  toolbarExtra?: ReactNode;
  extraQuery?: PageQuery;
  canCreate?: boolean;
  canEdit?: boolean;
  canDelete?: boolean;
  toForm: (row: T) => FormValues;
  toPayload: (values: FormValues, mode: FormMode, row?: T) => Record<string, unknown>;
  /**
   * 新建成功后拿到服务端回传的实体，用来补建关联（例如组织 ↔ 领域绑定）。
   * 表单本体已提交完成；这里失败不应把用户挡在已关闭的弹窗里，调用方自行提示。
   */
  afterCreate?: (values: FormValues, created: T) => void | Promise<void>;
  rowActions?: (row: T, helpers: CrudRowHelpers<T>) => ReactNode;
  emptyDescription?: string;
  /**
   * 左侧分组栏：菜单按应用、权限按权限分组……
   * 选项数少于两个时自动隐藏（见 `./scope.ts`），但不会隐式收窄列表。
   */
  scope?: CrudScopeDef;
  /**
   * 搜索行的筛选 schema。声明后控件会与关键字搜索框排在同一行，并共享「重置」按钮。
   * 类型与拼接规则见 `./filters.ts`；页面只声明 schema，不写查询参数拼装。
   */
  filters?: CrudFilterDef[];
  /**
   * 排序模式。声明后列表出现「排序」列：组内序号 + 上移/下移 + 拖拽。
   * 排序值由服务端维护，前端只提交同组完整 id 顺序。
   * 日志类实体不要声明。
   */
  sortable?: CrudSortable<T>;
  /** 是否显示页头；外层需要在多个常驻 Tab 间共享一个标题时设为 false。 */
  showHeader?: boolean;
  /**
   * 顶部 tab 栏（领域 / 应用）。仅在选项数 > 1 时由页面传入；第一个 tab 固定为「全部」。
   * 与 `scope` 二选一：tab 的收窄条件由页面折进 `extraQuery`，这里只管渲染与切换。
   */
  tabs?: CrudTabsDef;
  /** 自定义左侧面板（如用户页的组织树）。与 `scope` 一样占据主体左侧，渲染内容由页面决定。 */
  sidePanel?: ReactNode;
  /** 可选行选中：不传时保持普通表格行为。登录日志等联动页使用。 */
  selectedRowId?: string | null;
  /** 传 null 表示当前页已没有原选中行；仍在当前页时回传刷新后的行。 */
  onRowSelect?: (row: T | null) => void;
  /** 筛选行末尾的业务扩展控件（如领域/组织/用户选择器）。 */
  filterBarExtra?: ReactNode;
  /** 表格与分页之下的详情/联动区域；不影响其他页面布局。 */
  footerPanel?: ReactNode;
  /** 新建表单的额外预填值（如当前 tab 选中的应用），优先级低于行内「添加子级」带来的预填。 */
  createDefaults?: FormValues;
  /**
   * 树形表格默认收起：只显示一级节点，展开后才露出子孙。搜索 / 筛选激活时自动展开以免藏住命中行。
   * 默认开启，树形列表不需要逐页声明。
   */
  treeDefaultCollapsed?: boolean;
}

/**
 * 单个筛选控件的渲染。
 *
 * 扩展点：先在 `./filters.ts` 的 `CrudFilterDef` 增加类型，再在这里补一个控件分支。
 * 关联实体（entity）静态选项与异步 `loadOptions` 都支持，异步结果按页面 prefix 缓存。
 */
function FilterControl({
  def,
  value,
  prefix,
  onChange,
}: {
  def: CrudFilterDef;
  value: CrudFilterValue;
  prefix: string;
  onChange: (value: CrudFilterValue) => void;
}) {
  if (def.type === "date-range") {
    const range = typeof value === "object" && value !== null ? value : {};
    // 统一的时间范围选择器：收起时只占一个按钮，展开后是快捷区间 + 起止输入，
    // 不再并排摆两个原生 input（筛选行里会被撑爆，且无法表达「近 7 天」这类常用区间）。
    return (
      <DateRangePicker
        label={def.label}
        precision={def.precision === "datetime" ? "datetime" : "date"}
        value={range}
        onChange={(next) => onChange(next)}
      />
    );
  }

  if (def.type === "boolean") {
    // 启用 / 显示这类布尔条件统一用下拉：按钮组在筛选行里占宽且和多选筛选控件不同构，
    // 下拉能保持所有筛选项同一形态；序列化仍走 boolean 分支，false 不会被吞掉。
    return (
      <label className="flex items-center gap-1.5 text-[11.5px] text-muted">
        <span className="whitespace-nowrap">{def.label}</span>
        <Select
          aria-label={def.label}
          value={typeof value === "string" ? value : ""}
          onChange={(event) => onChange(event.target.value)}
          className="h-8 w-auto min-w-[92px] text-[12.5px]"
        >
          <option value="">全部</option>
          <option value="true">是</option>
          <option value="false">否</option>
        </Select>
      </label>
    );
  }

  if (def.type === "entity") {
    return (
      <EntityFilterControl def={def} value={value} prefix={prefix} onChange={onChange} />
    );
  }

  if (def.type === "keyword") return null;

  // def.type === "select"
  // 规范：0–1 个选项不渲染选择控件，2–5 个用按钮组，≥6 个仍用下拉。
  if (def.options.length <= 1) {
    return (
      <div className="flex items-center gap-1.5 text-[11.5px] text-muted">
        <span className="whitespace-nowrap">{def.label}</span>
        <span className="text-[12.5px] text-ink-soft">{def.options[0]?.label ?? "无"}</span>
      </div>
    );
  }

  if (def.options.length <= 5) {
    return (
      <div className="flex items-center gap-1.5 text-[11.5px] text-muted">
        <span className="whitespace-nowrap">{def.label}</span>
        <OptionButtons
          ariaLabel={def.label}
          value={typeof value === "string" ? value : ""}
          onChange={onChange}
          options={[{ value: "", label: "全部" }, ...def.options]}
        />
      </div>
    );
  }

  return (
    <label className="flex items-center gap-1.5 text-[11.5px] text-muted">
      <span className="whitespace-nowrap">{def.label}</span>
      <Select
        value={typeof value === "string" ? value : ""}
        onChange={(event) => onChange(event.target.value)}
        className="h-8 w-auto min-w-[92px] text-[12.5px]"
      >
        <option value="">全部</option>
        {def.options.map((option) => (
          <option key={option.value} value={option.value}>
            {option.label}
          </option>
        ))}
      </Select>
    </label>
  );
}

/** 关联实体筛选：静态 options 优先，否则用 loadOptions 异步加载。 */
function EntityFilterControl({
  def,
  value,
  prefix,
  onChange,
}: {
  def: Extract<CrudFilterDef, { type: "entity" }>;
  value: CrudFilterValue;
  prefix: string;
  onChange: (value: CrudFilterValue) => void;
}) {
  const needsLoad = def.options === undefined && Boolean(def.loadOptions);
  const optionsQuery = useQuery({
    queryKey: ["crud-filter-options", prefix, def.name],
    queryFn: () => (def.loadOptions ? def.loadOptions() : Promise.resolve([])),
    enabled: needsLoad,
    staleTime: 60_000,
  });
  const options = def.options ?? optionsQuery.data ?? [];

  return (
    <label className="flex items-center gap-1.5 text-[11.5px] text-muted">
      <span className="whitespace-nowrap">{def.label}</span>
      <Select
        value={typeof value === "string" ? value : ""}
        onChange={(event) => onChange(event.target.value)}
        disabled={optionsQuery.isLoading}
        className="h-8 w-auto min-w-[120px] text-[12.5px]"
      >
        <option value="">{optionsQuery.isLoading ? "加载中…" : "全部"}</option>
        {options.map((option) => (
          <option key={option.value} value={option.value}>
            {option.label}
          </option>
        ))}
      </Select>
    </label>
  );
}

export function CrudPage<T extends { id: string }>({
  title,
  showHeader = true,
  subtitle,
  prefix,
  tableId,
  columns,
  fields,
  itemLabel,
  defaultOrderBy,
  searchPlaceholder = "输入关键字搜索，支持模糊匹配",
  createLabel = "新建",
  toolbarExtra,
  extraQuery,
  canCreate = true,
  canEdit = true,
  canDelete = true,
  toForm,
  toPayload,
  afterCreate,
  rowActions,
  emptyDescription,
  scope,
  filters,
  sortable,
  tabs,
  sidePanel,
  selectedRowId,
  onRowSelect,
  filterBarExtra,
  footerPanel,
  createDefaults,
  treeDefaultCollapsed = true,
}: CrudPageProps<T>) {
  const api = useMemo<CrudApi<T>>(() => crudApi<T>(prefix), [prefix]);
  /** 树形表一次取全量、默认收起、不分页；分页只服务于平铺列表。 */
  const isTreeTable = sortable?.kind === "tree";
  const sortColumnWidth = isTreeTable ? TREE_SORT_COLUMN_WIDTH : SORT_COLUMN_WIDTH;
  /**
   * 操作列的实际宽度。
   *
   * 操作列写的是 160px，但表格是自动布局，按钮多时会按内容撑宽（角色 / 重置口令 /
   * 编辑 / 删除 实测 349px）。开关列的 right 偏移必须跟真实宽度走，否则固定列会叠在
   * 一起：开关列被操作列盖住，表头只剩一条缝。
   */
  const [actionColumnWidth, setActionColumnWidth] = useState(0);
  const actionHeadRef = useRef<HTMLTableCellElement | null>(null);
  const tableScrollRef = useRef<HTMLDivElement | null>(null);
  const [compactPins, setCompactPins] = useState(false);
  const queryClient = useQueryClient();
  const toast = useToast();
  const formId = useId();
  /** 关键字防抖定时器：Enter / Esc / 清空时立即取消，避免旧 timer 覆盖即时结果。 */
  const keywordTimerRef = useRef<number | null>(null);

  const [page, setPage] = useState(1);
  const [size, setSize] = useState(20);
  const [keyword, setKeyword] = useState("");
  const [appliedKeyword, setAppliedKeyword] = useState("");
  const [reloadTick, setReloadTick] = useState(0);

  /** 表格工具偏好键：默认就是接口前缀，同一实体只有一张表时不必额外声明。 */
  const tablePrefsKey = tableId ?? prefix;
  const [tablePrefs, setTablePrefs] = useState<TablePrefs>(() => readTablePrefs(tablePrefsKey));
  const [fullscreen, setFullscreen] = useState(false);
  const [refreshing, setRefreshing] = useState(false);
  const cellPad = DENSITY_CELL_CLASS[tablePrefs.density];
  const actionCellPad = DENSITY_ACTION_CELL_CLASS[tablePrefs.density];
  const headPad = DENSITY_HEAD_CLASS[tablePrefs.density];

  /** 表头点击排序状态；null 表示按页面声明的 defaultOrderBy 排。 */
  const [columnSort, setColumnSort] = useState<ColumnSort | null>(null);
  /** 列宽拖拽：拖拽中只走本地状态，松手才落 localStorage，避免每一帧都写存储。 */
  const [resizing, setResizing] = useState<{
    key: string;
    startX: number;
    startWidth: number;
    width: number;
  } | null>(null);

  // 同一路由切换实体（组件复用）时重新读偏好，避免把上一张表的列设置串过来。
  useEffect(() => {
    setTablePrefs(readTablePrefs(tablePrefsKey));
    setColumnSort(null);
    setFullscreen(false);
  }, [tablePrefsKey]);

  // 拖拽列宽时禁用文本选择，松手恢复；否则横扫表头会选中一片文字。
  useEffect(() => {
    if (!resizing) return;
    const previous = document.body.style.userSelect;
    document.body.style.userSelect = "none";
    return () => {
      document.body.style.userSelect = previous;
    };
  }, [resizing]);

  /** 列宽优先取拖拽中的临时值，其次取已保存偏好；都没有则交给内容自适应。 */
  const widthOf = (key: string): number | undefined =>
    resizing?.key === key ? resizing.width : tablePrefs.widths[key];

  // 全屏用固定层实现（联邦 iframe 里浏览器全屏 API 不可靠）；Esc 退出，
  // 有弹窗叠在上面时让弹窗先处理 Esc，这里不抢。
  useEffect(() => {
    if (!fullscreen) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key !== "Escape") return;
      if (document.querySelector('[role="dialog"][aria-modal="true"]')) return;
      setFullscreen(false);
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [fullscreen]);
  useBodyScrollLock(fullscreen);

  const [filterValues, setFilterValues] = useState<CrudFilterValues>({});
  /** 表头列筛选：一列一个条件，与筛选行的业务条件合并后一起下发。 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});

  const [editing, setEditing] = useState<{
    mode: FormMode;
    row?: T;
    values: FormValues;
    /** 由行操作带过来的上下文说明，例如「将在 X 下创建子节点」。 */
    note?: string;
  } | null>(null);
  /** null = 自动默认；"" = 用户显式选了「全部」；其余为具体分组 id。 */
  const [scopeSelected, setScopeSelected] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);
  /** 树形实体的删除确认：先查服务端预检，再让用户确认级联范围 */
  const [deleteTarget, setDeleteTarget] = useState<{
    row: T;
    preview?: TreeDeletePreview;
    loading: boolean;
    error?: string;
  } | null>(null);
  const [deleting, setDeleting] = useState(false);
  /** 删除弹窗里的审核口令：删除属于高危操作，必须校验后再调接口。 */
  const [auditPassword, setAuditPassword] = useState("");
  const [auditError, setAuditError] = useState<string | null>(null);
  /** 树形表格里被收起的节点（`作用域#treeCode`），只影响当前展示，不改数据。 */
  const [collapsedTree, setCollapsedTree] = useState<Set<string>>(() => new Set());
  /** 默认收起模式下被显式展开的节点；与 collapsedTree 互斥使用（见 effectiveDefaultCollapsed）。 */
  const [expandedTree, setExpandedTree] = useState<Set<string>>(() => new Set());
  /** 正在切换状态的行：避免同一行重复提交，也让开关有禁用反馈。 */
  const [togglingId, setTogglingId] = useState<string | null>(null);

  /** 详情/删除预检是异步请求，用递增令牌丢弃“后发先至”的旧响应。 */
  const detailRequestRef = useRef(0);
  const previewRequestRef = useRef(0);
  /** 排序提交串行化，避免连续点击上移/下移时两个 reorder 并发覆盖。 */
  const sortBusyRef = useRef(false);

  const keywordName = keywordParamName(filters);
  const filterParams = useMemo(() => buildFilterParams(filters, filterValues), [filters, filterValues]);
  const filterKey = JSON.stringify(filterParams);
  /**
   * 表单里必填的字段 = 落库非空；这类列不提供「为空 / 不为空」，筛了也不会命中。
   * 用 snake_case 名与列筛选取的数据库字段对齐（`toSnakeCase` 在 resolveColumnFilter 里）。
   */
  const requiredFilterFields = useMemo(
    () => new Set(fields.filter((field) => field.required).map((field) => toSnakeCase(field.name))),
    [fields],
  );
  // 列筛选与筛选行走同一套 `字段-op` 参数：合并时列筛选在后，同名参数以列筛选为准。
  const columnFilterParams = useMemo(
    () => buildColumnFilterParams(columns, columnFilters),
    [columns, columnFilters],
  );
  const columnFilterKey = JSON.stringify(columnFilterParams);
  const columnFilterChips = useMemo(
    () => activeColumnFilters(columns, columnFilters),
    [columns, columnFilters],
  );
  const extraKey = JSON.stringify(extraQuery ?? {});
  const showScope = scopePanelVisible(scope);
  const effectiveScope = effectiveScopeValue(scope, scopeSelected);
  /** 分组栏的选择也是一种收窄；空状态要告知用户，而不是笼统说「服务端没有数据」。 */
  const activeScopeLabel = effectiveScope
    ? scope?.options.find((option) => option.value === effectiveScope)?.label ?? "当前分组"
    : null;
  /** 范围与筛选分开：筛选会让排序失去完整分组，范围与排序分组同键则不会。 */
  const scopeParams: PageQuery =
    scope && effectiveScope
      ? scope.queryFor?.(effectiveScope) ?? { [scope.param]: effectiveScope }
      : {};
  const scopeKey = JSON.stringify(scopeParams);

  const cancelKeywordTimer = () => {
    if (keywordTimerRef.current !== null) {
      window.clearTimeout(keywordTimerRef.current);
      keywordTimerRef.current = null;
    }
  };

  useEffect(() => {
    cancelKeywordTimer();
    keywordTimerRef.current = window.setTimeout(() => {
      keywordTimerRef.current = null;
      setAppliedKeyword(keyword.trim());
      setPage(1);
    }, 350);
    return cancelKeywordTimer;
    // cancelKeywordTimer 只操作 ref，不随渲染变化
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [keyword]);

  /**
   * 表头排序对平铺表开放；树形表关闭——行序承载层级，按列重排会让子节点排到父节点前面。
   * number 型手动排序表照常开放：按列排序期间隐藏「排序」列，避免序号与展示顺序互相矛盾。
   */
  const headerSortEnabled = sortable?.kind !== "tree";
  /** 列排序激活时收起手动排序列；清掉排序（再点一次表头）后恢复。 */
  const showSortColumn = Boolean(sortable) && !columnSort;

  /** 实际下发的 `_orderBy`：点了表头用列排序，并把页面默认排序作为次级键保证分页稳定。 */
  const orderBy = useMemo(() => {
    if (!columnSort) return defaultOrderBy;
    const column = columns.find((item) => item.key === columnSort.key);
    if (!column || column.sortable === false) return defaultOrderBy;
    return formatOrderBy(columnSort, column.sortKey ?? toSnakeCase(column.key), defaultOrderBy);
  }, [columnSort, columns, defaultOrderBy]);

  const toggleColumnSort = (column: CrudColumn<T>) => {
    if (!headerSortEnabled || column.sortable === false) return;
    setColumnSort((current) => nextColumnSort(current, column.key));
    setPage(1);
  };

  /** 提交列宽偏好（松手 / 双击复位时调用一次）。 */
  const changeColumnWidth = (key: string, width?: number) => {
    const next: TablePrefs = { ...tablePrefs, widths: setColumnWidth(tablePrefs.widths, key, width) };
    setTablePrefs(next);
    writeTablePrefs(tablePrefsKey, next);
  };

  const buildQuery = (): PageQuery => ({
    _page: page,
    _size: size,
    [keywordName]: appliedKeyword || undefined,
    _orderBy: orderBy,
    ...(extraQuery ?? {}),
    ...filterParams,
    // 列筛选跟在筛选行之后：同一字段两处声明时以用户刚改的列筛选为准。
    ...columnFilterParams,
    // 分组栏的选择优先级最高：页面不该再声明同名的普通筛选项。
    ...scopeParams,
  });

  /** 树形表取全量命中行：不带 _page/_size，后端同一套检索运算符。 */
  const buildListQuery = (): PageQuery => ({
    [keywordName]: appliedKeyword || undefined,
    _orderBy: orderBy,
    ...(extraQuery ?? {}),
    ...filterParams,
    ...columnFilterParams,
    ...scopeParams,
  });

  const query = useQuery({
    queryKey: [
      prefix, isTreeTable ? "tree-list" : "page",
      ...(isTreeTable ? [] : [page, size]),
      appliedKeyword, orderBy,
      extraKey, filterKey, columnFilterKey, scopeKey, reloadTick,
    ],
    // search/page 与 search/list 是后端已暴露的检索接口，支持 `字段-op` 运算符（日期范围等）。
    queryFn: async () => {
      if (isTreeTable) {
        return { list: await api.searchList(buildListQuery()), total: 0 };
      }
      const rx = await api.searchPage(buildQuery());
      return { list: rx.list ?? [], total: Number(rx.total ?? 0) };
    },
    staleTime: 5_000,
  });

  const rows = query.data?.list ?? [];
  useEffect(() => {
    if (!onRowSelect || selectedRowId == null || query.isLoading) return;
    const current = rows.find((row) => row.id === selectedRowId);
    // 列表自动刷新后把新行（例如刚回填的 logoutMs）同步给详情；
    // 选中行已不在当前页时清空，避免拿旧记录继续联动。
    onRowSelect(current ?? null);
    // 只在当前页数据或选中 id 变化时校正；回调由页面 useCallback 保持稳定。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [rows, selectedRowId, query.isLoading]);
  /**
   * 任何收窄都算激活：关键字、筛选行、表头列筛选。
   * 这个判定同时控制「重置」按钮、树表自动展开和手动拖拽排序的开关——
   * 列筛选漏算会让用户筛出几行后拖拽，提交的局部顺序把服务端全量顺序覆盖掉。
   */
  const hasActiveFilters =
    Boolean(appliedKeyword) ||
    hasActiveFilterValues(filters, filterValues) ||
    hasActiveColumnFilters(columns, columnFilters);


  // tab / 左侧面板等外部收窄（extraQuery）变化时回到第一页，避免停在旧范围的越界页码上。
  useEffect(() => {
    setPage(1);
  }, [extraKey]);

  // ---- 统一排序模式（仅 sortable 页面启用） ----
  const [sortPreview, setSortPreview] = useState<Record<string, string[]>>({});
  const [sortSaving, setSortSaving] = useState(false);
  const [dragState, setDragState] = useState<{
    pointerId: number;
    id: string;
    group: string;
    startX: number;
    startY: number;
    moved: boolean;
  } | null>(null);

  // 列排序切换时丢弃未提交的拖拽预览：两种顺序不能同时生效。
  useEffect(() => {
    setSortPreview({});
  }, [columnSort]);

  const sortListQuery = useQuery({
    queryKey: [prefix, "sort-all", sortable?.kind, sortable?.listOrderBy ?? defaultOrderBy],
    queryFn: () => api.list({ _orderBy: sortable?.listOrderBy ?? defaultOrderBy }),
    enabled: Boolean(sortable),
    staleTime: 5_000,
  });

  const baseOrderMap = useMemo(
    () => (sortable ? buildSortOrderMap(sortListQuery.data ?? [], sortable) : new Map<string, string[]>()),
    [sortListQuery.data, sortable],
  );

  const displayRows = useMemo(
    () => (sortable ? applySortPreview(rows, sortable, sortPreview) : rows),
    [rows, sortable, sortPreview],
  );

  const total = isTreeTable ? rows.length : Number(query.data?.total ?? 0);
  const pageCount = isTreeTable ? 1 : Math.max(1, Math.ceil(total / size));

  /** 树形表已经是全量行；平铺表按服务端分页直接展示当前页。 */
  const pageRows = displayRows;

  const sortSequence = useMemo(() => {
    const effective = new Map(baseOrderMap);
    for (const [key, ids] of Object.entries(sortPreview)) effective.set(key, ids);
    if (sortable?.kind === "tree") {
      // 树形序号以「当前展示的树」为准：按现有行序分桶，
      // 被领域/搜索收窄后缺失的上级不会把可见根节点顶成 2、3。
      const displayOrder = new Map<string, string[]>();
      for (const row of pageRows) {
        const key = sortGroupKey(row, sortable);
        const ids = displayOrder.get(key);
        if (ids) ids.push(row.id);
        else displayOrder.set(key, [row.id]);
      }
      return buildTreeSequence(pageRows, sortable, displayOrder);
    }
    return buildSortSequence(effective);
  }, [baseOrderMap, sortPreview, sortable, pageRows]);

  // 删除/筛选导致总数缩水时，把越界的页码拉回最后一页；用 isSuccess 避免
  // 加载中 total=0 把用户刚点的第 3 页立刻重置成第 1 页。
  useEffect(() => {
    if (query.isSuccess && page > pageCount) setPage(pageCount);
  }, [query.isSuccess, page, pageCount]);

  // ---- 树形表格折叠：与左侧分组栏、授权树保持同一套交互 ----
  /** 默认收起只在无搜索/筛选时生效；一旦检索就展开，避免把命中行藏在收起的父节点下。 */
  const effectiveDefaultCollapsed = treeDefaultCollapsed && !hasActiveFilters;
  /** 有下级的节点集合（用全量列表判断，避免页码变动导致箭头闪烁）。 */
  const treeParents = useMemo(() => {
    const parents = new Set<string>();
    if (!sortable || sortable.kind !== "tree") return parents;
    for (const row of sortListQuery.data ?? rows) {
      const code = sortable.treeCode?.(row) ?? "";
      const scope = String(sortable.scope?.(row) ?? "");
      for (let length = code.length - 3; length >= 3; length -= 3) {
        parents.add(`${scope}#${code.slice(0, length)}`);
      }
    }
    return parents;
  }, [sortable, sortListQuery.data, rows]);

  const treeKeyOf = (row: T) =>
    `${String(sortable?.scope?.(row) ?? "")}#${sortable?.treeCode?.(row) ?? ""}`;

  /** 某节点的全部祖先键（自父向上到根）。 */
  const ancestorKeysOf = (row: T): string[] => {
    const code = sortable?.treeCode?.(row) ?? "";
    const scope = String(sortable?.scope?.(row) ?? "");
    const keys: string[] = [];
    for (let length = code.length - 3; length >= 3; length -= 3) {
      keys.push(`${scope}#${code.slice(0, length)}`);
    }
    return keys;
  };

  /** 节点自身是否展开（决定箭头朝向）：默认收起模式看 expandedTree，否则看 collapsedTree。 */
  const isNodeOpen = (row: T) =>
    effectiveDefaultCollapsed ? expandedTree.has(treeKeyOf(row)) : !collapsedTree.has(treeKeyOf(row));

  /** 祖先里有被收起的节点就隐藏；默认收起模式则要求所有祖先都已展开。只影响展示，不改数据与排序。
   *  只看「当前页实际存在的祖先」：按领域收窄后可能只剩森林的若干子树，缺失的上级不该把现存节点藏住。 */
  const visibleRows = useMemo(() => {
    if (!sortable || sortable.kind !== "tree") return pageRows;
    const present = new Set(pageRows.map(treeKeyOf));
    return pageRows.filter((row) => {
      const ancestors = ancestorKeysOf(row).filter((key) => present.has(key));
      if (effectiveDefaultCollapsed) return ancestors.every((key) => expandedTree.has(key));
      return !ancestors.some((key) => collapsedTree.has(key));
    });
    // ancestorKeysOf / treeKeyOf / effectiveDefaultCollapsed 由 sortable 与筛选状态推导
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [pageRows, sortable, collapsedTree, expandedTree, effectiveDefaultCollapsed]);

  // 列顺序：业务列（按用户保存的顺序、剔除隐藏列）→ 开关列（右固定）→ 操作列（右固定）。
  // 页面 columns 中开关列的位置不一，这里统一挪到操作列之前，不改各页面的声明顺序。
  // 排序/序号列、状态列、操作列是表格结构，始终显示，不参与隐藏与排序。
  const businessColumns = columns.filter((column) => !column.toggle);
  const visibleBusinessColumns = applyColumnPrefs(businessColumns, tablePrefs);
  /** 全部列被隐藏时的兜底：保留声明里的第一列，表格不能只剩操作列。 */
  const regularColumns = visibleBusinessColumns.length > 0 ? visibleBusinessColumns : businessColumns.slice(0, 1);
  const toggleColumns = columns.filter((column) => column.toggle);
  const showActions = canEdit || canDelete || Boolean(rowActions);
  /** 越靠前的开关列离右边越远：最后一个紧贴操作列，其余依次往左叠 104px。 */
  const toggleRight = (index: number) =>
    (showActions ? actionColumnWidth : 0) + (toggleColumns.length - 1 - index) * TOGGLE_COLUMN_WIDTH;
  /**
   * 量操作列的真实宽度：声明 1px 后列宽由内容决定，开关列的 right 偏移必须用实测值，
   * 否则开关列会压在操作列下面。用 useLayoutEffect 在首帧绘制前完成测量，避免闪一下。
   * rows.length 参与依赖，是因为表格要等首屏数据到位才挂载。
   */
  useLayoutEffect(() => {
    const head = actionHeadRef.current;
    if (!showActions || !head) {
      setActionColumnWidth(0);
      return;
    }
    const sync = () => {
      const width = Math.round(head.getBoundingClientRect().width);
      if (width > 0) setActionColumnWidth(width);
    };
    sync();
    const observer = new ResizeObserver(sync);
    observer.observe(head);
    return () => observer.disconnect();
  }, [showActions, rows.length]);

  useEffect(() => {
    const scroll = tableScrollRef.current;
    if (!scroll) return;
    const sync = () => {
      const widthOfPins = (selector: string) => [...scroll.querySelectorAll<HTMLElement>(selector)].reduce(
        (sum, cell) => sum + cell.getBoundingClientRect().width,
        0,
      );
      const leftWidth = widthOfPins("thead th.crud-pin-left");
      const rightWidth = widthOfPins("thead th.crud-pin-right");
      setCompactPins(shouldCompactPins(leftWidth, rightWidth, scroll.clientWidth));
    };
    sync();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(sync);
    observer.observe(scroll);
    const head = scroll.querySelector("thead tr");
    if (head) observer.observe(head);
    return () => observer.disconnect();
  }, [rows.length, showSortColumn, toggleColumns.length, showActions, actionColumnWidth, regularColumns.length]);

  /** 单元格渲染顺序与表头一致；附带的固定信息由列在渲染序列中的位置决定。 */
  const dataColumns = [
    ...regularColumns.map((column, index) => ({ column, pinnedLeft: index === 0, right: undefined as number | undefined })),
    ...toggleColumns.map((column, index) => ({ column, pinnedLeft: false, right: toggleRight(index) })),
  ];

  const toggleTree = (row: T) => {
    const key = treeKeyOf(row);
    const flip = (prev: Set<string>) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    };
    if (effectiveDefaultCollapsed) setExpandedTree(flip);
    else setCollapsedTree(flip);
  };

  /**
   * 一键展开 / 收起整棵树。默认收起模式写 expandedTree（存在＝展开），
   * 检索态（自动展开）写 collapsedTree（存在＝收起），两套状态互不串味。
   */
  const allTreeKeys = useMemo(() => [...treeParents], [treeParents]);
  const isTreeKeyOpen = (key: string) =>
    effectiveDefaultCollapsed ? expandedTree.has(key) : !collapsedTree.has(key);
  const allTreeOpen = allTreeKeys.length > 0 && allTreeKeys.every(isTreeKeyOpen);
  const allTreeClosed = allTreeKeys.length > 0 && allTreeKeys.every((key) => !isTreeKeyOpen(key));
  const expandAllTree = () => {
    if (effectiveDefaultCollapsed) setExpandedTree(new Set(allTreeKeys));
    else setCollapsedTree(new Set());
  };
  const collapseAllTree = () => {
    if (effectiveDefaultCollapsed) setExpandedTree(new Set());
    else setCollapsedTree(new Set(allTreeKeys));
  };

  // 有筛选条件或正在按列排序时禁止手动排序：避免只对子集提交完整顺序、或与列排序互相覆盖。
  const sortEnabled = Boolean(sortable) && !columnSort && !hasActiveFilters && !sortSaving;

  const orderOf = (group: string): string[] => sortPreview[group] ?? baseOrderMap.get(group) ?? [];

  const submitSort = async (group: string, ids: string[]) => {
    // 上一个 reorder 未结束时不叠加新请求，避免旧响应覆盖新顺序。
    if (sortBusyRef.current) return;
    sortBusyRef.current = true;
    setSortSaving(true);
    try {
      await api.reorder(ids);
      await sortListQuery.refetch();
      await query.refetch();
      setSortPreview((current) => {
        const next = { ...current };
        delete next[group];
        return next;
      });
      toast.success("排序已保存");
    } catch (error) {
      // 失败回滚：丢弃乐观顺序并重新拉取服务端真实顺序
      setSortPreview((current) => {
        const next = { ...current };
        delete next[group];
        return next;
      });
      await sortListQuery.refetch();
      await query.refetch();
      toast.error(error instanceof Error ? error.message : "排序没有保存成功，已恢复为原来的顺序");
    } finally {
      setSortSaving(false);
      sortBusyRef.current = false;
    }
  };

  const moveRow = (row: T, delta: number) => {
    if (!sortable || !sortEnabled || sortBusyRef.current) return;
    const group = sortGroupKey(row, sortable);
    const ids = orderOf(group);
    const next = swapSortId(ids, row.id, delta);
    if (!next) return;
    setSortPreview((current) => ({ ...current, [group]: next }));
    void submitSort(group, next);
  };

  const beginDrag = (row: T, event: ReactPointerEvent<HTMLButtonElement>) => {
    if (!sortable || !sortEnabled) return;
    event.preventDefault();
    event.currentTarget.setPointerCapture(event.pointerId);
    setDragState({
      pointerId: event.pointerId,
      id: row.id,
      group: sortGroupKey(row, sortable),
      startX: event.clientX,
      startY: event.clientY,
      moved: false,
    });
  };

  const dragOver = (event: ReactPointerEvent<HTMLButtonElement>) => {
    if (!sortable || !dragState || event.pointerId !== dragState.pointerId) return;
    if (!dragState.moved && Math.hypot(event.clientX - dragState.startX, event.clientY - dragState.startY) < 6) {
      return;
    }
    const targetElement = document.elementFromPoint(event.clientX, event.clientY)?.closest("[data-sort-row-id]");
    const targetId = targetElement?.getAttribute("data-sort-row-id");
    if (!targetId || targetId === dragState.id) {
      setDragState((current) => (current ? { ...current, moved: true } : current));
      return;
    }
    const targetRow = displayRows.find((row) => row.id === targetId);
    if (!targetRow || sortGroupKey(targetRow, sortable) !== dragState.group) return;
    const ids = orderOf(dragState.group);
    const targetIndex = ids.indexOf(targetId);
    if (targetIndex < 0) return;
    const next = moveSortIdTo(ids, dragState.id, targetIndex);
    if (!next) return;
    setSortPreview((current) => ({ ...current, [dragState.group]: next }));
    setDragState((current) => (current ? { ...current, moved: true } : current));
  };

  const endDrag = (event: ReactPointerEvent<HTMLButtonElement>) => {
    if (!dragState || event.pointerId !== dragState.pointerId) return;
    const { group, moved } = dragState;
    setDragState(null);
    if (!moved) return;
    const next = sortPreview[group];
    const base = baseOrderMap.get(group) ?? [];
    if (!next || next.join(",") === base.join(",")) {
      setSortPreview((current) => {
        const copy = { ...current };
        delete copy[group];
        return copy;
      });
      return;
    }
    setSortPreview((current) => ({ ...current, [group]: next }));
    void submitSort(group, next);
  };

  const cancelDrag = () => {
    setDragState(null);
    setSortPreview({});
  };

  /**
   * 排序单元格：组内序号 + 拖拽手柄 + 上移/下移。
   * 排序值不在这里编辑，只提交顺序；拖拽使用 Pointer Events，鼠标与触摸都可用。
   */
  const renderSortCell = (row: T) => {
    if (!sortable || !showSortColumn) return null;
    const group = sortGroupKey(row, sortable);
    const ids = orderOf(group);
    const index = ids.indexOf(row.id);
    const fallback =
      sortable.kind === "number"
        ? sortable.orderValue?.(row)
        : Number((sortable.treeCode?.(row) ?? "").slice(-3));
    const seq = sortSequence.get(row.id) ?? fallback;
    const depth =
      sortable.kind === "tree"
        ? Math.max(0, Math.floor((sortable.treeCode?.(row) ?? "").length / 3) - 1)
        : 0;
    const pageIndex = pageRows.findIndex((item) => item.id === row.id);
    const label =
      sortable.kind === "number" && sortable.continuous
        ? pageIndex >= 0
          ? String((page - 1) * size + pageIndex + 1)
          : "--"
        : typeof seq === "number"
          ? Number.isFinite(seq)
            ? String(seq)
            : "--"
          : seq ?? "--";
    const disabledTitle = hasActiveFilters ? "清除搜索与筛选条件后可调整排序" : "排序数据加载中";
    return (
      <td
        style={{ width: sortColumnWidth, minWidth: sortColumnWidth }}
        className={cn(
          "crud-pin-left sticky left-0 z-10 whitespace-nowrap border-r border-b border-line bg-surface px-3 align-middle group-hover:bg-row-hover",
          cellPad,
        )}
      >
        <div className={cn("flex items-center gap-1", !isTreeTable && "justify-end")}>
          {isTreeTable && <span className="shrink-0" style={{ width: depth * 8 }} aria-hidden />}
          {isTreeTable &&
            (treeParents.has(treeKeyOf(row)) ? (
              <button
                type="button"
                aria-label={isNodeOpen(row) ? "收起子节点" : "展开子节点"}
                aria-expanded={isNodeOpen(row)}
                onClick={() => toggleTree(row)}
                className="shrink-0 rounded p-0.5 text-muted hover:bg-sunken hover:text-ink"
              >
                {isNodeOpen(row) ? <ChevronDown size={12} /> : <ChevronRight size={12} />}
              </button>
            ) : (
              <span className="w-[16px] shrink-0" />
            ))}
          <span className="inline-flex h-5 min-w-7 items-center justify-center rounded bg-sunken px-1 text-[11px] tabular-nums text-muted">
            {label}
          </span>
          <span className={cn("flex items-center gap-1", isTreeTable && "ml-auto")}>
            <button
              type="button"
              aria-label="拖拽调整排序"
              title={sortEnabled ? "按住拖拽到同组目标位置" : disabledTitle}
              disabled={!sortEnabled}
              onPointerDown={(event) => beginDrag(row, event)}
              onPointerMove={dragOver}
              onPointerUp={endDrag}
              onPointerCancel={cancelDrag}
              className={cn(
                "touch-none rounded p-1 text-muted transition-colors",
                sortEnabled ? "cursor-grab hover:bg-sunken hover:text-ink" : "cursor-not-allowed opacity-40",
                dragState?.id === row.id && "bg-sunken text-ink",
              )}
            >
              <GripVertical size={13} />
            </button>
            <span className="flex flex-col leading-none">
              <button
                type="button"
                aria-label="上移"
                title={sortEnabled ? "上移一位" : disabledTitle}
                disabled={!sortEnabled || index <= 0}
                onClick={() => moveRow(row, -1)}
                className="rounded p-0.5 text-muted transition-colors hover:bg-sunken hover:text-ink disabled:cursor-not-allowed disabled:opacity-30"
              >
                <ArrowUp size={10} />
              </button>
              <button
                type="button"
                aria-label="下移"
                title={sortEnabled ? "下移一位" : disabledTitle}
                disabled={!sortEnabled || index < 0 || index >= ids.length - 1}
                onClick={() => moveRow(row, 1)}
                className="rounded p-0.5 text-muted transition-colors hover:bg-sunken hover:text-ink disabled:cursor-not-allowed disabled:opacity-30"
              >
                <ArrowDown size={10} />
              </button>
            </span>
          </span>
        </div>
      </td>
    );
  };

  const invalidate = () => {
    queryClient.invalidateQueries({ queryKey: [prefix] });
    void queryClient.invalidateQueries({ queryKey: ["dashboard"] });
  };
  const reload = () => {
    invalidate();
    setReloadTick((tick) => tick + 1);
  };

  /** 表格工具「刷新」：只重取当前表（含排序用的全量列表），不整页重载。 */
  const refreshTable = async () => {
    if (refreshing) return;
    setRefreshing(true);
    try {
      await queryClient.invalidateQueries({ queryKey: [prefix] });
    } finally {
      setRefreshing(false);
    }
  };

  /** 紧凑程度即时生效并记住：面板里没有保存按钮，改完就走。 */
  const changeDensity = (density: TableDensity) => {
    const next = { ...tablePrefs, density };
    setTablePrefs(next);
    writeTablePrefs(tablePrefsKey, next);
  };

  const saveColumnPrefs = () => {
    writeTablePrefs(tablePrefsKey, tablePrefs);
    toast.success("列设置已保存", "下次打开这张表沿用当前列顺序与显示列");
  };

  const resetColumnPrefs = () => {
    // 只重置列，保留用户已经选好的紧凑程度。
    const next: TablePrefs = { density: tablePrefs.density, hidden: [], order: [], widths: {} };
    setTablePrefs(next);
    writeTablePrefs(tablePrefsKey, next);
    toast.success("已恢复默认列");
  };

  /** 行内状态开关：只提交该状态字段，避免把表单里的其它字段一起写回。 */
  const toggleStatus = async (row: T, column: CrudColumn<T>, next: boolean) => {
    if (!column.toggle) return;
    setTogglingId(row.id);
    try {
      await api.modify({ id: row.id, [column.key]: next } as Partial<T>);
      toast.success(`已${next ? "启用" : "停用"}「${itemLabel(row)}」`);
      reload();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : `切换「${itemLabel(row)}」状态失败`);
    } finally {
      setTogglingId(null);
    }
  };

  /**
   * 打开新建表单。`initialValues` 供「在节点下添加子节点」等场景预填父节点与作用域，
   * `note` 把上下文写进弹窗说明，避免用户以为自己点错了按钮。
   */
  const openCreate = (initialValues?: FormValues, note?: string) => {
    // 取消可能仍在途的编辑详情请求，避免旧详情把新建表单顶掉。
    detailRequestRef.current += 1;
    setFormError(null);
    const values: FormValues = { ...defaultsOf(fields) };
    if (scope) values[scope.field] = scopeCreateValue(scope, effectiveScope);
    Object.assign(values, createDefaults ?? {});
    Object.assign(values, initialValues ?? {});
    setEditing({ mode: "create", values, note });
  };

  const openEdit = async (row: T) => {
    const requestId = detailRequestRef.current + 1;
    detailRequestRef.current = requestId;
    setFormError(null);
    try {
      const detail = await api.get(row.id);
      // 用户已点了另一行或新建时，丢弃这次旧响应。
      if (detailRequestRef.current !== requestId) return;
      const source = (detail ?? row) as T;
      setEditing({ mode: "edit", row: source, values: toForm(source) });
    } catch (error) {
      if (detailRequestRef.current !== requestId) return;
      toast.error(error instanceof Error ? error.message : `读取「${itemLabel(row)}」详情失败，请重试`);
    }
  };

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!editing) return;

    const error = validateForm(fields, editing.mode, editing.values);
    if (error) {
      setFormError(error);
      return;
    }

    setSaving(true);
    setFormError(null);
    try {
      const payload = toPayload(editing.values, editing.mode, editing.row);
      if (editing.mode === "create") {
        const created = await api.add(payload);
        if (created && afterCreate) await afterCreate(editing.values, created);
        toast.success("已创建");
      } else if (editing.row) {
        await api.modify({ id: editing.row.id, ...payload });
        toast.success("已保存");
      }
      setEditing(null);
      reload();
    } catch (error) {
      const message =
        error instanceof Error ? error.message : "保存失败，请稍后重试；持续失败请联系管理员";
      setFormError(message);
      toast.error(message);
    } finally {
      setSaving(false);
    }
  };

  const doRemove = async (row: T) => {
    await api.remove(row.id);
    toast.success("已删除");
    if (rows.length === 1 && page > 1) setPage(page - 1);
    reload();
  };

  const remove = async (row: T) => {
    // 删除统一走同一个弹窗：树形实体先查服务端预检，展示真实子孙数量与名单；
    // 非树形实体直接确认。两条路径都要输入审核口令，由 confirmRemove 统一校验。
    setAuditPassword("");
    setAuditError(null);
    if (sortable?.kind !== "tree") {
      setDeleteTarget({ row, loading: false });
      return;
    }

    const requestId = previewRequestRef.current + 1;
    previewRequestRef.current = requestId;
    setDeleteTarget({ row, loading: true });
    try {
      const preview = await api.deletePreview(row.id);
      if (previewRequestRef.current !== requestId) return;
      if (!preview) throw new Error("暂时无法确认这条记录能否删除，请稍后重试");
      setDeleteTarget({ row, preview, loading: false });
    } catch (error) {
      if (previewRequestRef.current !== requestId) return;
      setDeleteTarget({
        row,
        loading: false,
        error: error instanceof Error ? error.message : "删除预检失败，请重试或刷新列表",
      });
    }
  };

  /** 关闭删除弹窗时让在途预检失效，避免响应回来后又把弹窗重新打开。 */
  const closeDelete = () => {
    previewRequestRef.current += 1;
    if (!deleting) {
      setDeleteTarget(null);
      setAuditPassword("");
      setAuditError(null);
    }
  };

  /** 删除确认：先校验审核口令，通过后才真正调用删除接口。 */
  const confirmRemove = async () => {
    if (!deleteTarget || deleteTarget.loading || deleteTarget.error) return;
    if (deleteTarget.preview?.blocked) return;
    setDeleting(true);
    setAuditError(null);
    let verified = false;
    try {
      const result = await verifyAuditPassword(auditPassword);
      verified = true;
      // 服务端决定实际比对了哪种口令，这里只用于提示，不参与判定
      if (result?.pswdKind === "login") {
        toast.info("当前账号未设置审核口令，已按登录口令校验通过");
      }
      await doRemove(deleteTarget.row);
      setDeleteTarget(null);
      setAuditPassword("");
    } catch (error) {
      if (!verified) {
        // 口令错误留在弹窗里，让用户直接改口令重试，不关闭预检结果。
        setAuditError(error instanceof Error ? error.message : "审核口令校验失败");
      } else {
        toast.error(
          error instanceof Error
            ? error.message
            : `删除「${itemLabel(deleteTarget.row)}」失败，服务端未返回具体原因`,
        );
      }
    } finally {
      setDeleting(false);
    }
  };

  /** Enter 立即查询：同时取消在途防抖，避免 350ms 后旧值把即时结果覆盖回去。 */
  const applyKeywordNow = () => {
    cancelKeywordTimer();
    setAppliedKeyword(keyword.trim());
    setPage(1);
  };

  /** 清空关键字并立即重置查询（不等待输入防抖）。 */
  const clearKeyword = () => {
    cancelKeywordTimer();
    setKeyword("");
    setAppliedKeyword("");
    setPage(1);
  };

  /** 切换分组栏；同时回到第一页并丢弃未提交的排序预览。 */
  const selectScope = (value: string | null) => {
    setScopeSelected(value);
    setSortPreview({});
    setPage(1);
  };

  /** 重置全部非关键字筛选（含表头列筛选）。 */
  const clearFilters = () => {
    setFilterValues({});
    setColumnFilters({});
    setPage(1);
  };

  /** 更新单个筛选；空值从状态里删除，避免把 `""` / 空日期当成激活条件。 */
  const updateFilter = (name: string, value: CrudFilterValue) => {
    const dateDef = filters?.find((def) => def.name === name && def.type === "date-range");
    if (dateDef?.type === "date-range" && value && typeof value === "object") {
      if (!isValidDateRange(value, dateDef.precision ?? "date")) {
        toast.error("时间范围不完整或开始时间晚于结束时间，请检查后再查询");
        return;
      }
    }
    setFilterValues((current) => {
      const next = { ...current };
      const emptyRange =
        typeof value === "object" && value !== null && !(value as CrudDateRange).start && !(value as CrudDateRange).end;
      if (value === undefined || value === "" || emptyRange) delete next[name];
      else next[name] = value;
      return next;
    });
    // 与筛选状态同批更新页码，避免先用旧 page + 新条件发一次请求。
    setPage(1);
  };

  /**
   * 更新一列的表头筛选。空白值、两端皆空的区间直接从状态里删除，
   * 否则「清空输入框」会被当成一个激活条件，重置按钮与排序禁用会一直亮着。
   */
  const updateColumnFilter = (key: string, value: ColumnFilterValue | undefined) => {
    setColumnFilters((current) => {
      const next = { ...current };
      if (value === undefined || !isColumnFilterActive(value)) delete next[key];
      else next[key] = value;
      return next;
    });
    setPage(1);
  };

  /** 更新表单字段，并处理 resetOn 声明的依赖字段联动清空。 */
  const setFieldValue = (name: string, value: FormValues[string]) => {
    setEditing((current) =>
      current ? { ...current, values: applyFieldChange(fields, current.values, name, value) } : current,
    );
  };

  const visibleFields = editing ? visibleFieldsOf(fields, editing.mode) : [];
  // 弹窗标题统一由页面标题推导；createLabel 是按钮文案，两者拼在一起会变成
  // 「新建菜单菜单」这种重复，之前就是这样。
  const entityLabel = title.replace(/管理$/, "");

  return (
    <div className="flex min-h-0 flex-1 flex-col">
      {showHeader && (
        <PageHeader
          title={title}
          subtitle={subtitle}
          actions={
            <>
              {toolbarExtra}
              {canCreate && (
                <Button variant="primary" onClick={() => openCreate()}>
                  <Plus size={15} /> {createLabel}
                </Button>
              )}
            </>
          }
        />
      )}

      {tabs && tabs.options.length > 0 && (
        <div
          role="tablist"
          aria-label={tabs.ariaLabel}
          className="mb-4 flex flex-wrap items-center gap-1 border-b border-line"
        >
          <button
            type="button"
            role="tab"
            aria-selected={tabs.selected === null}
            onClick={() => tabs.onSelect(null)}
            className={cn(
              "-mb-px inline-flex items-center border-b-2 px-3 py-2 text-[12.5px] font-medium transition-colors",
              tabs.selected === null
                ? "border-accent text-accent-strong"
                : "border-transparent text-muted hover:text-ink",
            )}
          >
            全部
          </button>
          {tabs.options.map((option) => {
            const active = tabs.selected === option.value;
            return (
              <button
                key={option.value}
                type="button"
                role="tab"
                aria-selected={active}
                onClick={() => tabs.onSelect(option.value)}
                className={cn(
                  "-mb-px inline-flex items-center border-b-2 px-3 py-2 text-[12.5px] font-medium transition-colors",
                  active
                    ? "border-accent text-accent-strong"
                    : "border-transparent text-muted hover:text-ink",
                )}
              >
                {option.label}
              </button>
            );
          })}
        </div>
      )}

      <div className={cn("flex min-h-0 min-w-0 flex-1 flex-col gap-4", (showScope || Boolean(sidePanel)) && "lg:flex-row")}>
        {showScope && scope && (
          <ScopePanel
            scope={scope}
            selected={effectiveScope}
            onSelect={selectScope}
            className="lg:w-[224px] lg:shrink-0"
          />
        )}
        {sidePanel}
        <section
          aria-label={`${title}表格`}
          className={cn(
            "flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden border border-line bg-surface",
            // 全屏用固定层而不是浏览器 Fullscreen API：联邦 iframe 里后者需要宿主授权，
            // 这里只要盖住当前应用即可，Esc 退出。
            fullscreen ? "fixed inset-0 z-[55] rounded-none" : "rounded-[14px] shadow-panel",
          )}
        >
          {/* 搜索 / 筛选区：左边条件可横向滚动，右边「条数 + 表格工具」常驻不滚走。
              表格工具（刷新 / 紧凑程度 / 列设置 / 全屏）由 CrudPage 统一渲染，
              所有列表页保持同一顺序与样式，页面不再各自维护。 */}
          <div className="flex shrink-0 items-center gap-2 border-b border-line bg-sunken/40 px-3 py-2.5">
            <div className="flex min-w-0 flex-1 items-center gap-2 overflow-x-auto">
              <SearchInput
                value={keyword}
                onChange={setKeyword}
                onEnter={applyKeywordNow}
                onEscape={clearKeyword}
                placeholder={keywordPlaceholder(filters, searchPlaceholder)}
                ariaLabel="按关键字搜索"
                className="w-[240px] shrink-0"
              />

              {/* 扩展筛选器：select / boolean / date-range / entity 均由 schema 驱动 */}
              {filters
                ?.filter((f) => f.type !== "keyword")
                .map((def) => (
                  <FilterControl
                    key={def.name}
                    def={def}
                    value={filterValues[def.name]}
                    prefix={prefix}
                    onChange={(value) => updateFilter(def.name, value)}
                  />
                ))}

              {filterBarExtra}

              {/* 列筛选的条件标签：列被列设置隐藏后，表头入口没了，这里仍能看见并在一步内清掉。 */}
              {columnFilterChips.map((chip) => (
                <button
                  key={chip.key}
                  type="button"
                  onClick={() => updateColumnFilter(chip.key, undefined)}
                  title={`清除筛选：${chip.label}`}
                  aria-label={`清除筛选：${chip.label}`}
                  className="inline-flex max-w-[220px] shrink-0 items-center gap-1 rounded-full border border-accent/30 bg-accent-soft px-2 py-0.5 text-[11px] text-accent-strong transition-colors hover:border-accent/50"
                >
                  <span className="truncate">{chip.label}</span>
                  <X size={10} className="shrink-0 opacity-60" />
                </button>
              ))}

              {hasActiveFilters && (
                // 重置紧跟在条件后，只保留惯用的回转箭头图标 + hint（与页面级重置共用同一颗组件）。
                <ResetFiltersButton
                  onReset={() => {
                    clearKeyword();
                    clearFilters();
                  }}
                />
              )}
            </div>

            <div className="flex shrink-0 items-center gap-2.5 border-l border-line/70 pl-3">
              {columnSort && (
                <button
                  type="button"
                  onClick={() => setColumnSort(null)}
                  title="取消列排序，回到页面默认顺序"
                  className="inline-flex max-w-[220px] shrink-0 items-center gap-1 rounded-full border border-accent/30 bg-accent-soft px-2 py-0.5 text-[11px] text-accent-strong transition-colors hover:border-accent/50"
                >
                  {columnSort.direction === "asc" ? <ArrowUp size={10} /> : <ArrowDown size={10} />}
                  <span className="truncate">
                    按「{columns.find((column) => column.key === columnSort.key)?.label ?? columnSort.key}」
                    {columnSort.direction === "asc" ? "升序" : "降序"}
                  </span>
                  <X size={10} className="shrink-0 opacity-60" />
                </button>
              )}
              {isTreeTable && allTreeKeys.length > 0 && (
                <TreeExpandControls
                  allExpanded={allTreeOpen}
                  allCollapsed={allTreeClosed}
                  onExpandAll={expandAllTree}
                  onCollapseAll={collapseAllTree}
                />
              )}
              <TableTools
                columns={businessColumns.map((column) => ({ key: column.key, label: column.label }))}
                prefs={tablePrefs}
                onPrefsChange={setTablePrefs}
                onDensityChange={changeDensity}
                onSave={saveColumnPrefs}
                onReset={resetColumnPrefs}
                onRefresh={() => void refreshTable()}
                refreshing={refreshing}
                fullscreen={fullscreen}
                onToggleFullscreen={() => setFullscreen((current) => !current)}
              />
            </div>
          </div>

          <div ref={tableScrollRef} data-compact-pins={compactPins || undefined} className="crud-table-scroll min-h-0 flex-1 overflow-auto">
              <table aria-label={`${title}列表`} className="w-full min-w-[760px] border-separate border-spacing-0 text-left">
                <thead>
                  <tr className="bg-sunken">
                    {showSortColumn && (
                      <th
                        style={{ width: sortColumnWidth, minWidth: sortColumnWidth }}
                        className={cn(
                          "crud-pin-left sticky left-0 top-0 z-40 whitespace-nowrap border-r border-b border-line bg-sunken px-3 text-left text-[11px] font-semibold text-ink-soft",
                          headPad,
                        )}
                      >
                        排序
                      </th>
                    )}
                    {regularColumns.map((column, index) => {
                      const active = columnSort?.key === column.key ? columnSort.direction : null;
                      const canSort = headerSortEnabled && column.sortable !== false;
                      return (
                        <th
                          key={column.key}
                          aria-sort={
                            canSort
                              ? active === "asc"
                                ? "ascending"
                                : active === "desc"
                                  ? "descending"
                                  : "none"
                              : undefined
                          }
                          style={{
                            width: widthOf(column.key),
                            ...(index === 0 && showSortColumn ? { left: sortColumnWidth } : {}),
                          }}
                          className={cn(
                            // 表头统一左对齐：数字列只让单元格右对齐，标题不跟着跑。
                            "group/head sticky top-0 z-20 whitespace-nowrap border-b border-line-strong bg-sunken px-3 text-left text-[11px] font-semibold text-ink-soft",
                            headPad,
                            // 首列即身份/名称列：无论有无排序列都左固定；与排序列同级，高于普通表头和固定单元格。
                            index === 0 && "crud-pin-left z-40 border-r border-line",
                            index === 0 && !showSortColumn && "left-0",
                          )}
                        >
                          <div className="flex min-w-0 items-center gap-1 pr-1.5">
                            {canSort ? (
                              <button
                                type="button"
                                onClick={() => toggleColumnSort(column)}
                                title={`按「${column.label}」${active === "asc" ? "降序" : "升序"}排列`}
                                className="flex min-w-0 flex-1 items-center justify-between gap-1 rounded px-1 text-left transition-colors hover:text-ink focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent"
                              >
                                <span className="min-w-0 truncate">{column.label}</span>
                                {active === "asc" ? (
                                  <ArrowUp size={11} className="shrink-0 text-accent-strong" />
                                ) : active === "desc" ? (
                                  <ArrowDown size={11} className="shrink-0 text-accent-strong" />
                                ) : (
                                  <ChevronsUpDown
                                    size={11}
                                    // 未激活也常显淡箭头：只在 hover 出现时，用户会以为这一列不能排序。
                                    className="shrink-0 opacity-40 transition-opacity group-hover/head:opacity-100"
                                  />
                                )}
                              </button>
                            ) : (
                              <span className="min-w-0 flex-1 truncate px-1">{column.label}</span>
                            )}
                            {/* 未声明 filter 的列由组件自身返回 null，这里不用分支 */}
                            <ColumnFilterTrigger
                              column={column}
                              value={columnFilters[column.key]}
                              onChange={(value) => updateColumnFilter(column.key, value)}
                              requiredFields={requiredFilterFields}
                            />
                          </div>
                          <span
                            role="separator"
                            aria-orientation="vertical"
                            aria-label={`调整「${column.label}」列宽`}
                            title="拖拽调整列宽，双击恢复自适应"
                            onPointerDown={(event) => {
                              event.preventDefault();
                              event.stopPropagation();
                              const th = event.currentTarget.parentElement;
                              if (!th) return;
                              const startWidth =
                                tablePrefs.widths[column.key] ?? th.getBoundingClientRect().width;
                              event.currentTarget.setPointerCapture(event.pointerId);
                              setResizing({
                                key: column.key,
                                startX: event.clientX,
                                startWidth,
                                width: Math.round(startWidth),
                              });
                            }}
                            onPointerMove={(event) => {
                              setResizing((current) => {
                                if (!current || current.key !== column.key) return current;
                                const width = Math.round(
                                  Math.min(
                                    COLUMN_WIDTH_MAX,
                                    Math.max(
                                      COLUMN_WIDTH_MIN,
                                      current.startWidth + event.clientX - current.startX,
                                    ),
                                  ),
                                );
                                return width === current.width ? current : { ...current, width };
                              });
                            }}
                            onPointerUp={(event) => {
                              if (event.currentTarget.hasPointerCapture(event.pointerId)) {
                                event.currentTarget.releasePointerCapture(event.pointerId);
                              }
                              if (resizing?.key === column.key) {
                                changeColumnWidth(column.key, resizing.width);
                              }
                              setResizing(null);
                            }}
                            onPointerCancel={() => setResizing(null)}
                            onDoubleClick={(event) => {
                              event.stopPropagation();
                              changeColumnWidth(column.key, undefined);
                            }}
                            className="absolute right-0 top-0 z-20 h-full w-1.5 cursor-col-resize touch-none select-none hover:bg-accent/40"
                          />
                        </th>
                      );
                    })}
                    {toggleColumns.map((column, index) => (
                      <th
                        key={column.key}
                        style={{ right: toggleRight(index), width: TOGGLE_COLUMN_WIDTH, minWidth: TOGGLE_COLUMN_WIDTH }}
                        className={cn(
                          "crud-pin-right sticky top-0 z-40 whitespace-nowrap border-l border-b border-line bg-sunken px-3 text-left text-[11px] font-semibold text-ink-soft",
                          headPad,
                          PIN_RIGHT_SHADOW,
                        )}
                      >
                        {/* 开关列是右固定的状态列，同样要能筛：这一列以前只有标题，漏斗进不来。 */}
                        <div className="flex min-w-0 items-center gap-1">
                          <span className="min-w-0 truncate">{column.label}</span>
                          <ColumnFilterTrigger
                            column={column}
                            value={columnFilters[column.key]}
                            onChange={(value) => updateColumnFilter(column.key, value)}
                            requiredFields={requiredFilterFields}
                          />
                        </div>
                      </th>
                    ))}
                    {showActions && (
                      <th
                        ref={actionHeadRef}
                        style={{ width: ACTION_COLUMN_WIDTH }}
                        className={cn(
                          "crud-pin-right sticky right-0 top-0 z-40 whitespace-nowrap border-l border-b border-line bg-sunken px-3 text-left text-[11px] font-semibold text-ink-soft",
                          headPad,
                          PIN_RIGHT_SHADOW,
                        )}
                      >
                        操作
                      </th>
                    )}
                  </tr>
                </thead>
                <tbody>
                  {query.isLoading || query.isError || rows.length === 0 ? (
                    <tr>
                      <td
                        colSpan={Number(showSortColumn) + dataColumns.length + toggleColumns.length + Number(showActions)}
                        className="border-b border-line px-3 py-2"
                      >
                        <div className="flex min-h-[240px] items-center justify-center">
                          {query.isLoading ? (
                            <LoadingBlock />
                          ) : query.isError ? (
                            <ErrorBlock
                              title="列表加载失败"
                              error={
                                query.error instanceof Error
                                  ? query.error
                                  : new Error("操作没有成功，也没有给出原因；请确认登录是否已过期，稍后再试。")
                              }
                              onRetry={() => void query.refetch()}
                            />
                          ) : (
                            <EmptyState
                              title={hasActiveFilters || activeScopeLabel ? "没有匹配的记录" : "暂无数据"}
                              description={
                                hasActiveFilters
                                  ? [
                                      appliedKeyword ? `关键字「${appliedKeyword}」` : null,
                                      hasActiveFilterValues(filters, filterValues) ? "当前筛选条件" : null,
                                      activeScopeLabel ? `分组「${activeScopeLabel}」` : null,
                                    ]
                                      .filter(Boolean)
                                      .join("与") + "下没有记录；可清空关键字、重置筛选或切换到「全部」。"
                                  : activeScopeLabel
                                    ? `分组「${activeScopeLabel}」下还没有记录；可以切到「全部」查看其它分组，或在这里直接新建。`
                                    : emptyDescription ??
                                      "暂时没有查到记录。可能数据还没产生，也可能你的账号没有查看这类数据的权限。"
                              }
                              action={
                                activeScopeLabel ? (
                                  <Button variant="secondary" onClick={() => selectScope(null)}>
                                    查看全部分组
                                  </Button>
                                ) : undefined
                              }
                            />
                          )}
                        </div>
                      </td>
                    </tr>
                  ) : visibleRows.map((row) => (
                    <tr
                      key={row.id}
                      data-sort-row-id={row.id}
                      aria-selected={onRowSelect ? selectedRowId === row.id : undefined}
                      onClick={onRowSelect ? () => onRowSelect(row) : undefined}
                      onKeyDown={
                        onRowSelect
                          ? (event) => {
                              if (event.target !== event.currentTarget) return;
                              if (event.key === "Enter" || event.key === " ") {
                                event.preventDefault();
                                onRowSelect(row);
                              }
                            }
                          : undefined
                      }
                      tabIndex={onRowSelect ? 0 : undefined}
                      className={cn(
                        "group transition-colors duration-150 hover:bg-row-hover",
                        dragState?.id === row.id && "bg-sunken/70 opacity-70",
                        onRowSelect && "cursor-pointer outline-none focus-visible:bg-accent-soft/60",
                        selectedRowId === row.id && "bg-accent-soft/70 hover:bg-accent-soft",
                      )}
                    >
                      {renderSortCell(row)}
                      {dataColumns.map(({ column, pinnedLeft, right }) => {
                        const text = (row as Record<string, unknown>)[column.key];
                        return (
                      <td
                        key={column.key}
                        style={{
                          // 表头与单元格共用同一列宽偏好，避免只有表头变宽、内容列不动。
                          width: right !== undefined ? TOGGLE_COLUMN_WIDTH : widthOf(column.key),
                          ...(right !== undefined ? { minWidth: TOGGLE_COLUMN_WIDTH } : {}),
                          ...(right !== undefined ? { right } : {}),
                          ...(pinnedLeft && showSortColumn ? { left: sortColumnWidth } : {}),
                        }}
                        className={cn(
                          "border-b border-line/80 px-3 align-middle text-[12.5px] text-ink-soft",
                          cellPad,
                          (column.align === "right" || column.type === "number") && "text-right tabular-nums",
                          pinnedLeft && "crud-pin-left sticky z-[15] border-r border-line bg-surface group-hover:bg-row-hover",
                          pinnedLeft && !showSortColumn && "left-0",
                              right !== undefined &&
                                cn(
                                  "crud-pin-right sticky z-[15] border-l border-line bg-surface group-hover:bg-row-hover",
                                  PIN_RIGHT_SHADOW,
                                ),
                              column.className,
                            )}
                          >
                            {column.toggle ? (
                              <Switch
                                checked={Boolean(text)}
                                disabled={togglingId === row.id}
                                label={
                                  Boolean(text)
                                    ? column.toggle.labels?.on ?? "启用"
                                    : column.toggle.labels?.off ?? "停用"
                                }
                                onChange={(next) => void toggleStatus(row, column, next)}
                              />
                            ) : column.render ? (
                              column.render(row) // 自定义 render 自己决定
                            ) : (
                              <span
                                className={cn(
                                  column.truncate && "block truncate",
                                  column.truncate && (column.truncateClassName ?? "max-w-[320px]"),
                                )}
                                title={column.truncate && text !== null && text !== undefined ? String(text) : undefined}
                              >
                                <CellValue
                                  value={text}
                                  type={column.type}
                                  booleanLabels={column.booleanLabels}
                                />
                              </span>
                            )}
                          </td>
                        );
                      })}
                      {showActions && (
                        <td
                          style={{ width: ACTION_COLUMN_WIDTH }}
                          className={cn(
                            "crud-pin-right sticky right-0 z-[15] whitespace-nowrap border-l border-b border-line bg-surface px-3 text-right group-hover:bg-row-hover",
                            actionCellPad,
                            PIN_RIGHT_SHADOW,
                          )}
                        >
                          <div className="flex items-center justify-end gap-1.5">
                            {rowActions?.(row, {
                              reload,
                              openCreate,
                              setFilter: updateFilter,
                              setScope: selectScope,
                              remove,
                              canCreate,
                            })}
                            {canEdit && (
                              // 操作列只放图标 + hint：文字按钮在窄屏会把操作列撑到 300px 以上，
                              // 挤压开关列固定位置；完整含义交给 title / aria-label。
                              <button
                                type="button"
                                onClick={() => void openEdit(row)}
                                aria-label={`编辑「${itemLabel(row)}」`}
                                title={`编辑「${itemLabel(row)}」`}
                                className="inline-flex size-7 items-center justify-center rounded-md border border-transparent text-muted transition-colors hover:bg-sunken hover:text-ink"
                              >
                                <SquarePen size={14} />
                              </button>
                            )}
                            {canDelete && (
                              <button
                                type="button"
                                onClick={() => void remove(row)}
                                aria-label={`删除「${itemLabel(row)}」`}
                                title={`删除「${itemLabel(row)}」`}
                                className="inline-flex size-7 items-center justify-center rounded-md border border-transparent text-danger transition-colors hover:bg-danger-soft"
                              >
                                <Trash2 size={14} />
                              </button>
                            )}
                          </div>
                        </td>
                      )}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

          {/* 分页固定在卡片底部，不随表格区滚动；树形表整棵树常驻，不分页 */}
          {/* 分页固定在卡片底部，不随表格区滚动；树形表整棵树常驻，不分页。
              条数只在这里出现一次，左上角工具栏不再重复显示「共 N 条」。 */}
          {!isTreeTable ? (
            <div className="shrink-0">
              <Pagination
                page={page}
                size={size}
                total={total}
                onChange={setPage}
                onSizeChange={(next) => {
                  setSize(next);
                  setPage(1);
                }}
              />
            </div>
          ) : (
            <div className="flex shrink-0 items-center justify-between gap-3 border-t border-line px-4 py-2.5">
              <div className="text-[12px] text-muted">
                共 <span className="tnum text-ink-soft">{total}</span> 条
              </div>
            </div>
          )}
        </section>
        {footerPanel}
      </div>

      <Modal
        open={Boolean(editing)}
        onClose={() => setEditing(null)}
        title={editing?.mode === "create" ? `新建${entityLabel}` : `编辑${entityLabel}`}
        description={
          editing?.mode === "edit" && editing.row
            ? `ID ${editing.row.id}；只提交表单里可见的字段。`
            : editing?.note ?? "带 * 的字段为必填项。"
        }
        dismissable={false}
        footer={
          <>
            <Button variant="ghost" onClick={() => setEditing(null)} disabled={saving}>
              取消
            </Button>
            <Button variant="primary" onClick={submit} disabled={saving}>
              {saving ? "保存中…" : "保存"}
            </Button>
          </>
        }
      >
        <form onSubmit={submit} className="grid grid-cols-2 gap-3.5">
          {visibleFields.map((field, index) => {
            const inputId = `${formId}-${fieldKey(field, index)}`;
            const value = editing?.values[field.name];
            const options = resolveFieldOptions(field, editing?.values ?? {}, editing?.mode ?? "create");
            const current = String(value ?? "");
            // 停用主体不在下拉里出现，唯一例外是它正是这条记录已保存的值（见 selectableOptions）。
            const shownOptions = selectableOptions(options, current);
            // 已保存但已删除 / 不在当前候选里的值也必须留在下拉中，否则 Select 会静默丢值。
            const staleOption =
              current && !shownOptions.some((option) => option.value === current) ? current : null;
            // 规范：固定枚举 0–1 个不渲染控件，2–5 个用按钮组，≥6 仍用下拉。
            const useOptionButtons =
              field.type === "select" &&
              field.fixedOptions &&
              !staleOption &&
              shownOptions.length >= 2 &&
              shownOptions.length <= 5;
            const staticOption =
              field.type === "select" && field.fixedOptions && !staleOption && shownOptions.length <= 1;
            return (
              <div key={fieldKey(field, index)} className={field.span === 2 || field.type === "textarea" ? "col-span-2" : ""}>
                <Field
                  label={field.label}
                  htmlFor={field.render || field.type === "switch" || useOptionButtons || staticOption ? undefined : inputId}
                  required={field.required}
                  hint={field.hint}
                >
                  {field.render ? (
                    field.render(
                      current,
                      (next) => setFieldValue(field.name, next),
                      editing?.values ?? {},
                      editing?.mode ?? "create",
                    )
                  ) : field.type === "switch" ? (
                    <div className="flex h-9 items-center">
                      <Switch
                        checked={Boolean(value)}
                        disabled={field.disabled}
                        onChange={(checked) => setFieldValue(field.name, checked)}
                        label={Boolean(value) ? "启用" : "停用"}
                      />
                    </div>
                  ) : staticOption ? (
                    <div className="flex h-9 items-center text-[13px] text-ink-soft">
                      {options[0]?.label ?? "无"}
                    </div>
                  ) : useOptionButtons ? (
                    <OptionButtons
                      ariaLabel={field.label}
                      value={current}
                      onChange={(next) => setFieldValue(field.name, next)}
                      disabled={field.disabled}
                      options={shownOptions}
                    />
                  ) : field.type === "select" ? (
                    <Select
                      id={inputId}
                      value={current}
                      onChange={(event) => setFieldValue(field.name, event.target.value)}
                      required={field.required}
                      disabled={field.disabled}
                    >
                      <option value="">请选择</option>
                      {staleOption && (
                        <option value={staleOption}>{staleOption}（当前值，已不在可选列表）</option>
                      )}
                      {shownOptions.map((option) => (
                        <option key={option.value} value={option.value}>
                          {optionLabel(option)}
                        </option>
                      ))}
                    </Select>
                  ) : field.type === "textarea" ? (
                    <Textarea
                      id={inputId}
                      value={current}
                      placeholder={field.placeholder}
                      disabled={field.disabled}
                      onChange={(event) => setFieldValue(field.name, event.target.value)}
                    />
                  ) : (
                    <Input
                      id={inputId}
                      type={field.type === "password" ? "password" : field.type === "number" ? "number" : "text"}
                      value={current}
                      placeholder={field.placeholder}
                      required={field.required}
                      disabled={field.disabled}
                      autoComplete={field.type === "password" ? "new-password" : "off"}
                      onChange={(event) => setFieldValue(field.name, event.target.value)}
                    />
                  )}
                </Field>
              </div>
            );
          })}
          {formError && (
            <div role="alert" className="col-span-2 rounded-lg border border-danger/30 bg-danger-soft px-3 py-2 text-[12px] text-danger">
              {formError}
            </div>
          )}
          <button type="submit" className="hidden" />
        </form>
      </Modal>

      <Modal
        open={Boolean(deleteTarget)}
        onClose={closeDelete}
        title={`删除${entityLabel}`}
        description={
          deleteTarget
            ? `确定删除「${itemLabel(deleteTarget.row)}」？此操作不可撤销。`
            : undefined
        }
        footer={
          <>
            <Button variant="ghost" onClick={closeDelete} disabled={deleting}>
              取消
            </Button>
            <Button
              variant="danger"
              onClick={confirmRemove}
              disabled={
                deleting ||
                !auditPassword.trim() ||
                Boolean(deleteTarget?.loading) ||
                Boolean(deleteTarget?.error) ||
                Boolean(deleteTarget?.preview?.blocked)
              }
            >
              {deleting ? "删除中…" : "删除"}
            </Button>
          </>
        }
      >
        {deleteTarget?.loading && (
          <div className="rounded-lg border border-line bg-sunken px-3 py-2 text-[12.5px] text-muted">
            正在检查子节点…
          </div>
        )}
        {deleteTarget?.error && (
          <div className="rounded-lg border border-danger/30 bg-danger-soft px-3 py-2 text-[12.5px] text-danger">
            删除预检失败：{deleteTarget.error}
          </div>
        )}
        {deleteTarget && !deleteTarget.loading && !deleteTarget.error && deleteTarget.preview && (
          <div className="space-y-2.5">
            {deleteTarget.preview.blocked ? (
              <div className="rounded-lg border border-danger/30 bg-danger-soft px-3 py-2 text-[12.5px] leading-relaxed text-danger">
                无法删除：{deleteTarget.preview.blockReason}
              </div>
            ) : deleteTarget.preview.count > 0 ? (
              <>
                <div className="rounded-lg border border-line bg-sunken px-3 py-2 text-[12.5px] text-ink">
                  将同时删除 {deleteTarget.preview.count} 个子节点，它们也会一并移除。
                </div>
                <div className="max-h-40 overflow-auto rounded-lg border border-line px-3 py-2 text-[12px] leading-relaxed text-muted">
                  {deleteTarget.preview.items.map((item) => item.name).join("、")}
                </div>
              </>
            ) : (
              <div className="rounded-lg border border-line bg-sunken px-3 py-2 text-[12.5px] text-muted">
                该节点没有子节点，删除后同父节点下的后续兄弟会自动前移。
              </div>
            )}
          </div>
        )}
        {deleteTarget && !deleteTarget.loading && !deleteTarget.error && (
          <div className={deleteTarget.preview ? "mt-3.5" : ""}>
            {!deleteTarget.preview && (
              <div className="mb-3 rounded-lg border border-line bg-sunken px-3 py-2 text-[12.5px] text-muted">
                删除后该记录不可恢复。
              </div>
            )}
            <AuditPasswordField
              value={auditPassword}
              onChange={setAuditPassword}
              error={auditError ?? undefined}
              disabled={deleting || Boolean(deleteTarget.preview?.blocked)}
              autoFocus
            />
          </div>
        )}
      </Modal>
    </div>
  );
}
