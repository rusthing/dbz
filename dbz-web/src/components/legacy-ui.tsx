/**
 * 旧 dbz 页面 props 到 kit 的迁移边界。
 * 这里不依赖旧组件库：Button/Input/Select/Switch/Badge/Modal/Toast/Confirm
 * 均来自统一 kit；仅保留领域页仍在使用的调用形状。
 */
import {
  Children, cloneElement, createContext, isValidElement, useContext, useEffect,
  useMemo, useRef, useState, type CSSProperties, type ChangeEvent,
  type InputHTMLAttributes, type KeyboardEvent as ReactKeyboardEvent,
  type ReactNode, type SelectHTMLAttributes, type TextareaHTMLAttributes,
} from "react";
import dayjs, { type Dayjs } from "dayjs";
import { AlertTriangle, CheckCircle2, Info, LoaderCircle, Search, X } from "lucide-react";
import {
  Badge as KitBadge, Button as KitButton, Checkbox as KitCheckbox,
  Input as KitInput, Select as KitSelect, Switch as KitSwitch,
  Textarea as KitTextarea,
} from "@/components/ui/primitives";
import { Modal as KitModal, Drawer as KitDrawer, useConfirm, useToast } from "@/components/ui/overlay";
import { cn } from "@/lib/utils";

type AnyRecord = Record<string, any>;
type Variant = "primary" | "secondary" | "ghost" | "danger" | "soft";

export function Button({
  type = "default", size = "middle", danger, loading, icon, children, className,
  htmlType = "button", block, ...rest
}: AnyRecord) {
  const variant: Variant = danger ? "danger" : type === "primary" ? "primary" : type === "text" || type === "link" ? "ghost" : "secondary";
  return (
    <KitButton
      type={htmlType} variant={variant} loading={loading} icon={icon}
      size={size === "small" ? "sm" : "md"}
      className={cn("dbz-btn", type === "primary" && "dbz-btn-primary", danger && "dbz-btn-danger", variant === "primary" && "dbz-btn-primary", variant === "danger" && "dbz-btn-danger", type === "link" && "h-auto px-1 py-0 text-accent", block && "w-full", className)}
      {...rest}
    >{children}</KitButton>
  );
}

interface LegacyInputProps extends Omit<InputHTMLAttributes<HTMLInputElement>, "size" | "prefix" | "onChange"> {
  allowClear?: boolean;
  prefix?: ReactNode;
  addonBefore?: ReactNode;
  size?: string;
  onChange?: (event: ChangeEvent<HTMLInputElement>) => void;
  onPressEnter?: (event: ReactKeyboardEvent<HTMLInputElement>) => void;
  [key: string]: any;
}

export function Input({
  allowClear: _allowClear, prefix, addonBefore: _addonBefore, className, size: _size,
  onPressEnter, onClear: _onClear, bordered: _bordered, loading: _loading, ...rest
}: Omit<LegacyInputProps, "size"> & { size?: number | string }) {
  if (prefix || onPressEnter) {
    return (
      <div className="relative inline-flex w-full items-center">
        {prefix && <span className="pointer-events-none absolute left-2.5 text-muted">{prefix}</span>}
        <KitInput
          className={cn(prefix ? "pl-8" : false, className)}
          onKeyDown={(event) => { if (event.key === "Enter" && !event.nativeEvent.isComposing) onPressEnter?.(event); rest.onKeyDown?.(event); }}
          {...rest}
        />
      </div>
    );
  }
  return <KitInput className={className} {...rest} />;
}

Input.Password = function Password({ onPressEnter, onKeyDown, size: _size, allowClear: _allowClear, bordered: _bordered, loading: _loading, ...props }: Omit<LegacyInputProps, "size"> & { size?: number | string }) {
  const [show, setShow] = useState(false);
  return (
    <div className="relative">
      <KitInput
        type={show ? "text" : "password"} {...props}
        onKeyDown={(event) => {
          if (event.key === "Enter" && !event.nativeEvent.isComposing) onPressEnter?.(event);
          onKeyDown?.(event);
        }}
        className={cn("pr-10", props.className)}
      />
      <button type="button" aria-label={show ? "隐藏口令" : "显示口令"} onClick={() => setShow((v) => !v)} className="absolute right-1 top-1/2 flex h-7 w-8 -translate-y-1/2 items-center justify-center rounded text-[11px] text-muted hover:bg-sunken">
        {show ? "隐藏" : "显示"}
      </button>
    </div>
  );
};
Input.TextArea = function TextArea({ rows = 3, maxLength, showCount: _showCount, status: _status, autoSize: _autoSize, ...props }: Omit<TextareaHTMLAttributes<HTMLTextAreaElement>, "rows"> & { rows?: number; showCount?: boolean; status?: string; autoSize?: unknown }) {
  return <KitTextarea rows={rows} maxLength={maxLength} {...props} />;
};
Input.Search = function SearchInput({ onSearch, enterButton: _enterButton, allowClear, value, onChange, size: _size, prefix: _prefix, onClear, bordered: _bordered, loading: _loading, ...props }: LegacyInputProps & { onSearch?: (value: string) => void; enterButton?: ReactNode }) {
  return (
    <div className="relative inline-flex items-center">
      <Search size={14} className="pointer-events-none absolute left-2.5 text-muted" />
      <KitInput
        value={value} onChange={onChange} {...props}
        onKeyDown={(event) => { if (event.key === "Enter") onSearch?.(event.currentTarget.value); }}
        className={cn("pl-8", allowClear && value ? "pr-8" : false, props.className)}
      />
      {allowClear && value ? <button type="button" aria-label="清空" className="absolute right-2 text-muted" onClick={() => { onChange?.({ target: { value: "" } } as ChangeEvent<HTMLInputElement>); onClear?.(); }}><X size={13} /></button> : null}
    </div>
  );
};

export function InputNumber({ value, onChange, min, max, style, ...rest }: { value?: number | null; onChange?: (value: number | null) => void; min?: number; max?: number; style?: CSSProperties; [key: string]: any }) {
  return <KitInput type="number" value={value ?? ""} min={min} max={max} style={style} onChange={(event) => onChange?.(event.target.value === "" ? null : Number(event.target.value))} {...rest} />;
}

interface LegacySelectProps<T = any> extends Omit<SelectHTMLAttributes<HTMLSelectElement>, "value" | "onChange" | "size"> {
  value?: unknown;
  onChange?: (value: T | undefined) => void;
  options?: Array<{ value: unknown; label: ReactNode; hint?: string; disabled?: boolean } | string | number>;
  allowClear?: boolean;
  mode?: "multiple" | "tags";
  showSearch?: boolean;
  optionFilterProp?: string;
  maxTagCount?: unknown;
  popupMatchSelectWidth?: boolean;
  optionRender?: (option: { value: unknown; data: Record<string, any> }) => ReactNode;
  [key: string]: any;
}

export function Select<T = any>({
  value, onChange, options = [], allowClear, placeholder, mode, className, style,
  showSearch: _showSearch, optionFilterProp: _optionFilterProp, maxTagCount: _maxTagCount,
  popupMatchSelectWidth: _popupMatchSelectWidth, optionRender: _optionRender,
  notFoundContent: _notFoundContent, bordered: _bordered, loading: _loading, ...rest
}: LegacySelectProps<T>) {
  const multiple = mode === "multiple";
  const normalized = Array.isArray(value) ? value : value ?? "";
  const selectOptions: AnyRecord[] = options.map((option) => typeof option === "object" && option !== null ? option as AnyRecord : { value: option, label: String(option) });
  const values = Array.isArray(normalized) ? normalized.map(String) : [];
  const update = (raw: string | string[]) => {
    if (multiple) onChange?.((Array.isArray(raw) ? raw : []) as T);
    else {
      if (raw === "") { onChange?.(undefined); return; }
      const hit = selectOptions.find((option: AnyRecord) => String(option.value) === raw);
      onChange?.((hit ? hit.value : raw) as T);
    }
  };
  if (multiple) {
    return (
      <select multiple value={values} onChange={(event) => update(Array.from(event.target.selectedOptions, (option) => option.value))} className={cn("min-h-24 w-full rounded-lg border border-line-strong bg-surface p-2 text-[13px] text-ink", className)} style={style} {...rest}>
        {selectOptions.map((option: AnyRecord) => <option key={String(option.value)} value={String(option.value)}>{option.label}</option>)}
      </select>
    );
  }
  return (
    <div className={cn("dbz-select relative", className)} style={style}>
      <KitSelect value={String(normalized)} onChange={(event) => update(event.target.value)} {...rest}>
        <option value="">{placeholder ?? (allowClear ? "全部" : "请选择")}</option>
        {selectOptions.map((option: AnyRecord) => <option key={String(option.value)} value={String(option.value)} disabled={option.disabled}>{option.label}{option.hint ? ` · ${option.hint}` : ""}</option>)}
      </KitSelect>
    </div>
  );
}

export function AutoComplete({ value, onChange, options = [], filterOption: _filterOption, ...rest }: AnyRecord) {
  const id = rest.id ?? "dbz-autocomplete";
  return (
    <>
      <KitInput list={`${id}-list`} value={value ?? ""} onChange={(event) => onChange?.(event.target.value)} {...rest} />
      <datalist id={`${id}-list`}>{options.map((option: AnyRecord, index: number) => <option key={index} value={typeof option === "string" ? option : option.value} />)}</datalist>
    </>
  );
}

export function Checkbox({ checked, onChange, children, label, disabled, ...rest }: { checked?: boolean; onChange?: (event: { target: { checked: boolean } }) => void; children?: ReactNode; label?: ReactNode; disabled?: boolean; [key: string]: any }) {
  return <KitCheckbox checked={Boolean(checked)} disabled={disabled} onChange={(next) => onChange?.({ target: { checked: next } })} label={children ?? label} {...rest} />;
}

const RadioContext = createContext<{ value: unknown; onChange?: (value: unknown) => void } | null>(null);
export function Radio({ value, checked, onChange, children, ...rest }: AnyRecord) {
  const group = useContext(RadioContext);
  const active = group ? group.value === value : checked;
  return (
    <label className="inline-flex cursor-pointer items-start gap-2 text-[13px] text-ink-soft">
      <input type="radio" className="mt-1 accent-[var(--color-accent)]" checked={Boolean(active)} disabled={rest.disabled} onChange={(event) => { if (group) group.onChange?.(value); else onChange?.(event); }} />
      <span>{children}</span>
    </label>
  );
}
Radio.Button = Radio;
Radio.Group = function RadioGroup({ value, onChange, children, options, ...rest }: { value?: unknown; onChange?: (event: { target: { value: unknown } }) => void; children?: ReactNode; options?: Array<{ value: unknown; label: ReactNode; disabled?: boolean }>; [key: string]: any }) {
  return (
    <RadioContext.Provider value={{ value, onChange: (next) => onChange?.({ target: { value: next } }) }}>
      <div className={cn("flex flex-col gap-2", rest.className)}>
        {options ? options.map((option: AnyRecord) => <Radio key={String(option.value)} value={option.value} disabled={option.disabled}>{option.label}</Radio>) : children}
      </div>
    </RadioContext.Provider>
  );
};

export function Switch({ checked, onChange, disabled, loading, size: _size, checkedChildren, unCheckedChildren, ...rest }: { checked?: boolean; onChange?: (checked: boolean) => void; disabled?: boolean; loading?: boolean; size?: string; checkedChildren?: ReactNode; unCheckedChildren?: ReactNode; [key: string]: any }) {
  return <span className="dbz-switch inline-flex"><KitSwitch checked={Boolean(checked)} onChange={(next) => onChange?.(next)} disabled={disabled || loading} size="sm" onText={typeof checkedChildren === "string" ? checkedChildren : undefined} offText={typeof unCheckedChildren === "string" ? unCheckedChildren : undefined} {...rest} /></span>;
}

const tones: Record<string, "neutral" | "accent" | "success" | "warn" | "danger" | "info" | "violet"> = {
  success: "success", error: "danger", warning: "warn", processing: "info", blue: "info",
  purple: "violet", gold: "warn", orange: "warn", default: "neutral",
};
export function Badge({ status, text, children, ...rest }: AnyRecord) {
  const tone = status === "error" ? "danger" : status === "warning" ? "warn" : status === "success" ? "success" : "info";
  return <KitBadge tone={tone} {...rest}>{text ?? children}</KitBadge>;
}

export function Tag({ color, children, className, onClick, icon, bordered: _bordered, ...rest }: AnyRecord) {
  return (
    <span className="inline-flex" onClick={onClick} {...rest}>
      <KitBadge tone={tones[color] ?? "neutral"} className={cn("dbz-tag", onClick && "cursor-pointer", className)} dot={false}>{icon}{children}</KitBadge>
    </span>
  );
}

export function Alert({ type = "info", message, description, action, showIcon: _showIcon, icon, className, ...rest }: AnyRecord) {
  const tone = type === "error" ? "danger" : type === "warning" ? "warn" : type === "success" ? "success" : "info";
  const Icon = type === "error" || type === "warning" ? AlertTriangle : type === "success" ? CheckCircle2 : Info;
  return (
    <div className={cn("dbz-alert flex items-start gap-2 rounded-lg border border-line bg-sunken px-3 py-2.5 text-[12px]", className)} role={type === "error" ? "alert" : undefined} {...rest}>
      <span className={cn("mt-0.5", tone === "danger" ? "text-danger" : tone === "warn" ? "text-warn" : "text-info")}>{icon ?? <Icon size={14} />}</span>
      <div className="min-w-0 flex-1">
        {message && <p className="font-medium text-ink">{message}</p>}
        {description && <div className="mt-1 leading-relaxed text-muted">{description}</div>}
      </div>
      {action && <div className="shrink-0">{action}</div>}
    </div>
  );
}

export function Card({ children, className, variant: _variant, bordered: _bordered, ...rest }: AnyRecord) {
  return <section className={cn("dbz-card flex min-h-0 flex-1 flex-col rounded-[14px] border border-line bg-surface p-4 shadow-panel", className)} {...rest}>{children}</section>;
}

export function Space({ children, direction = "horizontal", size = 8, wrap, style, className, ...rest }: AnyRecord) {
  return <div className={cn("flex", direction === "vertical" ? "flex-col" : "flex-row items-center", wrap && "flex-wrap", className)} style={{ gap: size, ...style }} {...rest}>{children}</div>;
}

export const Typography = {
  Text: ({ type, strong, children, className, ...rest }: AnyRecord) => <span className={cn(type === "secondary" ? "text-muted" : type === "danger" ? "text-danger" : "text-ink", strong && "font-semibold", className)} {...rest}>{children}</span>,
  Paragraph: ({ type, children, className, ...rest }: AnyRecord) => <p className={cn("leading-relaxed", type === "secondary" ? "text-muted" : "text-ink-soft", className)} {...rest}>{children}</p>,
  Title: ({ level = 1, children, className, ...rest }: AnyRecord) => { const TagName = `h${Math.min(6, Math.max(1, level))}` as "h1"; return <TagName className={cn("font-semibold text-ink", level <= 3 ? "text-[18px]" : "text-[14px]", className)} {...rest}>{children}</TagName>; },
};

export function Tooltip({ title, children, mouseEnterDelay: _mouseEnterDelay, styles: _styles, placement: _placement }: AnyRecord) {
  const [open, setOpen] = useState(false);
  if (!title) return <>{children}</>;
  return (
    <span
      className="relative inline-flex"
      onMouseEnter={() => setOpen(true)}
      onMouseLeave={() => setOpen(false)}
      onFocus={() => setOpen(true)}
      onBlur={() => setOpen(false)}
    >
      {children}
      {open && (
        <span role="tooltip" className="dbz-tooltip absolute bottom-full left-0 z-50 mb-1 block w-max max-w-[380px] rounded-lg border border-line bg-surface p-2.5 text-left text-[12px] font-normal leading-relaxed text-ink-soft shadow-float">
          {title}
        </span>
      )}
    </span>
  );
}

export function Popover({ content, title, children, trigger: _trigger, mouseEnterDelay: _mouseEnterDelay, styles: _styles, placement: _placement, ...rest }: AnyRecord) {
  const [open, setOpen] = useState(false);
  return (
    <span className="relative inline-flex" onMouseEnter={() => setOpen(true)} onMouseLeave={() => setOpen(false)} onFocus={() => setOpen(true)} onBlur={() => setOpen(false)} {...rest}>
      {children}
      {open && <span role="tooltip" className="dbz-popover absolute left-0 top-full z-40 mt-1 block w-[min(380px,80vw)] rounded-lg border border-line bg-surface p-3 text-left shadow-float">{title && <span className="mb-1 block text-[12.5px] font-semibold text-ink">{title}</span>}{content}</span>}
    </span>
  );
}

export function Tabs({ items = [], activeKey, defaultActiveKey, onChange, ...rest }: AnyRecord) {
  const [inner, setInner] = useState(defaultActiveKey ?? items[0]?.key);
  const current = activeKey ?? inner;
  const item = items.find((entry: AnyRecord) => entry.key === current);
  return (
    <div className={cn("flex min-h-0 flex-1 flex-col", rest.className)}>
      <div role="tablist" className="flex shrink-0 gap-1 border-b border-line">
        {items.map((entry: AnyRecord) => <button key={entry.key} role="tab" aria-selected={entry.key === current} className={cn("border-b-2 px-3 py-2 text-[12.5px]", entry.key === current ? "border-accent font-medium text-accent" : "border-transparent text-muted hover:text-ink")} onClick={() => { setInner(entry.key); onChange?.(entry.key); }}>{entry.label}</button>)}
      </div>
      <div className="min-h-0 flex-1 overflow-auto pt-3">{item?.children}</div>
    </div>
  );
}

export function Descriptions({ items = [], column = 2, size: _size, ...rest }: AnyRecord) {
  return <dl className={cn("grid gap-x-4 gap-y-2 text-[12px]", rest.className)} style={{ gridTemplateColumns: `repeat(${column}, minmax(0,1fr))` }}>{items.map((item: AnyRecord) => <div key={item.key} className="min-w-0"><dt className="text-muted">{item.label}</dt><dd className="mt-0.5 break-words text-ink-soft">{item.children}</dd></div>)}</dl>;
}

export function Empty({ description, image: _image, ...rest }: AnyRecord) {
  return <div className="py-8 text-center text-[12.5px] text-muted" {...rest}>{description ?? "暂无数据"}</div>;
}
Empty.PRESENTED_IMAGE_SIMPLE = "simple";

export function Spin({ size: _size, tip: _tip, ...rest }: AnyRecord) {
  return <LoaderCircle size={16} className="animate-spin text-muted" {...rest} />;
}

export function Segmented({ options = [], value, onChange, size: _size, ...rest }: { options?: Array<{ value: string | number; label: ReactNode; disabled?: boolean }>; value?: string | number; onChange?: (value: any) => void; size?: string; [key: string]: any }) {
  return (
    <div className="inline-flex rounded-lg border border-line bg-sunken p-0.5" {...rest}>
      {options.map((option: AnyRecord) => <button key={String(option.value)} type="button" disabled={option.disabled} onClick={() => onChange?.(option.value)} className={cn("rounded-md px-2.5 py-1 text-[12px]", value === option.value ? "bg-surface font-medium text-accent shadow-sm" : "text-muted hover:text-ink", option.disabled && "opacity-40")}>{option.label}</button>)}
    </div>
  );
}

export function Dropdown({ menu, children, trigger: _trigger, placement: _placement }: AnyRecord) {
  const [open, setOpen] = useState(false);
  return (
    <span
      className="relative inline-flex"
      onClick={(event) => { event.stopPropagation(); setOpen((v) => !v); }}
      onKeyDown={(event) => { if (event.key === "Escape") setOpen(false); }}
    >
      {children}
      {open && (
        <span role="menu" className="dbz-dropdown absolute left-0 top-full z-40 mt-1 block min-w-48 rounded-lg border border-line bg-surface p-1 shadow-float">
          {menu.items.map((item: AnyRecord) => item.type === "divider" ? <span key={item.key} className="my-1 block h-px bg-line" /> : (
            <button
              type="button" role="menuitem" key={item.key} disabled={item.disabled}
              className={cn("flex w-full items-center gap-2 rounded px-2.5 py-1.5 text-left text-[12px] hover:bg-sunken", item.danger ? "text-danger" : "text-ink-soft")}
              onClick={(event) => {
                event.stopPropagation();
                setOpen(false);
                item.onClick?.({ key: item.key });
                menu.onClick?.({ key: item.key });
              }}
            >{item.icon}{item.label}</button>
          ))}
        </span>
      )}
    </span>
  );
}

export function Avatar({ children, size: _size, icon }: AnyRecord) {
  return <span className="inline-flex size-7 items-center justify-center rounded-full bg-accent-soft text-accent-strong">{icon ?? children}</span>;
}

export function Row({ children, gutter = 0, ...rest }: AnyRecord) {
  return <div className="flex flex-wrap" style={{ gap: gutter }} {...rest}>{children}</div>;
}
export function Col({ children, span = 24, ...rest }: AnyRecord) {
  return <div style={{ width: `${(span / 24) * 100}%` }} {...rest}>{children}</div>;
}

export const DatePicker = {
  RangePicker({ value, onChange, showTime: _showTime, style }: { value?: [Dayjs | null, Dayjs | null] | null; onChange?: (value: [Dayjs, Dayjs] | null) => void; showTime?: boolean; style?: CSSProperties }) {
    const range: [Dayjs | null, Dayjs | null] = Array.isArray(value) && value.length >= 2 ? [value[0] ?? null, value[1] ?? null] : [null, null];
    const set = (index: 0 | 1, text: string) => {
      const next: [Dayjs | null, Dayjs | null] = [...range];
      next[index] = text ? dayjs(text) : null;
      onChange?.(next[0] && next[1] ? [next[0], next[1]] : null);
    };
    return (
      <span className="inline-flex items-center gap-1" style={style}>
        <input aria-label="开始时间" type="datetime-local" className="h-8 rounded-md border border-line bg-surface px-2 text-[12px] text-ink" value={range[0]?.format("YYYY-MM-DDTHH:mm") ?? ""} onChange={(e) => set(0, e.target.value)} />
        <span className="text-muted">~</span>
        <input aria-label="结束时间" type="datetime-local" className="h-8 rounded-md border border-line bg-surface px-2 text-[12px] text-ink" value={range[1]?.format("YYYY-MM-DDTHH:mm") ?? ""} onChange={(e) => set(1, e.target.value)} />
      </span>
    );
  },
};

interface FormStore {
  values: AnyRecord;
  rules: Record<string, AnyRecord[]>;
  errors: Record<string, string | undefined>;
  listeners: Set<() => void>;
  subscribe: (listener: () => void) => () => void;
  notify: () => void;
  getFieldValue: (name: string) => unknown;
  getFieldsValue: () => AnyRecord;
  setFieldValue: (name: string, value: unknown) => void;
  setFieldsValue: (values: AnyRecord) => void;
  resetFields: () => void;
  validateFields: () => Promise<AnyRecord>;
  registerRules: (name: string, rules: AnyRecord[]) => void;
}

function createFormStore(): FormStore {
  const store: FormStore = {
    values: {}, rules: {}, errors: {}, listeners: new Set(),
    subscribe(listener) { store.listeners.add(listener); return () => store.listeners.delete(listener); },
    notify() { store.listeners.forEach((listener) => listener()); },
    getFieldValue(name) { return store.values[name]; },
    getFieldsValue() { return { ...store.values }; },
    setFieldValue(name, value) { store.values[name] = value; store.notify(); },
    setFieldsValue(values) { Object.assign(store.values, values); store.notify(); },
    resetFields() { store.values = {}; store.errors = {}; store.notify(); },
    registerRules(name, rules) { store.rules[name] = rules; },
    async validateFields() {
      const errors: Record<string, string | undefined> = {};
      store.errors = {};
      for (const [name, rules] of Object.entries(store.rules)) {
        const value = store.values[name];
        for (const rule of rules) {
          try {
            if (rule.required && (value == null || (typeof value === "string" && (!value.trim() || (rule.whitespace && !value.trim()))))) throw new Error(rule.message ?? "此项必填");
            if (rule.max != null && typeof value === "string" && value.length > rule.max) throw new Error(rule.message ?? `最多 ${rule.max} 个字符`);
            if (rule.validator) await rule.validator(rule, value);
            errors[name] = undefined;
          } catch (error) {
            errors[name] = error instanceof Error ? error.message : String(error);
            break;
          }
        }
      }
      store.errors = errors;
      store.notify();
      const first = Object.values(errors).find(Boolean);
      if (first) return Promise.reject(errors);
      return { ...store.values };
    },
  };
  return store;
}

const FormContext = createContext<FormStore | null>(null);

function useForm<T = AnyRecord>(): [any] {
  const ref = useRef<FormStore | null>(null);
  if (!ref.current) ref.current = createFormStore();
  return [ref.current as unknown as T];
}

function useWatch(name: string, form: FormStore): unknown {
  const [, force] = useState(0);
  useEffect(() => form.subscribe(() => force((v) => v + 1)), [form]);
  return form.getFieldValue(name);
}

function Form({ form, children, layout: _layout, ...rest }: AnyRecord) {
  return <FormContext.Provider value={form}><div className="flex flex-col gap-3" {...rest}>{children}</div></FormContext.Provider>;
}
Form.useForm = useForm;
Form.useWatch = (name: string, form: FormStore) => useWatch(name, form);
Form.Item = function FormItem({ name, label, extra, rules = [], required, children, className, ...rest }: AnyRecord) {
  const form = useContext(FormContext)!;
  const [, force] = useState(0);
  useEffect(() => form.subscribe(() => force((v) => v + 1)), [form]);
  useEffect(() => { if (name) form.registerRules(name, rules); });
  const error = form.errors[name];
  const child = isValidElement(children) ? Children.only(children) as any : null;
  const injected = name && child ? cloneElement(child, {
    id: child.props.id ?? name,
    value: form.getFieldValue(name) ?? "",
    onChange: (...args: any[]) => {
      const event = args[0];
      const next = event && typeof event === "object" && "target" in event ? event.target.value : event;
      form.setFieldValue(name, next);
      child.props.onChange?.(...args);
    },
  }) : children;
  return (
    <div className={cn("flex flex-col gap-1.5", className)} {...rest}>
      {label && <label htmlFor={name} className="text-[12px] font-medium text-ink-soft">{label}{(required || rules.some((rule: AnyRecord) => rule.required)) && <span className="ml-0.5 text-danger">*</span>}</label>}
      {injected}
      {error ? <p className="text-[11.5px] text-danger">{error}</p> : extra ? <p className="text-[11.5px] leading-relaxed text-muted">{extra}</p> : null}
    </div>
  );
};

export { Form };

function useApp() {
  const toast = useToast();
  const confirm = useConfirm();
  return useMemo(() => ({
    message: {
      success: (content: ReactNode) => toast.success(typeof content === "string" ? content : "操作成功"),
      error: (content: ReactNode) => toast.error(typeof content === "string" ? content : "操作失败"),
      info: (content: ReactNode) => toast.info(typeof content === "string" ? content : "提示"),
      warning: (content: ReactNode) => toast.info(typeof content === "string" ? content : "请注意"),
    },
    modal: {
      confirm: (options: AnyRecord) => {
        void confirm({ title: options.title, description: options.content, confirmText: options.okText ?? "确定", cancelText: options.cancelText ?? "取消", tone: options.okButtonProps?.danger ? "danger" : "primary" }).then((yes) => { if (yes) return options.onOk?.(); }).catch(() => undefined);
        return { destroy: () => undefined, update: () => undefined };
      },
      warning: (options: AnyRecord) => {
        void confirm({ title: options.title, description: options.content, confirmText: options.okText ?? "知道了", cancelText: "关闭" });
        return { destroy: () => undefined };
      },
      error: (options: AnyRecord) => {
        void confirm({ title: options.title, description: options.content, confirmText: options.okText ?? "知道了", cancelText: "关闭", tone: "danger" });
        return { destroy: () => undefined };
      },
      info: (options: AnyRecord) => {
        void confirm({ title: options.title, description: options.content, confirmText: "知道了", cancelText: "关闭" });
        return { destroy: () => undefined };
      },
    },
  }), [toast, confirm]);
}
export const App = { useApp };

export function Modal({ open, onCancel, onOk, okText, cancelText, confirmLoading, okButtonProps, cancelButtonProps: _cancel, maskClosable = true, afterOpenChange, width, footer, children, destroyOnHidden: _destroy, ...rest }: AnyRecord) {
  useEffect(() => { afterOpenChange?.(Boolean(open)); }, [open]); // eslint-disable-line react-hooks/exhaustive-deps
  const pixels = typeof width === "number" ? `max-w-[${width}px]` : undefined;
  const widthClass = typeof width === "string" && width.includes("760") ? "max-w-[760px]" : typeof width === "string" && width.includes("860") ? "max-w-[860px]" : typeof width === "string" && width.includes("1060") ? "max-w-[1060px]" : typeof width === "string" && width.includes("900") ? "max-w-[900px]" : typeof width === "number" && width >= 1000 ? "max-w-[1060px]" : typeof width === "number" && width >= 800 ? "max-w-[860px]" : "max-w-[640px]";
  return (
    <KitModal
      open={Boolean(open)} onClose={() => { if (!confirmLoading) onCancel?.(); }} title={rest.title ?? ""}
      width={cn(widthClass, pixels)} dismissable={maskClosable && !confirmLoading}
      footer={footer === null ? undefined : <div className="dbz-modal-footer contents">{footer ?? (
        <>
          <KitButton variant="ghost" onClick={onCancel} disabled={confirmLoading}>{cancelText ?? "取消"}</KitButton>
          <KitButton className={cn("dbz-btn-primary", okButtonProps?.danger && "dbz-btn-danger")} variant={okButtonProps?.danger ? "danger" : "primary"} loading={confirmLoading || okButtonProps?.loading} disabled={okButtonProps?.disabled} data-delete-confirm={okButtonProps?.["data-delete-confirm"]} data-diff-sync={okButtonProps?.["data-diff-sync"]} onClick={onOk}>{okText ?? "确定"}</KitButton>
        </>
      )}</div>}
    >{children}</KitModal>
  );
}

export function Drawer({ open, onClose, onCancel, width, extra, children, ...rest }: AnyRecord) {
  const widthClass = typeof width === "string" && width.includes("760") ? "w-full max-w-[760px]" : "w-full max-w-[640px]";
  return (
    <KitDrawer open={Boolean(open)} onClose={onClose ?? onCancel} title={rest.title ?? ""} width={widthClass}>
      <div className="dbz-drawer-body">
        {extra && <div className="dbz-drawer-extra mb-3 flex flex-wrap items-center gap-2 border-b border-line pb-3">{extra}</div>}
        {children}
      </div>
    </KitDrawer>
  );
}

export type { InputHTMLAttributes, SelectHTMLAttributes, CSSProperties };
