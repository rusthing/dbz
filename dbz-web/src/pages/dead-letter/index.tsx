/**
 * 死信工作台：问题队列（聚合排障）与全部 DLQ 记录（旧列表/导出/清理）。
 *
 * 重投成功只表示写回源 topic，等待 Connect 再次处理，不代表下游恢复。
 * 所有筛选、选中的组/记录和页签同步 URL；完整报文与异常只在单记录详情请求。
 */
import {
  Alert, App as AntdApp, Button, Card, Checkbox, DatePicker, Input, Popover, Select,
  Space, Tabs, Tag, Tooltip, Typography,
} from '@/components/legacy-ui';
import { Modal } from '../../lib/federated-overlay';
import { useConfirm } from '@/components/ui/overlay';
import type { ColumnsType } from '@/components/table-types';
import {
  CheckOutlined, DeleteOutlined, ExportOutlined, FilterOutlined,
  InfoCircleOutlined, RedoOutlined, ReloadOutlined, UndoOutlined, WarningOutlined,
} from '@/components/icons';
import dayjs, { type Dayjs } from "@/lib/dayjs";
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { useQueryClient } from '@tanstack/react-query';
import { deadLetterApi } from '../../api/dead-letter';
import { sinkConnectorApi } from '../../api/sink-connector';
import type { QueryParams } from '../../api/client';
import { toApiError } from '../../hooks/usePagedQuery';
import type {
  DbzDeadLetterGroupVo, DbzDeadLetterVo, DeadLetterFailureCategory,
  DeadLetterFailureSubtype, DeadLetterStatus, Id,
} from '../../api/types';
import StatusTag from '../../components/StatusTag';
import {
  deadLetterFailureCategoryDic, deadLetterFailureSubtypeDic, deadLetterStatusDic, dicOptions,
} from '../../dic';
import { useAsync } from '../../hooks/useAsync';
import { usePagedQuery } from '../../hooks/usePagedQuery';
import { errorMessage, formatMs, orDash, shortId } from '../../utils/format';
import { SpecTable, type SpecSort } from '../../components/SpecTable';
import { AuditPasswordField, verifyAuditPassword } from '../../components/ui/audit-password';
import { useAuth } from '../../auth/AuthContext';
import QueuePanel from './QueuePanel';
import GroupDrawer, { type DeadLetterActionTarget } from './GroupDrawer';
import RecordDrawer from './RecordDrawer';
import RuntimeFaults from './RuntimeFaults';
import { CopyButton, ErrorBlock, payloadText } from './evidence';
import { ResetFiltersButton } from '@/components/ui/primitives';

const STATUS_PENDING: DeadLetterStatus = 0;
const STATUS_MANUAL: DeadLetterStatus = 3;
const CONNECTOR_TYPE_SINK = 2;

interface FilterDraft {
  connectorId?: Id;
  status?: DeadLetterStatus;
  topic?: string;
  failureCategory?: DeadLetterFailureCategory;
  failureSubtype?: DeadLetterFailureSubtype;
  reason?: string;
  /** 起止都可空：用户可能只选一端，RangePicker 的原生语义就是半开。 */
  range?: [Dayjs | null, Dayjs | null] | null;
}

interface ConnectorOption { value: Id; label: string; connectorId: Id }

function statusValue(raw: string | null): DeadLetterStatus | undefined {
  const value = raw === null ? NaN : Number(raw);
  return value === 0 || value === 1 || value === 2 || value === 3 ? value : undefined;
}

function initialDraft(params: URLSearchParams): FilterDraft {
  const category = params.get('failureCategory');
  const subtype = params.get('failureSubtype');
  const start = Number(params.get('startMs'));
  const end = Number(params.get('endMs'));
  return {
    connectorId: params.get('connectorId') ?? params.get('gConnectorId') ?? undefined,
    status: statusValue(params.get('status')),
    topic: params.get('topic') ?? undefined,
    reason: params.get('reason') ?? undefined,
    failureCategory: category === '1' || category === '2' || category === '3' ? Number(category) as DeadLetterFailureCategory : undefined,
    failureSubtype: subtype === '0' || subtype === '1' ? Number(subtype) as DeadLetterFailureSubtype : undefined,
    range: Number.isFinite(start) && Number.isFinite(end) && start > 0 && end > 0
      ? [dayjs(start), dayjs(end)]
      : null,
  };
}

function purgeScopeText(draft: FilterDraft): string {
  const statusLabel = draft.status === undefined ? '全部状态' : deadLetterStatusDic.find((e) => e.value === draft.status)?.label ?? String(draft.status);
  const parts = [draft.connectorId ? '当前选中的连接器' : '全部连接器', statusLabel];
  if (draft.topic?.trim()) parts.push(`topic=${draft.topic.trim()}`);
  if (draft.failureCategory !== undefined) parts.push(`分类=${deadLetterFailureCategoryDic.find((e) => e.value === draft.failureCategory)?.label ?? draft.failureCategory}`);
  if (draft.failureSubtype !== undefined) parts.push(`子类=${deadLetterFailureSubtypeDic.find((e) => e.value === draft.failureSubtype)?.label ?? draft.failureSubtype}`);
  if (draft.reason?.trim()) parts.push(`原因含「${draft.reason.trim()}」`);
  if (draft.range?.[0] && draft.range?.[1]) parts.push(`失败时间 ${draft.range[0].format('YYYY-MM-DD HH:mm')} ~ ${draft.range[1].format('YYYY-MM-DD HH:mm')}`);
  return parts.join('、');
}

function filterParams(draft: FilterDraft): QueryParams {
  return {
    connectorType: CONNECTOR_TYPE_SINK,
    connectorId: draft.connectorId,
    status: draft.status,
    topic: draft.topic?.trim() || undefined,
    failureCategory: draft.failureCategory,
    failureSubtype: draft.failureSubtype,
    reason: draft.reason?.trim() || undefined,
    startMs: draft.range?.[0]?.valueOf(),
    endMs: draft.range?.[1]?.valueOf(),
  };
}

function csvCell(value: unknown): string {
  return `"${(value === null || value === undefined ? '' : String(value)).replace(/"/g, '""')}"`;
}

function parsePayloadDraft(text: string): { value?: unknown; error?: string } {
  if (!text.trim()) return { error: '待投报文不能为空' };
  try { return { value: JSON.parse(text) }; } catch (reason) {
    return { error: `不是合法 JSON：${reason instanceof Error ? reason.message : String(reason)}` };
  }
}

export default function DeadLetterPage() {
  const { message, modal } = AntdApp.useApp();
  const confirm = useConfirm();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { hasPerm } = useAuth();
  const [searchParams, setSearchParams] = useSearchParams();
  const initialUrl = useRef(searchParams);

  const [view, setView] = useState<'issues' | 'all'>(searchParams.get('view') === 'all' ? 'all' : 'issues');
  const [draft, setDraft] = useState<FilterDraft>(() => initialDraft(searchParams));
  const [applied, setApplied] = useState<FilterDraft>(() => initialDraft(searchParams));
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [sort, setSort] = useState<SpecSort | null>(null);
  const [selectedIds, setSelectedIds] = useState<Id[]>([]);
  const [acting, setActing] = useState(false);
  const [exporting, setExporting] = useState(false);
  const [syncing, setSyncing] = useState(false);
  const [dataVersion, setDataVersion] = useState(0);

  const [activeGroupId, setActiveGroupId] = useState<Id | null>(searchParams.get('g'));
  const [groupFallback, setGroupFallback] = useState<DbzDeadLetterGroupVo | null>(null);
  const [recordId, setRecordId] = useState<Id | null>(searchParams.get('record'));
  const [detail, setDetail] = useState<DbzDeadLetterVo | null>(null);
  const [recordLoading, setRecordLoading] = useState(false);
  const [recordError, setRecordError] = useState<ReturnType<typeof toApiError> | null>(null);
  const recordSeq = useRef(0);
  const [payloadDraft, setPayloadDraft] = useState('');
  const [payloadError, setPayloadError] = useState<string | undefined>();
  const [savingPayload, setSavingPayload] = useState(false);

  const [purgeOpen, setPurgeOpen] = useState(false);
  const [purgeClearTopic, setPurgeClearTopic] = useState(false);
  const [purgePassword, setPurgePassword] = useState('');
  const [purgePasswordError, setPurgePasswordError] = useState<string | null>(null);
  const [purging, setPurging] = useState(false);
  const [handledOpen, setHandledOpen] = useState(false);
  const [handledTargets, setHandledTargets] = useState<DeadLetterActionTarget[]>([]);
  const [handledRemark, setHandledRemark] = useState('');

  const connectors = useAsync<ConnectorOption[]>(async () => {
    const sinks = await sinkConnectorApi.list();
    return sinks.map((item) => ({ value: item.id, label: item.name, connectorId: item.id }));
  }, [], [], 'dbz-dead-letter-connectors');

  const records = usePagedQuery<DbzDeadLetterVo>(
    (params) => deadLetterApi.page(params), filterParams(applied), 10, 'dbz-dead-letter-page',
    Math.max(1, Number(initialUrl.current.get('page')) || 1),
  );
  const runtime = useAsync(
    () => deadLetterApi.runtimeFaults(), [], null, 'dbz-dead-letter-runtime-faults',
  );
  const recordAttempts = usePagedQuery(
    (params) => deadLetterApi.recordAttempts(recordId!, params),
    { includePayload: true }, 5, `dbz-dead-letter-record-attempts:${recordId ?? 'none'}`,
    1, Boolean(recordId), false,
  );

  const nameOf = useCallback((id: Id) => {
    const option = connectors.data.find((item) => item.connectorId === id);
    return option?.label ?? `下游 #${shortId(id)}`;
  }, [connectors.data]);

  const connectorOptions = useMemo(
    () => connectors.data.map((item) => ({ value: item.value, label: item.label })),
    [connectors.data],
  );

  const updateUrl = useCallback((patch: Record<string, string | number | undefined>) => {
    setSearchParams((current) => {
      const next = new URLSearchParams(current);
      for (const [key, value] of Object.entries(patch)) {
        if (value === undefined || value === '') next.delete(key);
        else next.set(key, String(value));
      }
      return next;
    }, { replace: true });
  }, [setSearchParams]);

  /** 浏览器前进/后退与 URL 深链同步；筛选草稿由各面板在挂载时从 URL 恢复。 */
  useEffect(() => {
    const nextView = searchParams.get('view') === 'all' ? 'all' : 'issues';
    setView(nextView);
    const g = searchParams.get('g');
    setActiveGroupId(g);
    // 本地刚点开的组已有同 ID 摘要，保留它做首屏兜底；浏览器切到别的组时清掉旧摘要。
    setGroupFallback((previous) => (g && previous?.id === g ? previous : null));
    setRecordId(searchParams.get('record'));
    // 只响应地址变化；不能把 activeGroupId/recordId 作为依赖，否则本地打开会被旧 URL 回写。
  }, [searchParams]);

  const loadRecord = useCallback(async (id: Id) => {
    const seq = ++recordSeq.current;
    setRecordLoading(true);
    setRecordError(null);
    try {
      const full = await deadLetterApi.recordDetail(id);
      if (seq !== recordSeq.current) return;
      setDetail(full);
      setPayloadDraft(payloadText(full.pendingPayload ?? full.payload));
      setPayloadError(undefined);
    } catch (reason) {
      if (seq === recordSeq.current) setRecordError(toApiError(reason));
    } finally {
      if (seq === recordSeq.current) setRecordLoading(false);
    }
  }, []);

  useEffect(() => {
    if (!recordId) {
      recordSeq.current += 1;
      setDetail(null);
      setRecordError(null);
      return;
    }
    void loadRecord(recordId);
    // 查询键已包含记录 ID；切换记录只需把上一条的尝试页码复位。
    recordAttempts.setPageNum(1);
    // 只跟随记录 ID，避免 query 对象每次渲染触发 effect。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [recordId]);

  const refreshAfterWrite = useCallback(() => {
    setDataVersion((value) => value + 1);
    records.reload();
    // 控制面板的待处理角标是独立查询缓存；写操作后返回时不应继续显示旧数字。
    void queryClient.invalidateQueries({ queryKey: ['dbz-control-panel'] });
    if (recordId) {
      void loadRecord(recordId);
      recordAttempts.reload();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [recordId, records.reload, loadRecord, queryClient]);

  const openGroup = (group: DbzDeadLetterGroupVo) => {
    setGroupFallback(group);
    setActiveGroupId(group.id);
    updateUrl({ g: group.id });
  };

  const closeGroup = () => {
    setActiveGroupId(null);
    setGroupFallback(null);
    if (recordId) {
      setRecordId(null);
      updateUrl({ g: undefined, record: undefined });
    } else {
      updateUrl({ g: undefined });
    }
  };

  const openRecord = (id: Id, summary?: DbzDeadLetterVo) => {
    setRecordId(id);
    setDetail(summary ?? null);
    setRecordError(null);
    if (summary) setPayloadDraft(payloadText(summary.pendingPayload ?? summary.payload));
    updateUrl({ record: id });
  };

  const closeRecord = () => {
    setRecordId(null);
    updateUrl({ record: undefined });
  };

  const applyFilters = useCallback((next: FilterDraft) => {
    setSelectedIds([]);
    setApplied(next);
    records.search(filterParams(next));
    updateUrl({
      connectorId: next.connectorId,
      status: next.status,
      topic: next.topic?.trim() || undefined,
      reason: next.reason?.trim() || undefined,
      failureCategory: next.failureCategory,
      failureSubtype: next.failureSubtype,
      startMs: next.range?.[0]?.valueOf(),
      endMs: next.range?.[1]?.valueOf(),
    });
  }, [records.search, updateUrl]);

  const changeFilter = (patch: Partial<FilterDraft>) => {
    const next = { ...draft, ...patch };
    setDraft(next);
    applyFilters(next);
  };

  const resetFilters = () => {
    const next: FilterDraft = {};
    setDraft(next);
    applyFilters(next);
  };

  const syncDlq = async () => {
    setSyncing(true);
    try {
      const count = await deadLetterApi.sync();
      message.success(count > 0 ? `已从 DLQ 同步 ${count} 条死信` : 'DLQ 暂无新记录');
      refreshAfterWrite();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setSyncing(false); }
  };

  const retryRecords = async (targets: DeadLetterActionTarget[], payload?: string) => {
    if (targets.length === 0) return;
    setActing(true);
    try {
      // 后端逐 ID 隔离失败并返回完整结果；一次批量请求即可，避免 N 次请求和重复操作日志。
      const results = await deadLetterApi.retry({
        ids: targets.map((target) => target.id),
        ...(payload ? { payload } : {}),
      });
      const ok = results.filter((item) => item.success).length;
      const failed = results.filter((item) => !item.success);
      if (ok > 0) message.success(`${ok} 条已写回源 topic，等待再次处理；这不代表下游已恢复`);
      if (failed.length > 0) {
        modal.warning({
          title: `${failed.length} 条重投失败（全部原因）`,
          width: 760,
          content: (
            <div className="dbz-retry-failures">
              <Alert type="warning" showIcon message="以下记录未写回成功，仍需逐条处理" />
              {failed.map((item) => (
                <div key={item.id} className="dbz-retry-failure-row">
                  <span className="dbz-mono">#{shortId(item.id)}</span>
                  <span>{item.message}</span>
                </div>
              ))}
            </div>
          ),
        });
      }
      // 不根据本次请求乐观改写 status/lastRetryMs：较旧 attempt 可能刚完成，
      // 或人工已并发终结记录。下面的 refreshAfterWrite 以服务端最新状态和时间线为准。
      setSelectedIds([]);
      refreshAfterWrite();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setActing(false); }
  };

  const actionScope = (count: number) => activeGroupId
    ? `当前问题组 #${shortId(activeGroupId)} 中选中的 ${count} 条记录`
    : `当前选中的 ${count} 条记录`;

  const confirmRetry = async (targets: DeadLetterActionTarget[], payload?: string) => {
    if (targets.length === 0) return;
    const yes = await confirm({
      title: `重投 ${targets.length} 条死信？`,
      confirmText: '校验口令并重投',
      tone: 'primary',
      audit: true,
      description: (
        <div className="dbz-confirm-scope">
          <Alert type="warning" showIcon message="重投成功只是写回源 topic，等待再次处理，不等于下游恢复" />
          <p>操作范围：{actionScope(targets.length)}。{payload ? '本次使用编辑后的单条报文；' : '本次使用原始报文；'}若源 topic 被多个下游订阅，它们都会再收到一次。</p>
          <p>当前全部记录筛选：{purgeScopeText(applied)}。仅操作所选记录，不会重投筛选范围内未选择的记录。</p>
        </div>
      ),
    });
    if (yes) await retryRecords(targets, payload);
  };

  const savePendingPayload = async () => {
    if (!detail) return;
    const parsed = parsePayloadDraft(payloadDraft);
    if (parsed.error) { setPayloadError(parsed.error); return; }
    setPayloadError(undefined);
    setSavingPayload(true);
    try {
      const updated = await deadLetterApi.editPayload({ id: detail.id, payload: payloadDraft });
      setDetail(updated);
      setPayloadDraft(payloadText(updated.pendingPayload ?? updated.payload));
      message.success('待投报文已保存，原始报文未被覆盖');
      records.reload();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setSavingPayload(false); }
  };

  const confirmRetryEdited = (record: DbzDeadLetterVo) => {
    const parsed = parsePayloadDraft(payloadDraft);
    if (parsed.error) { setPayloadError(parsed.error); return; }
    setPayloadError(undefined);
    void confirmRetry([record], payloadDraft);
  };

  const discardRecords = async (targets: DeadLetterActionTarget[]) => {
    if (targets.length === 0) return;
    const yes = await confirm({
      title: `废弃 ${targets.length} 条死信？`,
      confirmText: '校验口令并废弃',
      cancelText: '取消',
      tone: 'danger',
      audit: true,
      description: (
        <div className="dbz-confirm-scope">
          <Alert type="warning" showIcon message="废弃只改页面状态并保留记录，不删除 DLQ 报文" />
          <p>操作范围：{actionScope(targets.length)}。之后可在「已废弃」筛选中追溯；已重投记录不会被再次废弃。</p>
          <p>当前全部记录筛选：{purgeScopeText(applied)}。</p>
        </div>
      ),
    });
    if (!yes) return;
    setActing(true);
    try {
      await deadLetterApi.discard({ ids: targets.map((item) => item.id) });
      message.success(`已提交废弃 ${targets.length} 条死信；实际跳过记录由服务端状态决定`);
      setSelectedIds([]);
      closeRecord();
      refreshAfterWrite();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setActing(false); }
  };

  const openMarkHandled = (targets: DeadLetterActionTarget[]) => {
    if (targets.length === 0) return;
    setHandledTargets(targets);
    setHandledRemark('');
    setHandledOpen(true);
  };

  const submitMarkHandled = async () => {
    if (!handledRemark.trim()) { message.warning('请填写处理说明（在哪修的、怎么处理的）'); return; }
    setActing(true);
    try {
      await deadLetterApi.markHandled({ ids: handledTargets.map((item) => item.id), remark: handledRemark.trim() });
      message.success(`已提交 ${handledTargets.length} 条为「已人工处理」；非待处理记录会由服务端跳过`);
      setHandledOpen(false);
      setSelectedIds([]);
      closeRecord();
      refreshAfterWrite();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setActing(false); }
  };

  const undoHandled = async (targets: DeadLetterActionTarget[]) => {
    if (targets.length === 0) return;
    const yes = await confirm({
      title: `撤销 ${targets.length} 条「已人工处理」？`,
      description: '撤销后恢复为「待处理」，处理人与处理说明会被清空，可重新重投或标记。',
      confirmText: '撤销',
      cancelText: '取消',
    });
    if (!yes) return;
    setActing(true);
    try {
      await deadLetterApi.unmarkHandled({ ids: targets.map((item) => item.id) });
      message.success(`已提交撤销 ${targets.length} 条的人工处理结论`);
      setSelectedIds([]);
      closeRecord();
      refreshAfterWrite();
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setActing(false); }
  };

  const purgeRecords = async () => {
    if (!purgePassword) { setPurgePasswordError('请输入审核口令；未设置时使用登录口令'); return; }
    setPurging(true);
    setPurgePasswordError(null);
    try {
      const verified = await verifyAuditPassword(purgePassword);
      if (verified?.pswdKind === 'login') message.info('当前账号未设置审核口令，已按登录口令校验通过');
      await deadLetterApi.purge({
        ...filterParams(applied),
        remark: '页面「清理死信」按当前筛选清理', clearTopic: purgeClearTopic,
      });
      message.success(purgeClearTopic ? '已清理死信索引，并清空 DLQ topic 的历史报文' : '已清理死信索引（DLQ topic 未改动）');
      setPurgeOpen(false);
      setPurgePassword('');
      setSelectedIds([]);
      refreshAfterWrite();
    } catch (reason) { setPurgePasswordError(errorMessage(reason)); }
    finally { setPurging(false); }
  };

  const exportCsv = async () => {
    setExporting(true);
    try {
      const list: DbzDeadLetterVo[] = [];
      let page = 1;
      for (;;) {
        const result = await deadLetterApi.page({ ...filterParams(applied), _page: page, _size: 200 });
        list.push(...result.list);
        if (result.list.length === 0 || list.length >= result.total) break;
        page += 1;
      }
      const header = ['死信编号', '状态', '下游连接器', '连接器编号', 'Topic', 'Partition', 'Offset', '记录主键', '失败分类', '失败子类', '失败原因', '失败详情', 'Kafka 记录时间', '最近重投', '处理人', '处理时间', '处理说明', '创建时间'];
      const rows = list.map((item) => [
        item.id, deadLetterStatusDic.find((e) => e.value === item.status)?.label ?? item.status,
        nameOf(item.connectorId), item.connectorId, item.topic, item.partition ?? '', item.offset ?? '', item.recordKey,
        deadLetterFailureCategoryDic.find((e) => e.value === item.failureCategory)?.label ?? item.failureCategory,
        deadLetterFailureSubtypeDic.find((e) => e.value === item.failureSubtype)?.label ?? item.failureSubtype,
        item.reason, item.failureDetail, formatMs(item.lastSeenMs),
        item.lastRetryMs ? `${item.lastRetrySuccess ? '写回成功待核实' : '失败'} ${formatMs(item.lastRetryMs)}` : '',
        item.handledBy ?? '', item.handledMs ? formatMs(item.handledMs) : '', item.remark ?? '', formatMs(item.createMs),
      ]);
      const csv = [header, ...rows].map((row) => row.map(csvCell).join(',')).join('\r\n');
      const blob = new Blob([`\ufeff${csv}`], { type: 'text/csv;charset=utf-8' });
      const link = document.createElement('a');
      link.href = URL.createObjectURL(blob);
      link.download = `dead-letter-${Date.now()}.csv`;
      link.click();
      URL.revokeObjectURL(link.href);
      message.success(`已导出 ${list.length} 条（当前筛选范围）`);
    } catch (reason) { message.error(errorMessage(reason)); }
    finally { setExporting(false); }
  };

  const canRetry = (record: DeadLetterActionTarget) => record.status === STATUS_PENDING && hasPerm('POST:/dbz/dead-letter/retry');
  const isManualHandled = (record: DeadLetterActionTarget) => record.status === STATUS_MANUAL;
  const selected = records.data.list.filter((item) => selectedIds.includes(item.id));
  const retryTargets = selected.filter(canRetry);
  const pendingTargets = selected.filter((item) => item.status === STATUS_PENDING);
  const manualTargets = selected.filter(isManualHandled);
  const advancedCount = [draft.failureCategory !== undefined, draft.failureSubtype !== undefined, Boolean(draft.topic?.trim()), Boolean(draft.range?.[0] && draft.range?.[1])].filter(Boolean).length;

  const handleSort = (next: SpecSort | null) => {
    setSort(next);
    records.search({ ...records.filters, _orderBy: next ? `${next.field}:${next.dir}` : undefined });
  };

  const locateConnector = (connectorId: Id) => {
    navigate(`/control-panel?node=4:${encodeURIComponent(connectorId)}`);
  };

  /**
   * 本页不挂表头列筛选：筛选行同时承担三件事 —— 驱动分页查询、同步到 URL 便于分享、
   * 作为「清理 / 批量重投」的操作范围文案（purgeScopeText）。同一条件再在表头放一份，
   * 会出现两处同名字段且清理范围可能按错误的条件执行，风险大于便利。
   */
  const columns: ColumnsType<DbzDeadLetterVo> = [
    {
      title: '连接器', key: 'connector', width: 147, fixed: 'left', ellipsis: true,
      render: (_, record) => (
        <div className="dbz-connector-cell">
          <span className="dbz-ellipsis" title={nameOf(record.connectorId)}>{nameOf(record.connectorId)}</span>
          <span className="dbz-mono dbz-id">#{shortId(record.connectorId)}</span>
        </div>
      ),
    },
    { title: '状态', dataIndex: 'status', width: 92, render: (value: DeadLetterStatus) => <StatusTag dic={deadLetterStatusDic} value={value} /> },
    {
      title: '错误码 / 分类', key: 'errorCode', width: 132,
      render: (_, record) => (
        <Space size={4} wrap>
          {record.errorCode && <Tag color="warning">{record.errorCode}</Tag>}
          <StatusTag dic={deadLetterFailureCategoryDic} value={record.failureCategory} />
          {record.evidenceComplete === false && <Tag color="warning">证据缺失</Tag>}
        </Space>
      ),
    },
    {
      title: '失败原因', dataIndex: 'reason', width: 150, ellipsis: true,
      render: (reason: string, record) => (
        <div className="dbz-reason-cell">
          {record.failureDetail && (
            <Popover trigger="click" placement="topLeft" title="失败详情（全文）" content={(
              <div className="dbz-failure-detail-popover">
                <CopyButton text={record.failureDetail} label="失败详情" />
                <pre className="dbz-json-view">{record.failureDetail}</pre>
              </div>
            )}>
              <Button type="text" size="small" icon={<InfoCircleOutlined />} aria-label="查看失败详情" />
            </Popover>
          )}
          <Tooltip title={reason}><span className="dbz-ellipsis">{orDash(reason)}</span></Tooltip>
        </div>
      ),
    },
    {
      title: '原始报文', dataIndex: 'payload', width: 88, ellipsis: true,
      render: (payload: unknown, record) => (
        <Tooltip placement="topLeft" title={<span className="dbz-payload-hint">{payloadText(payload)}</span>}>
          <span className="dbz-mono dbz-ellipsis">{record.payloadTruncated ? '已截断 · ' : ''}{payloadText(payload)}</span>
        </Tooltip>
      ),
    },
    { title: '记录时间', dataIndex: 'lastSeenMs', width: 150, className: 'dbz-num', render: (ms: string) => formatMs(ms) },
    {
      title: '最近重投', key: 'lastRetry', width: 190,
      render: (_, record) => record.lastRetryMs ? (
        <Tooltip title={record.lastRetryMessage ?? ''}>
          <Tag color={record.lastRetrySuccess ? 'success' : 'error'} bordered={false}>
            {record.lastRetrySuccess ? '已写回待核实' : '失败'} · {formatMs(record.lastRetryMs)}
          </Tag>
        </Tooltip>
      ) : <Typography.Text type="secondary">未重投</Typography.Text>,
    },
    {
      title: '操作', key: 'actions', width: 230, fixed: 'right',
      render: (_, record) => (
        <Space size={4} wrap>
          <Button type="link" size="small" onClick={() => openRecord(record.id, record)}>详情</Button>
          {canRetry(record) && <Button type="link" size="small" icon={<RedoOutlined />} onClick={() => void confirmRetry([record])}>重投</Button>}
          {record.status === STATUS_PENDING && hasPerm('POST:/dbz/dead-letter/mark-handled') && (
            <Button type="link" size="small" icon={<CheckOutlined />} onClick={() => openMarkHandled([record])}>已处理</Button>
          )}
          {record.status === STATUS_PENDING && hasPerm('POST:/dbz/dead-letter/discard') && (
            <Button type="link" size="small" danger onClick={() => void discardRecords([record])}>废弃</Button>
          )}
          {isManualHandled(record) && hasPerm('POST:/dbz/dead-letter/unmark-handled') && (
            <Button type="link" size="small" icon={<UndoOutlined />} loading={acting} onClick={() => void undoHandled([record])}>撤销处理</Button>
          )}
        </Space>
      ),
    },
  ];

  const readOnly = !hasPerm('POST:/dbz/dead-letter/retry') && !hasPerm('POST:/dbz/dead-letter/discard');

  return (
    <Card variant="borderless" className="dbz-dead-letter-page">
      <RuntimeFaults
        data={runtime.data}
        loading={runtime.loading}
        error={runtime.error}
        onReload={runtime.reload}
        onLocateConnector={(id, type) => navigate(`/control-panel?node=${type === 'source' ? 3 : 4}:${encodeURIComponent(id)}`)}
      />

      <Tabs
        activeKey={view}
        onChange={(key: 'issues' | 'all') => { setView(key); updateUrl({ view: key }); }}
        items={[
          {
            key: 'issues', label: '问题队列', children: (
              <QueuePanel
                initialParams={searchParams}
                connectorOptions={connectorOptions}
                connectorsLoading={connectors.loading}
                connectorsError={connectors.error}
                dataVersion={dataVersion}
                onOpenGroup={openGroup}
                onUrlChange={updateUrl}
                onSync={() => void syncDlq()}
                syncing={syncing}
              />
            ),
          },
          {
            key: 'all', label: '全部死信记录', children: (
              <div className="dbz-all-records">
                <div className="dbz-toolbar dbz-dead-filter-bar">
                  <Select allowClear showSearch optionFilterProp="label" placeholder="连接器" style={{ width: 180 }} options={connectorOptions} loading={connectors.loading} value={draft.connectorId} onChange={(value: Id | undefined) => changeFilter({ connectorId: value })} />
                  <Select allowClear aria-label="死信状态" placeholder="状态" style={{ width: 120 }} options={dicOptions(deadLetterStatusDic)} value={draft.status} onChange={(value: DeadLetterStatus | undefined) => changeFilter({ status: value })} />
                  <Input.Search allowClear placeholder="失败原因关键字" style={{ width: 200 }} value={draft.reason ?? ''} onChange={(event) => setDraft((prev) => ({ ...prev, reason: event.target.value }))} onClear={() => changeFilter({ reason: '' })} onSearch={() => applyFilters(draft)} />
                  <Button type={advancedCount > 0 ? 'primary' : 'default'} icon={<FilterOutlined />} aria-expanded={advancedOpen} onClick={() => setAdvancedOpen((open) => !open)}>更多筛选{advancedCount > 0 ? ` (${advancedCount})` : ''}</Button>
                  <ResetFiltersButton onReset={resetFilters} />
                </div>

                {advancedOpen && (
                  <div className="dbz-advanced-filters">
                    <div className="dbz-advanced-filter-row"><span>失败分类</span><Select allowClear aria-label="失败分类" style={{ width: 170 }} options={dicOptions(deadLetterFailureCategoryDic)} value={draft.failureCategory} onChange={(value) => changeFilter({ failureCategory: value })} /></div>
                    <div className="dbz-advanced-filter-row"><span>失败子类</span><Select allowClear aria-label="失败子类" style={{ width: 170 }} options={dicOptions(deadLetterFailureSubtypeDic)} value={draft.failureSubtype} onChange={(value) => changeFilter({ failureSubtype: value })} /></div>
                    <div className="dbz-advanced-filter-row"><span>topic</span><Input.Search allowClear placeholder="topic 精确匹配" style={{ width: 180 }} value={draft.topic ?? ''} onChange={(event) => setDraft((prev) => ({ ...prev, topic: event.target.value }))} onClear={() => changeFilter({ topic: '' })} onSearch={() => applyFilters(draft)} /></div>
                    <div className="dbz-advanced-filter-row"><span>失败时间</span><DatePicker.RangePicker showTime style={{ width: 330 }} value={draft.range ?? null} onChange={(value) => changeFilter({ range: value })} /></div>
                  </div>
                )}

                <div className="dbz-toolbar dbz-dead-action-bar">
                  <Button icon={<CheckOutlined />} disabled={pendingTargets.length === 0 || !hasPerm('POST:/dbz/dead-letter/mark-handled')} loading={acting} onClick={() => openMarkHandled(pendingTargets)}>标记已处理</Button>
                  <Button icon={<RedoOutlined />} disabled={retryTargets.length === 0 || !hasPerm('POST:/dbz/dead-letter/retry')} loading={acting} onClick={() => void confirmRetry(retryTargets)}>重投选中</Button>
                  <Button danger icon={<DeleteOutlined />} disabled={pendingTargets.length === 0 || !hasPerm('POST:/dbz/dead-letter/discard')} loading={acting} onClick={() => void discardRecords(pendingTargets)}>废弃选中</Button>
                  <Button icon={<UndoOutlined />} disabled={manualTargets.length === 0 || !hasPerm('POST:/dbz/dead-letter/unmark-handled')} loading={acting} onClick={() => void undoHandled(manualTargets)}>撤销处理</Button>
                  <span className="dbz-toolbar-spacer" />
                  <Button disabled={!hasPerm('DELETE:/dbz/dead-letter/purge')} onClick={() => { setPurgeClearTopic(false); setPurgePassword(''); setPurgePasswordError(null); setPurgeOpen(true); }}>清理</Button>
                  <Button icon={<ExportOutlined />} loading={exporting} onClick={exportCsv}>导出 CSV</Button>
                  <Button icon={<ReloadOutlined />} loading={syncing} onClick={syncDlq}>同步 DLQ</Button>
                  <Button icon={<ReloadOutlined />} onClick={records.reload}>刷新</Button>
                </div>
                {readOnly && <Alert type="info" showIcon message="当前账号只有查询/导出权限；重投、废弃等操作按权限隐藏或禁用。" />}
                <Alert type="info" showIcon className="dbz-recovery-alert" message="重投会写回源 topic，由 Connect 再次消费；成功写回不等于下游恢复" description="原始报文与异常全文可在单条详情查看。已重投记录进入等待再次处理状态；人工处理与废弃是明确的页面结论。" />
                <ErrorBlock error={records.error} onRetry={records.reload} noun="死信记录" />
                <SpecTable<DbzDeadLetterVo>
                  pageKey="dbz-dead-letter"
                  onReload={records.reload}
                  sort={sort}
                  onSortChange={handleSort}
                  minWidth={1220}
                  rowKey="id"
                  loading={records.loading}
                  columns={columns}
                  dataSource={records.data.list}
                  rowSelection={{
                    selectedRowKeys: selectedIds,
                    onChange: (keys) => setSelectedIds(keys as Id[]),
                    getCheckboxProps: (record) => ({ disabled: record.status === 1 || record.status === 2 }),
                  }}
                  locale={{ emptyText: records.loading ? '加载中…' : '暂无死信记录' }}
                  pagination={{
                    current: records.pageNum, pageSize: records.pageSize, total: records.data.total,
                    showSizeChanger: true, showTotal: (total) => `共 ${total} 条`,
                    onChange: (page, size) => {
                      if (size !== records.pageSize) records.setPageSize(size);
                      else records.setPageNum(page);
                      updateUrl({ page: size !== records.pageSize ? 1 : page });
                    },
                  }}
                />
              </div>
            ),
          },
        ]}
      />

      {activeGroupId && (
        <GroupDrawer
          groupId={activeGroupId}
          fallback={groupFallback ?? undefined}
          dataVersion={dataVersion}
          onClose={closeGroup}
          onOpenRecord={(id) => openRecord(id)}
          onRetry={(targets) => void confirmRetry(targets)}
          onDiscard={(targets) => void discardRecords(targets)}
          onMarkHandled={openMarkHandled}
          onUndoHandled={(targets) => void undoHandled(targets)}
        />
      )}

      <RecordDrawer
        recordId={recordId}
        detail={detail}
        loading={recordLoading}
        error={recordError}
        onReload={() => recordId && void loadRecord(recordId)}
        onClose={closeRecord}
        nameOf={nameOf}
        payloadDraft={payloadDraft}
        payloadError={payloadError}
        onPayloadChange={(value) => { setPayloadDraft(value); setPayloadError(undefined); }}
        savingPayload={savingPayload}
        acting={acting}
        onSavePayload={() => void savePendingPayload()}
        onRetryOriginal={(record) => void confirmRetry([record])}
        onRetryEdited={confirmRetryEdited}
        onDiscard={(targets) => void discardRecords(targets)}
        onMarkHandled={openMarkHandled}
        onUndoHandled={(targets) => void undoHandled(targets)}
        onLocateConnector={locateConnector}
        attempts={recordAttempts.data.list}
        attemptsLoading={recordAttempts.loading}
        attemptsError={recordAttempts.error}
        attemptPage={recordAttempts.pageNum}
        attemptTotal={recordAttempts.data.total}
        attemptPageSize={recordAttempts.pageSize}
        onAttemptPage={recordAttempts.setPageNum}
        onReloadAttempts={recordAttempts.reload}
      />

      <Modal open={handledOpen} title={`标记 ${handledTargets.length} 条为「已人工处理」`} okText="确认标记" cancelText="取消" confirmLoading={acting} onOk={() => void submitMarkHandled()} onCancel={() => setHandledOpen(false)} destroyOnHidden>
        <Typography.Paragraph type="secondary" style={{ marginTop: 8 }}>表示问题已在别处修好，不再需要重投；与「已废弃」不同，后者表示不再处理。处理人与时间由系统记录，之后可撤销。</Typography.Paragraph>
        <Input.TextArea rows={4} maxLength={500} showCount placeholder="请填写处理说明，例如：在目标库补录后已人工处理" value={handledRemark} onChange={(event) => setHandledRemark(event.target.value)} />
      </Modal>

      <Modal title="清理死信" open={purgeOpen} okText="校验口令并清理" okButtonProps={{ danger: true, loading: purging, disabled: !purgePassword }} onOk={() => void purgeRecords()} onCancel={() => { if (!purging) setPurgeOpen(false); }}>
        <Alert type="error" showIcon icon={<WarningOutlined />} message="物理删除，不可恢复" description="「废弃」只改状态、保留记录；清理会从列表里彻底删除。" />
        <div style={{ marginTop: 12 }}>清理范围：{purgeScopeText(applied)}。条件取自「全部死信记录」的当前筛选，要缩小范围请先切到该页修改筛选。</div>
        <Checkbox style={{ marginTop: 12 }} checked={purgeClearTopic} onChange={(event) => setPurgeClearTopic(event.target.checked)}>同时清空 DLQ topic 的历史报文（Kafka DeleteRecords，topic 与分区保留）</Checkbox>
        <Typography.Paragraph type="secondary" style={{ marginTop: 8, marginBottom: 0 }}>不勾选时只删 dbz 索引；勾选后报文被物理删除，无法再重投。Kafka 只能按分区前缀截断，这一步整个 topic 生效、不受筛选条件限制。</Typography.Paragraph>
        <div style={{ marginTop: 12 }}>
          <AuditPasswordField id="dead-letter-purge-password" value={purgePassword} onChange={(value) => { setPurgePassword(value); setPurgePasswordError(null); }} error={purgePasswordError ?? undefined} disabled={purging} />
        </div>
      </Modal>
    </Card>
  );
}
