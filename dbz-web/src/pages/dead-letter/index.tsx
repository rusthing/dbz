/**
 * # 死信列表
 *
 * 坏记录由 Kafka Connect 写进 DLQ topic（`errors.deadletterqueue.topic.name`），
 * dbz 增量同步成页面索引；重试由 Connect 负责，dbz 不再自建队列或 worker。
 * 页面只做四件事：看报文与异常上下文、改报文后重投（仅字段不合规类）、
 * 按原报文写回源 topic、废弃不再处理。
 *
 * 从控制面连接器卡片进来时带 `connectorType` / `connectorId`，筛选器会预先选中。
 */

import { Alert, App as AntdApp, Button, Card, Checkbox, Col, DatePicker, Empty, Input, Popover, Row, Select, Space, Tag, Tooltip, Typography } from '@/components/legacy-ui';
import { Modal, Drawer } from '../../lib/federated-overlay';
import type { ColumnsType } from '@/components/table-types';
import {
  CheckCircleOutlined,
  CheckOutlined,
  CopyOutlined,
  DeleteOutlined,
  EditOutlined,
  ExportOutlined,
  FilterOutlined,
  InfoCircleOutlined,
  RedoOutlined,
  ReloadOutlined,
  SaveOutlined,
  UndoOutlined,
  WarningOutlined,
} from '@/components/icons';
import type { Dayjs } from 'dayjs';
import { useCallback, useMemo, useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { deadLetterApi } from '../../api/dead-letter';
import { sinkConnectorApi } from '../../api/sink-connector';
import type { QueryParams } from '../../api/client';
import type {
  DbzDeadLetterRetryResultVo,
  DbzDeadLetterVo,
  DeadLetterConnectorType,
  DeadLetterFailureCategory,
  DeadLetterFailureSubtype,
  DeadLetterStatus,
  Id,
} from '../../api/types';
import StatusTag from '../../components/StatusTag';
import {
  deadLetterFailureCategoryDic,
  deadLetterFailureSubtypeDic,
  deadLetterStatusDic,
  dicOptions,
} from '../../dic';
import { useAsync } from '../../hooks/useAsync';
import { usePagedQuery } from '../../hooks/usePagedQuery';
import { errorMessage, formatMs, orDash, shortId } from '../../utils/format';
import { SpecTable, type SpecSort } from '../../components/SpecTable';
import { AuditPasswordField, verifyAuditPassword } from '../../components/ui/audit-password';

/** 待处理状态：角标与默认筛选都用它 */
const STATUS_PENDING: DeadLetterStatus = 0;
/** 已人工处理：终态，可撤销，但不再重投或废弃 */
const STATUS_MANUAL_HANDLED: DeadLetterStatus = 3;
/** 死信只针对下游连接器 */
const CONNECTOR_TYPE_SINK: DeadLetterConnectorType = 2;

/** 筛选草稿（方向固定为下游，不再提供上游选项） */
interface FilterDraft {
  connectorId?: Id;
  status?: DeadLetterStatus;
  topic?: string;
  failureCategory?: DeadLetterFailureCategory;
  failureSubtype?: DeadLetterFailureSubtype;
  reason?: string;
  range?: [Dayjs, Dayjs] | null;
}

/** 连接器下拉项 */
interface ConnectorOption {
  value: Id;
  label: string;
  connectorId: Id;
}

/** 解析地址栏里的初始筛选；旧的 `connectorType=1` 深链一律按下游处理 */
function initialDraft(params: URLSearchParams): FilterDraft {
  const connectorId = params.get('connectorId') ?? undefined;
  const status = params.get('status');
  const parsedStatus = status === null ? undefined : Number(status);
  return {
    connectorId,
    status:
      parsedStatus === 0 || parsedStatus === 1 || parsedStatus === 2 || parsedStatus === 3
        ? (parsedStatus as DeadLetterStatus)
        : undefined,
  };
}

/** 清理弹窗里展示的「实际生效条件」：必须和 purgeRecords 传出去的条件保持一致 */
function purgeScopeText(draft: FilterDraft): string {
  const statusLabel =
    draft.status === undefined
      ? '全部状态'
      : (deadLetterStatusDic.find((entry) => entry.value === draft.status)?.label ??
        String(draft.status));
  const parts = [draft.connectorId ? '当前选中的连接器' : '全部连接器', statusLabel];
  if (draft.topic?.trim()) {
    parts.push(`topic=${draft.topic.trim()}`);
  }
  if (draft.failureCategory !== undefined) {
    const label =
      deadLetterFailureCategoryDic.find((entry) => entry.value === draft.failureCategory)?.label ??
      String(draft.failureCategory);
    parts.push(`分类=${label}`);
  }
  if (draft.failureSubtype !== undefined) {
    const label =
      deadLetterFailureSubtypeDic.find((entry) => entry.value === draft.failureSubtype)?.label ??
      String(draft.failureSubtype);
    parts.push(`子类=${label}`);
  }
  if (draft.reason?.trim()) {
    parts.push(`原因含「${draft.reason.trim()}」`);
  }
  if (draft.range?.[0] && draft.range?.[1]) {
    parts.push(
      `失败时间 ${draft.range[0].format('YYYY-MM-DD HH:mm')} ~ ${draft.range[1].format('YYYY-MM-DD HH:mm')}`,
    );
  }
  return parts.join('、');
}

/** 把筛选草稿转成接口参数，导出与查询共用 */
function filterParams(draft: FilterDraft): QueryParams {
  return {
    connectorType: CONNECTOR_TYPE_SINK,
    connectorId: draft.connectorId,
    status: draft.status,
    topic: draft.topic?.trim() || undefined,
    failureCategory: draft.failureCategory,
    failureSubtype: draft.failureSubtype,
    reason: draft.reason?.trim() || undefined,
    startMs: draft.range?.[0] ? draft.range[0].valueOf() : undefined,
    endMs: draft.range?.[1] ? draft.range[1].valueOf() : undefined,
  };
}

/** CSV 单元格转义 */
function csvCell(value: unknown): string {
  const text = value === null || value === undefined ? '' : String(value);
  return `"${text.replace(/"/g, '""')}"`;
}

/** 把报文对象格式化成编辑框文本 */
function payloadText(value: unknown): string {
  return JSON.stringify(value ?? null, null, 2) ?? '';
}

/** 列表里的原始报文只做单行预览，完整内容由悬停提示给出，避免超长报文撑开表格 */
function payloadInline(value: unknown): string {
  return JSON.stringify(value ?? null) ?? '';
}

/** 编辑框里的 JSON：只做前端可读校验，字段检查由系统按连接器配置做 */
function parsePayloadDraft(text: string): { value?: unknown; error?: string } {
  if (!text.trim()) {
    return { error: '待投报文不能为空' };
  }
  try {
    return { value: JSON.parse(text) };
  } catch (reason) {
    return {
      error: `不是合法 JSON：${reason instanceof Error ? reason.message : String(reason)}`,
    };
  }
}

export default function DeadLetterPage() {
  const { message, modal } = AntdApp.useApp();
  const [searchParams] = useSearchParams();
  const [draft, setDraft] = useState<FilterDraft>(() => initialDraft(searchParams));
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [detail, setDetail] = useState<DbzDeadLetterVo | null>(null);
  const [payloadDraft, setPayloadDraft] = useState('');
  const [payloadError, setPayloadError] = useState<string | undefined>(undefined);
  const [savingPayload, setSavingPayload] = useState(false);
  const [selectedIds, setSelectedIds] = useState<Id[]>([]);
  const [acting, setActing] = useState(false);
  const [applied, setApplied] = useState<FilterDraft>(() => initialDraft(searchParams));
  const [exporting, setExporting] = useState(false);
  const [syncing, setSyncing] = useState(false);
  // 清理死信：物理删除索引，可选连 DLQ topic 的历史报文一起删
  const [purging, setPurging] = useState(false);
  const [purgeOpen, setPurgeOpen] = useState(false);
  const [purgeClearTopic, setPurgeClearTopic] = useState(false);
  const [purgePassword, setPurgePassword] = useState('');
  const [purgePasswordError, setPurgePasswordError] = useState<string | null>(null);
  const [handledOpen, setHandledOpen] = useState(false);
  const [handledTargets, setHandledTargets] = useState<DbzDeadLetterVo[]>([]);
  const [handledRemark, setHandledRemark] = useState('');

  /** 打开详情时把「待投报文（优先）或原始报文」放进编辑框 */
  const openDetail = useCallback((record: DbzDeadLetterVo) => {
    setDetail(record);
    setPayloadDraft(payloadText(record.pendingPayload ?? record.payload));
    setPayloadError(undefined);
  }, []);

  /** 死信只属于下游连接器，只取下游列表作为名称与筛选下拉 */
  const connectors = useAsync<ConnectorOption[]>(async () => {
    const sinks = await sinkConnectorApi.list();
    return sinks.map((item) => ({
      value: item.id,
      label: item.name,
      connectorId: item.id,
    }));
  }, [], [], 'dbz-dead-letter-connectors');

  const { data, loading, error, filters, pageNum, pageSize, search, reload, setPageNum, setPageSize } =
    usePagedQuery<DbzDeadLetterVo>((params) => deadLetterApi.page(params), {}, 10, 'dbz-dead-letter-page');

  /** 名称查找：死信只有下游，id 直接对应下游连接器 */
  const nameOf = useCallback(
    (connectorId: Id): string => {
      const option = connectors.data.find((item) => item.connectorId === connectorId);
      return option?.label ?? `下游 #${shortId(connectorId)}`;
    },
    [connectors.data],
  );

  const applyFilters = useCallback(
    (next: FilterDraft) => {
      setSelectedIds([]);
      setApplied(next);
      search(filterParams(next));
    },
    [search],
  );

  /** 所有筛选控件共用：先落草稿再立即查询，避免下拉与高级条件各自维护一份状态 */
  const changeFilter = (patch: Partial<FilterDraft>) => {
    const next = { ...draft, ...patch };
    setDraft(next);
    applyFilters(next);
  };

  const connectorOptions = useMemo(
    () => connectors.data.map((item) => ({ value: item.value, label: item.label })),
    [connectors.data],
  );

  /** 立即从 Kafka Connect 的 DLQ topic 增量同步一次（平时由 jobx 计划任务自动跑） */
  const syncDlq = async () => {
    setSyncing(true);
    try {
      const count = await deadLetterApi.sync();
      message.success(count > 0 ? `已从 DLQ 同步 ${count} 条死信` : 'DLQ 暂无新记录');
      reload();
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setSyncing(false);
    }
  };

  /** 清理：物理删除索引（沿用工具栏当前的全部筛选条件），可按需连 DLQ topic 一起清 */
  const purgeRecords = async () => {
    if (!purgePassword) {
      setPurgePasswordError('请输入审核口令；未设置时使用登录口令');
      return;
    }
    setPurging(true);
    setPurgePasswordError(null);
    try {
      // purge 是物理删除；后端该接口没有审核头闸门，因此先复用 adm 统一校验。
      const verified = await verifyAuditPassword(purgePassword);
      if (verified?.pswdKind === 'login') {
        message.info('当前账号未设置审核口令，已按登录口令校验通过');
      }
      await deadLetterApi.purge({
        connectorType: CONNECTOR_TYPE_SINK,
        connectorId: applied.connectorId,
        status: applied.status,
        topic: applied.topic?.trim() || undefined,
        failureCategory: applied.failureCategory,
        failureSubtype: applied.failureSubtype,
        reason: applied.reason?.trim() || undefined,
        startMs: applied.range?.[0]?.valueOf(),
        endMs: applied.range?.[1]?.valueOf(),
        remark: '页面「清理死信」按当前筛选清理',
        clearTopic: purgeClearTopic,
      });
      message.success(
        purgeClearTopic
          ? '已清理死信索引，并清空了 DLQ topic 的历史报文'
          : '已清理死信索引（DLQ topic 未改动）',
      );
      setPurgeOpen(false);
      setPurgePassword('');
      setSelectedIds([]);
      reload();
    } catch (reason) {
      setPurgePasswordError(errorMessage(reason));
    } finally {
      setPurging(false);
    }
  };

  /** 重投：不传 payload 按原始报文；传 payload 表示用修改后的待投报文（仅单条） */
  const retryRecords = async (records: DbzDeadLetterVo[], payload?: string) => {
    if (records.length === 0) {
      return;
    }
    setActing(true);
    try {
      const results = await deadLetterApi.retry({
        ids: records.map((item) => item.id),
        ...(payload ? { payload } : {}),
      });
      applyRetryResults(results);
      setSelectedIds([]);
      reload();
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setActing(false);
    }
  };

  /** 汇总逐条结果，并把单条详情上的最近重投结果同步刷新 */
  const applyRetryResults = (results: DbzDeadLetterRetryResultVo[]) => {
    const ok = results.filter((item) => item.success).length;
    const failed = results.filter((item) => !item.success);
    if (ok > 0) {
      message.success(`${ok} 条重投成功，已转为「已重投」`);
    }
    if (failed.length > 0) {
      modal.warning({
        title: `${failed.length} 条重投失败`,
        content: (
          <div className="dbz-status-detail">
            {failed.slice(0, 5).map((item) => (
              <div key={item.id} className="dbz-status-row">
                <span className="dbz-mono">#{shortId(item.id)}</span>
                <span className="dbz-status-row-value">{item.message}</span>
              </div>
            ))}
            {failed.length > 5 && <div>……其余 {failed.length - 5} 条见系统日志</div>}
          </div>
        ),
      });
    }

    const result = results.length === 1 ? results[0] : undefined;
    if (result) {
      setDetail((prev) =>
        prev && prev.id === result.id
          ? {
              ...prev,
              status: result.success ? 1 : prev.status,
              lastRetrySuccess: result.success,
              lastRetryMs: String(Date.now()),
              lastRetryMessage: result.message,
            }
          : prev,
      );
    }
  };

  /** 保存待投报文：只写 pending_payload 与编辑审计，不覆盖原始报文 */
  const savePendingPayload = async () => {
    if (!detail) {
      return;
    }
    const parsed = parsePayloadDraft(payloadDraft);
    if (parsed.error) {
      setPayloadError(parsed.error);
      return;
    }
    setPayloadError(undefined);
    setSavingPayload(true);
    try {
      const updated = await deadLetterApi.editPayload({
        id: detail.id,
        payload: payloadDraft,
      });
      setDetail(updated);
      setPayloadDraft(payloadText(updated.pendingPayload ?? updated.payload));
      message.success('待投报文已保存，原始报文未被覆盖');
      reload();
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setSavingPayload(false);
    }
  };

  /** 用编辑框里的报文直接重投 */
  const confirmRetryEdited = () => {
    if (!detail) {
      return;
    }
    const parsed = parsePayloadDraft(payloadDraft);
    if (parsed.error) {
      setPayloadError(parsed.error);
      return;
    }
    setPayloadError(undefined);
    modal.confirm({
      title: '用修改后的报文重投 1 条死信？',
      content:
        '待投报文单独保存，原始报文不会被覆盖；报文写回源主题后由 Kafka Connect 重新消费，成功即「已重投」，失败原因写回本条。',
      okText: '改后重投',
      cancelText: '取消',
      onOk: () => retryRecords([detail], payloadDraft),
    });
  };

  const discardRecords = (records: DbzDeadLetterVo[]) => {
    if (records.length === 0) {
      return;
    }
    modal.confirm({
      title: `废弃 ${records.length} 条死信？`,
      content: '废弃只改状态并记录处理时间，不删除报文；之后仍可在筛选「已废弃」时查看。',
      okText: '废弃',
      okButtonProps: { danger: true },
      cancelText: '取消',
      onOk: async () => {
        setActing(true);
        try {
          await deadLetterApi.discard({ ids: records.map((item) => item.id) });
          message.success(`已废弃 ${records.length} 条死信`);
          setSelectedIds([]);
          reload();
        } catch (reason) {
          message.error(errorMessage(reason));
        } finally {
          setActing(false);
        }
      },
    });
  };

  const confirmRetry = (records: DbzDeadLetterVo[]) => {
    if (records.length === 0) {
      return;
    }
    modal.confirm({
      title: `重投 ${records.length} 条死信？`,
      content:
        '把原始报文写回源主题，由 Kafka Connect 重新走一遍下游；成功即「已重投」，否则仍「待处理」。若源主题被多个下游订阅，它们都会再收到一次。',
      okText: '重投',
      cancelText: '取消',
      onOk: () => retryRecords(records),
    });
  };

  /** 打开「标记已人工处理」弹窗；处理说明必填，便于之后追溯 */
  const openMarkHandled = (records: DbzDeadLetterVo[]) => {
    if (records.length === 0) {
      return;
    }
    setHandledTargets(records);
    setHandledRemark('');
    setHandledOpen(true);
  };

  const submitMarkHandled = async () => {
    if (!handledRemark.trim()) {
      message.warning('请填写处理说明（在哪修的、怎么处理的）');
      return;
    }
    setActing(true);
    try {
      await deadLetterApi.markHandled({
        ids: handledTargets.map((item) => item.id),
        remark: handledRemark.trim(),
      });
      message.success(
        `已标记 ${handledTargets.length} 条为「已人工处理」；与「已废弃」的区别是问题已解决`,
      );
      setHandledOpen(false);
      setSelectedIds([]);
      setDetail(null);
      reload();
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setActing(false);
    }
  };

  /** 撤销人工处理：恢复为待处理，并清空处理人与说明 */
  const undoHandled = (records: DbzDeadLetterVo[]) => {
    if (records.length === 0) {
      return;
    }
    modal.confirm({
      title: `撤销 ${records.length} 条「已人工处理」？`,
      content: '撤销后恢复为「待处理」，处理人与处理说明会被清空，可重新重投或标记。',
      okText: '撤销',
      cancelText: '取消',
      onOk: async () => {
        setActing(true);
        try {
          await deadLetterApi.unmarkHandled({ ids: records.map((item) => item.id) });
          message.success(`已撤销 ${records.length} 条的人工处理结论`);
          setSelectedIds([]);
          setDetail(null);
          reload();
        } catch (reason) {
          message.error(errorMessage(reason));
        } finally {
          setActing(false);
        }
      },
    });
  };

  /** 导出当前筛选结果为 CSV：按页循环取全量，不导出未筛选的其它记录 */
  const exportCsv = async () => {
    setExporting(true);
    try {
      const list: DbzDeadLetterVo[] = [];
      let page = 1;
      for (;;) {
        const result = await deadLetterApi.page({
          ...filterParams(applied),
          _page: page,
          _size: 200,
        });
        list.push(...result.list);
        if (result.list.length === 0 || list.length >= result.total) {
          break;
        }
        page += 1;
      }

      const header = [
        '死信编号',
        '状态',
        '下游连接器',
        '连接器编号',
        'Topic',
        'Partition',
        'Offset',
        '记录主键',
        '失败分类',
        '失败子类',
        '失败原因',
        '失败详情',
        'Kafka 记录时间',
        '最近重投',
        '处理人',
        '处理时间',
        '处理说明',
        '创建时间',
      ];
      const rows = list.map((item) => [
        item.id,
        deadLetterStatusDic.find((entry) => entry.value === item.status)?.label ?? item.status,
        nameOf(item.connectorId),
        item.connectorId,
        item.topic,
        item.partition ?? '',
        item.offset ?? '',
        item.recordKey,
        deadLetterFailureCategoryDic.find((entry) => entry.value === item.failureCategory)?.label ??
          item.failureCategory,
        deadLetterFailureSubtypeDic.find((entry) => entry.value === item.failureSubtype)?.label ??
          item.failureSubtype,
        item.reason,
        item.failureDetail,
        formatMs(item.lastSeenMs),
        item.lastRetryMs ? `${item.lastRetrySuccess ? '成功' : '失败'} ${formatMs(item.lastRetryMs)}` : '',
        item.handledBy ?? '',
        item.handledMs ? formatMs(item.handledMs) : '',
        item.remark ?? '',
        formatMs(item.createMs),
      ]);
      const csv = [header, ...rows].map((row) => row.map(csvCell).join(',')).join('\r\n');

      const blob = new Blob([`\ufeff${csv}`], { type: 'text/csv;charset=utf-8' });
      const link = document.createElement('a');
      link.href = URL.createObjectURL(blob);
      link.download = `dead-letter-${Date.now()}.csv`;
      link.click();
      URL.revokeObjectURL(link.href);
      message.success(`已导出 ${list.length} 条（当前筛选范围）`);
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setExporting(false);
    }
  };

  /** 只有「待处理」可以重投；已人工处理与已废弃都是明确结论，单条与批量口径一致 */
  const canRetry = (record: DbzDeadLetterVo) => record.status === STATUS_PENDING;
  const isManualHandled = (record: DbzDeadLetterVo) =>
    record.status === STATUS_MANUAL_HANDLED;

  /** 复制完整原文：不做任何截断；剪贴板权限不可用时退回 execCommand */
  const copyFullText = async (text: string, label: string) => {
    try {
      await navigator.clipboard.writeText(text);
      message.success(`${label}已复制`);
      return;
    } catch {
      // 非安全上下文或浏览器未授予剪贴板权限，走临时 textarea 的旧实现
    }
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.style.position = 'fixed';
    textarea.style.opacity = '0';
    document.body.appendChild(textarea);
    textarea.select();
    const copied = document.execCommand('copy');
    textarea.remove();
    if (copied) {
      message.success(`${label}已复制`);
    } else {
      message.error('复制失败，请手动选择文本');
    }
  };

  /** 失败详情全文：列表弹层与详情页共用同一套展示与复制 */
  const failureDetailBlock = (text: string) => (
    <div className="dbz-failure-detail-popover">
      <Button size="small" icon={<CopyOutlined />} onClick={() => void copyFullText(text, '失败详情')}>
        复制
      </Button>
      <pre className="dbz-json-view">{text}</pre>
    </div>
  );

  /** 列头三态排序：null 回到接口默认顺序 */
  const [sort, setSort] = useState<SpecSort | null>(null);

  const handleSort = (next: SpecSort | null) => {
    setSort(next);
    search({ ...filters, _orderBy: next ? `${next.field}:${next.dir}` : undefined });
  };

  const columns: ColumnsType<DbzDeadLetterVo> = [
    {
      title: '连接器',
      key: 'connector',
      width: 147,
      fixed: 'left',
      ellipsis: true,
      render: (_, record) => (
        <div className="dbz-connector-cell">
          <span className="dbz-ellipsis" title={nameOf(record.connectorId)}>
            {nameOf(record.connectorId)}
          </span>
          <span className="dbz-mono dbz-id">#{shortId(record.connectorId)}</span>
        </div>
      ),
    },
    {
      title: '状态',
      dataIndex: 'status',
      width: 84,
      render: (value: DeadLetterStatus) => <StatusTag dic={deadLetterStatusDic} value={value} />,
    },
    {
      title: '失败分类',
      dataIndex: 'failureCategory',
      width: 92,
      render: (value: DeadLetterFailureCategory, record) => (
        <Space size={4} wrap>
          <StatusTag dic={deadLetterFailureCategoryDic} value={value} />
          {record.failureSubtype === 1 && (
            <Tag color="orange" bordered={false}>
              字段不合规
            </Tag>
          )}
        </Space>
      ),
    },
    {
      title: '失败原因',
      dataIndex: 'reason',
      width: 112,
      ellipsis: true,
      render: (reason: string, record) => (
        <div className="dbz-reason-cell">
          {record.failureDetail && (
            <Popover
              trigger="click"
              placement="topLeft"
              title="失败详情（全文）"
              content={failureDetailBlock(record.failureDetail)}
            >
              <Button
                type="text"
                size="small"
                icon={<InfoCircleOutlined />}
                aria-label="查看失败详情"
              />
            </Popover>
          )}
          <Tooltip title={reason}>
            <span className="dbz-ellipsis">{orDash(reason)}</span>
          </Tooltip>
        </div>
      ),
    },
    {
      title: '原始报文',
      dataIndex: 'payload',
      width: 78,
      ellipsis: true,
      render: (payload: unknown) => (
        <Tooltip
          placement="topLeft"
          styles={{ root: { maxWidth: 540 } }}
          title={<span className="dbz-payload-hint">{payloadText(payload)}</span>}
        >
          <span className="dbz-mono dbz-ellipsis">{payloadInline(payload)}</span>
        </Tooltip>
      ),
    },
    {
      // DLQ 记录不可变，一条死信就是一条 Kafka 记录，不再有「累计失败次数」；
      // 这里展示的是该 Kafka 记录的时间戳。
      title: '记录时间',
      dataIndex: 'lastSeenMs',
      width: 134,
      className: 'dbz-num',
      render: (ms: string) => formatMs(ms),
    },
    {
      title: '最近重投',
      key: 'lastRetry',
      width: 180,
      render: (_, record) =>
        record.lastRetryMs ? (
          <Tooltip title={record.lastRetryMessage ?? ''}>
            <Tag color={record.lastRetrySuccess ? 'success' : 'error'} bordered={false}>
              {record.lastRetrySuccess ? '成功' : '失败'} · {formatMs(record.lastRetryMs)}
            </Tag>
          </Tooltip>
        ) : (
          <Typography.Text type="secondary">未重投</Typography.Text>
        ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 196,
      fixed: 'right',
      render: (_, record) => (
        <Space size={4} wrap>
          <Button type="link" size="small" onClick={() => openDetail(record)}>
            详情
          </Button>
          {canRetry(record) && (
            <Button
              type="link"
              size="small"
              icon={<RedoOutlined />}
              onClick={() => confirmRetry([record])}
            >
              重投
            </Button>
          )}
          {record.status === STATUS_PENDING && (
            <>
              <Button
                type="link"
                size="small"
                icon={<CheckOutlined />}
                onClick={() => openMarkHandled([record])}
              >
                已处理
              </Button>
              <Button type="link" size="small" danger onClick={() => discardRecords([record])}>
                废弃
              </Button>
            </>
          )}
          {isManualHandled(record) && (
            <Button
              type="link"
              size="small"
              icon={<UndoOutlined />}
              loading={acting}
              onClick={() => undoHandled([record])}
            >
              撤销处理
            </Button>
          )}
        </Space>
      ),
    },
  ];

  const selectedRecords = data.list.filter((item) => selectedIds.includes(item.id));
  const retryTargets = selectedRecords.filter(canRetry);
  const pendingTargets = selectedRecords.filter((item) => item.status === STATUS_PENDING);
  const manualTargets = selectedRecords.filter(isManualHandled);
  /** 高级条件收起后仍要看得见「有几条在生效」，否则筛选会变成暗状态 */
  const advancedCount = [
    draft.failureCategory !== undefined,
    draft.failureSubtype !== undefined,
    Boolean(draft.topic?.trim()),
    Boolean(draft.range?.[0] && draft.range?.[1]),
  ].filter(Boolean).length;

  return (
    <Card variant="borderless">
      {/* 常用条件一行放下；低频条件收进「更多筛选」，七个条件不再把工具栏挤成多行 */}
      <div className="dbz-toolbar dbz-dead-filter-bar">
        <Select
          allowClear
          showSearch
          optionFilterProp="label"
          placeholder="连接器"
          style={{ width: 180 }}
          options={connectorOptions}
          loading={connectors.loading}
          notFoundContent={
            connectors.error
              ? '连接器列表加载失败，请刷新重试'
              : connectors.loading
                ? '加载中…'
                : '暂无连接器'
          }
          value={draft.connectorId}
          onChange={(value: Id | undefined) => changeFilter({ connectorId: value })}
        />
        <Select
          allowClear
          aria-label="死信状态"
          placeholder="状态"
          style={{ width: 120 }}
          options={dicOptions(deadLetterStatusDic)}
          value={draft.status}
          onChange={(value: DeadLetterStatus | undefined) => changeFilter({ status: value })}
        />
        <Input.Search
          allowClear
          placeholder="失败原因关键字"
          style={{ width: 200 }}
          value={draft.reason ?? ''}
          onChange={(event) => setDraft((prev) => ({ ...prev, reason: event.target.value }))}
          onClear={() => changeFilter({ reason: '' })}
          onSearch={() => applyFilters(draft)}
        />
        <Button
          type={advancedCount > 0 ? 'primary' : 'default'}
          icon={<FilterOutlined />}
          aria-expanded={advancedOpen}
          onClick={() => setAdvancedOpen((open) => !open)}
        >
          更多筛选{advancedCount > 0 ? ` (${advancedCount})` : ''}
        </Button>
        <Button
          onClick={() => {
            const next: FilterDraft = {};
            setDraft(next);
            applyFilters(next);
          }}
        >
          重置
        </Button>
      </div>

      {/* 内联展开而不是浮层：展开后不会盖住下面的批量操作按钮 */}
      {advancedOpen && (
        <div className="dbz-advanced-filters">
          <div className="dbz-advanced-filter-row">
            <span>失败分类</span>
            <Select
              allowClear
              aria-label="失败分类"
              placeholder="失败分类"
              style={{ width: 170 }}
              options={dicOptions(deadLetterFailureCategoryDic)}
              value={draft.failureCategory}
              onChange={(value: DeadLetterFailureCategory | undefined) =>
                changeFilter({ failureCategory: value })
              }
            />
          </div>
          <div className="dbz-advanced-filter-row">
            <span>失败子类</span>
            <Select
              allowClear
              aria-label="失败子类"
              placeholder="失败子类"
              style={{ width: 170 }}
              options={dicOptions(deadLetterFailureSubtypeDic)}
              value={draft.failureSubtype}
              onChange={(value: DeadLetterFailureSubtype | undefined) =>
                changeFilter({ failureSubtype: value })
              }
            />
          </div>
          <div className="dbz-advanced-filter-row">
            <span>topic</span>
            <Input.Search
              allowClear
              placeholder="topic 精确匹配"
              style={{ width: 180 }}
              value={draft.topic ?? ''}
              onChange={(event) => setDraft((prev) => ({ ...prev, topic: event.target.value }))}
              onClear={() => changeFilter({ topic: '' })}
              onSearch={() => applyFilters(draft)}
            />
          </div>
          <div className="dbz-advanced-filter-row">
            <span>失败时间</span>
            <DatePicker.RangePicker
              showTime
              style={{ width: 240 }}
              value={draft.range ?? null}
              onChange={(value) => changeFilter({ range: value as [Dayjs, Dayjs] | null })}
            />
          </div>
        </div>
      )}

      {/* 操作按「对选中记录」与「整页工具」分两组，筛选与操作各占一行 */}
      <div className="dbz-toolbar dbz-dead-action-bar">
        <Button
          icon={<CheckOutlined />}
          disabled={pendingTargets.length === 0}
          loading={acting}
          onClick={() => openMarkHandled(pendingTargets)}
        >
          标记已处理
        </Button>
        <Button
          icon={<RedoOutlined />}
          disabled={retryTargets.length === 0}
          loading={acting}
          onClick={() => confirmRetry(retryTargets)}
        >
          重投选中
        </Button>
        <Button
          danger
          icon={<DeleteOutlined />}
          disabled={pendingTargets.length === 0}
          loading={acting}
          onClick={() => discardRecords(pendingTargets)}
        >
          废弃选中
        </Button>
        <Button
          icon={<UndoOutlined />}
          disabled={manualTargets.length === 0}
          loading={acting}
          onClick={() => undoHandled(manualTargets)}
        >
          撤销处理
        </Button>

        <span className="dbz-toolbar-spacer" />

        <Button
          onClick={() => {
            setPurgeClearTopic(false);
            setPurgePassword('');
            setPurgePasswordError(null);
            setPurgeOpen(true);
          }}
        >
          清理
        </Button>
        <Button icon={<ExportOutlined />} loading={exporting} onClick={exportCsv}>
          导出 CSV
        </Button>
        <Button icon={<ReloadOutlined />} loading={syncing} onClick={syncDlq}>
          同步 DLQ
        </Button>
        <Button icon={<ReloadOutlined />} onClick={reload}>
          刷新
        </Button>
      </div>

      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="死信来自 Kafka Connect 的 DLQ topic"
        description="部署下游连接器时会自动开启错误容忍和死信投递，失败的记录会写入死信主题。点「同步死信」可立即拉取最新记录；重投会把报文写回源主题重新消费。"
      />

      {error && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          message="加载死信失败"
          description={errorMessage(error)}
          action={
            <Button size="small" onClick={reload}>
              重试
            </Button>
          }
        />
      )}

      <SpecTable<DbzDeadLetterVo>
        pageKey="dbz-dead-letter"
        onReload={reload}
        sort={sort}
        onSortChange={handleSort}
        minWidth={1120}
        rowKey="id"
        loading={loading}
        columns={columns}
        dataSource={data.list}
        rowSelection={{
          selectedRowKeys: selectedIds,
          onChange: (keys) => setSelectedIds(keys as Id[]),
          getCheckboxProps: (record) => ({ disabled: record.status === 1 || record.status === 2 }),
        }}
        locale={{ emptyText: loading ? '加载中…' : '暂无死信记录' }}
        pagination={{
          current: pageNum,
          pageSize,
          total: data.total,
          showSizeChanger: true,
          showTotal: (total) => `共 ${total} 条`,
          onChange: (page, size) => {
            if (size !== pageSize) {
              setPageSize(size);
            } else {
              setPageNum(page);
            }
          },
        }}
      />

      <Modal
        open={handledOpen}
        title={`标记 ${handledTargets.length} 条为「已人工处理」`}
        okText="确认标记"
        cancelText="取消"
        confirmLoading={acting}
        onOk={submitMarkHandled}
        onCancel={() => setHandledOpen(false)}
        destroyOnHidden
      >
        <Typography.Paragraph type="secondary" style={{ marginTop: 8 }}>
          表示问题已在别处修好，不再需要重投；与「已废弃」不同，后者表示不再处理。处理人与时间由系统记录，之后可撤销。
        </Typography.Paragraph>
        <Input.TextArea
          rows={4}
          maxLength={500}
          showCount
          placeholder="请填写处理说明，例如：在目标库补录后已人工处理"
          value={handledRemark}
          onChange={(event) => setHandledRemark(event.target.value)}
        />
      </Modal>

      <Drawer
        open={Boolean(detail)}
        title={detail ? `死信详情 · #${shortId(detail.id)}` : '死信详情'}
        width="min(760px, 94vw)"
        onClose={() => setDetail(null)}
        extra={
          detail && (
            <Space>
              {canRetry(detail) && (
                <Button
                  icon={<RedoOutlined />}
                  loading={acting}
                  onClick={() => confirmRetry([detail])}
                >
                  按原报文重投
                </Button>
              )}
              {detail.status === STATUS_PENDING && (
                <Button
                  icon={<CheckOutlined />}
                  loading={acting}
                  onClick={() => openMarkHandled([detail])}
                >
                  标记已处理
                </Button>
              )}
              {detail.status === STATUS_PENDING && (
                <Button danger icon={<DeleteOutlined />} loading={acting} onClick={() => discardRecords([detail])}>
                  废弃
                </Button>
              )}
              {isManualHandled(detail) && (
                <Button
                  icon={<UndoOutlined />}
                  loading={acting}
                  onClick={() => undoHandled([detail])}
                >
                  撤销处理
                </Button>
              )}
            </Space>
          )
        }
      >
        {detail && (
          <div className="dbz-status-detail">
            {detail.lastRetryMs && (
              <Alert
                showIcon
                style={{ marginBottom: 8 }}
                type={detail.lastRetrySuccess ? 'success' : 'error'}
                message={detail.lastRetrySuccess ? '最近一次重投成功' : '最近一次重投仍失败'}
                description={`${detail.lastRetryMessage ?? ''}（${formatMs(detail.lastRetryMs)}）`}
              />
            )}
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">状态</span>
              <span className="dbz-status-row-value">
                <StatusTag dic={deadLetterStatusDic} value={detail.status} />
              </span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">连接器</span>
              <span className="dbz-status-row-value">
                {nameOf(detail.connectorId)}
                <span className="dbz-mono dbz-id"> #{shortId(detail.connectorId)}</span>
              </span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">失败分类</span>
              <span className="dbz-status-row-value">
                <Space size={6} wrap>
                  <StatusTag dic={deadLetterFailureCategoryDic} value={detail.failureCategory} />
                  <StatusTag dic={deadLetterFailureSubtypeDic} value={detail.failureSubtype} />
                </Space>
              </span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">Topic</span>
              <span className="dbz-status-row-value dbz-mono">{orDash(detail.topic)}</span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">分区 / Offset</span>
              <span className="dbz-status-row-value dbz-mono">
                {detail.partition ?? '—'} / {detail.offset ?? '—'}
              </span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">记录主键</span>
              <span className="dbz-status-row-value dbz-mono">{orDash(detail.recordKey)}</span>
            </div>
            <div className="dbz-status-row">
              <span className="dbz-status-row-label">Kafka 记录时间</span>
              <span className="dbz-status-row-value">{formatMs(detail.lastSeenMs)}</span>
            </div>
            {detail.handledMs && (
              <div className="dbz-status-row">
                <span className="dbz-status-row-label">处理时间</span>
                <span className="dbz-status-row-value">{formatMs(detail.handledMs)}</span>
              </div>
            )}
            {detail.handledBy && (
              <div className="dbz-status-row">
                <span className="dbz-status-row-label">处理人</span>
                <span className="dbz-status-row-value">#{shortId(detail.handledBy)}</span>
              </div>
            )}
            {detail.remark && (
              <div className="dbz-status-row">
                <span className="dbz-status-row-label">处理说明</span>
                <span className="dbz-status-row-value">{detail.remark}</span>
              </div>
            )}

            <Typography.Title level={5} style={{ marginTop: 16 }}>
              失败原因
            </Typography.Title>
            <Typography.Text strong>{orDash(detail.reason)}</Typography.Text>

            <div className="dbz-detail-section-head">
              <Typography.Title level={5} style={{ margin: 0 }}>
                失败详情
              </Typography.Title>
              {detail.failureDetail && (
                <Button
                  type="text"
                  size="small"
                  icon={<CopyOutlined />}
                  aria-label="复制失败详情"
                  onClick={() => void copyFullText(detail.failureDetail, '失败详情')}
                />
              )}
            </div>
            {detail.failureDetail ? (
              <pre className="dbz-json-view">{detail.failureDetail}</pre>
            ) : (
              <Typography.Text type="secondary">没有失败详情</Typography.Text>
            )}

            <Row gutter={16} style={{ marginTop: 16 }}>
              <Col span={detail.canEditPayload ? 12 : 24}>
                <div className="dbz-detail-section-head">
                  <Typography.Title level={5} style={{ margin: 0 }}>
                    原始报文（永不覆盖）
                  </Typography.Title>
                  <Button
                    type="text"
                    size="small"
                    icon={<CopyOutlined />}
                    aria-label="复制原始报文"
                    onClick={() => void copyFullText(payloadText(detail.payload), '原始报文')}
                  />
                </div>
                <pre className="dbz-json-view">{payloadText(detail.payload)}</pre>
              </Col>
              {detail.canEditPayload && (
                <Col span={12}>
                  <Typography.Title level={5}>已保存的待投报文</Typography.Title>
                  {detail.pendingPayload ? (
                    <>
                      <div className="dbz-payload-meta">
                        <span>
                          编辑人
                          {detail.payloadEditedBy
                            ? ` #${shortId(detail.payloadEditedBy)}`
                            : '未知'}
                        </span>
                        <span>
                          {detail.payloadEditedMs ? formatMs(detail.payloadEditedMs) : ''}
                        </span>
                      </div>
                      <pre className="dbz-json-view">
                        {payloadText(detail.pendingPayload)}
                      </pre>
                    </>
                  ) : (
                    <Empty
                      image={Empty.PRESENTED_IMAGE_SIMPLE}
                      description="还没有保存过待投报文，下面是按当前内容提交"
                    />
                  )}
                </Col>
              )}
            </Row>

            {detail.canEditPayload ? (
              <>
                <Alert
                  type="info"
                  showIcon
                  style={{ marginTop: 16 }}
                  message="修改报文与校验说明"
                  description="提交前会检查 JSON 格式；下游配置里声明了主键时还会检查主键。"
                />
                <Typography.Title level={5} style={{ marginTop: 16 }}>
                  <EditOutlined /> 编辑待投报文
                </Typography.Title>
                <Input.TextArea
                  className="dbz-json-editor"
                  value={payloadDraft}
                  status={payloadError ? 'error' : undefined}
                  autoSize={{ minRows: 10, maxRows: 18 }}
                  onChange={(event) => {
                    setPayloadDraft(event.target.value);
                    setPayloadError(undefined);
                  }}
                />
                {payloadError && (
                  <Alert
                    type="error"
                    showIcon
                    style={{ marginTop: 8 }}
                    message="报文校验未通过"
                    description={payloadError}
                  />
                )}
                <Space style={{ marginTop: 12 }} wrap>
                  <Button
                    icon={<SaveOutlined />}
                    loading={savingPayload}
                    onClick={savePendingPayload}
                  >
                    保存待投
                  </Button>
                  <Button
                    type="primary"
                    icon={<RedoOutlined />}
                    loading={acting}
                    disabled={detail.status !== STATUS_PENDING}
                    onClick={confirmRetryEdited}
                  >
                    改后重投
                  </Button>
                  <Button
                    icon={<UndoOutlined />}
                    onClick={() => {
                      setPayloadDraft(payloadText(detail.pendingPayload ?? detail.payload));
                      setPayloadError(undefined);
                    }}
                  >
                    恢复
                  </Button>
                </Space>
              </>
            ) : (
              <Alert
                type="warning"
                showIcon
                icon={<WarningOutlined />}
                style={{ marginTop: 16 }}
                message="该记录不允许修改报文"
                description="只有「字段不合规」类的死信可以改报文重投；其他类型只能按原报文重投或废弃。"
              />
            )}

            {detail.status === 1 && (
              <Tag color="success" icon={<CheckCircleOutlined />} style={{ marginTop: 12 }}>
                已重投，无需再处理
              </Tag>
            )}
            {detail.status === 2 && (
              <Tag color="default" icon={<CheckCircleOutlined />} style={{ marginTop: 12 }}>
                已废弃，仅保留追溯
              </Tag>
            )}
            {detail.status === STATUS_MANUAL_HANDLED && (
              <Tag color="processing" icon={<CheckOutlined />} style={{ marginTop: 12 }}>
                已人工处理：问题已在别处解决，可撤销
              </Tag>
            )}
          </div>
        )}
      </Drawer>

      <Modal
        title="清理死信"
        open={purgeOpen}
        okText="校验口令并清理"
        okButtonProps={{ danger: true, loading: purging, disabled: !purgePassword }}
        onOk={() => void purgeRecords()}
        onCancel={() => { if (!purging) setPurgeOpen(false); }}
      >
        <Alert
          type="error"
          showIcon
          icon={<WarningOutlined />}
          message="物理删除，不可恢复"
          description="「废弃」只改状态、保留记录；清理会从列表里彻底删除。"
        />
        <div style={{ marginTop: 12 }}>
          清理范围：{purgeScopeText(applied)}。条件取自工具栏当前筛选，要缩小范围请先改筛选再清理。
        </div>
        <Checkbox
          style={{ marginTop: 12 }}
          checked={purgeClearTopic}
          onChange={(event) => setPurgeClearTopic(event.target.checked)}
        >
          同时清空 DLQ topic 的历史报文（Kafka DeleteRecords，topic 与分区保留）
        </Checkbox>
        <Typography.Paragraph type="secondary" style={{ marginTop: 8, marginBottom: 0 }}>
          不勾选时只删 dbz 的索引，Kafka 里的报文仍按 topic 的 retention 保留；
          勾选后报文被物理删除，之后无法再重投。Kafka 只能按分区前缀截断，这一步是整个
          topic 生效、不受上面的筛选条件限制。
        </Typography.Paragraph>
        <div style={{ marginTop: 12 }}>
          <AuditPasswordField
            id="dead-letter-purge-password"
            value={purgePassword}
            onChange={(value) => { setPurgePassword(value); setPurgePasswordError(null); }}
            error={purgePasswordError ?? undefined}
            disabled={purging}
          />
        </div>
      </Modal>
    </Card>
  );
}
