/** 问题队列：紧凑概览、组合筛选、问题组分页；完整证据在抽屉中逐级打开。 */
import { Alert, Button, DatePicker, Input, InputNumber, Select, Tag, Tooltip, Typography } from '@/components/legacy-ui';
import { ResetFiltersButton } from '@/components/ui/primitives';
import { FilterOutlined, ReloadOutlined, WarningOutlined } from '@/components/icons';
import dayjs, { type Dayjs } from "@/lib/dayjs";
import { useEffect, useMemo, useState, type ChangeEvent } from 'react';
import { deadLetterApi } from '../../api/dead-letter';
import type {
  DbzDeadLetterGroupVo,
  DeadLetterStatus,
  Id,
} from '../../api/types';
import type { ApiError, QueryParams } from '../../api/client';
import { SpecTable, type SpecSort } from '../../components/SpecTable';
import type { ColumnsType } from '../../components/table-types';
import { deadLetterStatusDic, dicOptions } from '../../dic';
import { useAsync } from '../../hooks/useAsync';
import { usePagedQuery } from '../../hooks/usePagedQuery';
import { formatMs, orDash, shortId } from '../../utils/format';
import { errorFamilyLabel } from './evidence';
import { ErrorBlock } from './evidence';

export interface GroupFilterDraft {
  connectorId?: Id;
  status?: DeadLetterStatus;
  keyword?: string;
  topic?: string;
  errorCode?: string;
  errorFamily?: string;
  recordKey?: string;
  partition?: number;
  offset?: number;
  dlqTopic?: string;
  dlqPartition?: number;
  dlqOffset?: number;
  evidenceComplete?: boolean;
  range?: [Dayjs | null, Dayjs | null] | null;
}

export const ERROR_FAMILY_OPTIONS = [
  { value: 'transport_timeout', label: '传输 / 超时' },
  { value: 'data_format', label: '数据格式' },
  { value: 'field_validation', label: '字段校验' },
  { value: 'constraint_violation', label: '约束冲突' },
  { value: 'serialization', label: '序列化' },
  { value: 'connection_config', label: '连接 / 配置' },
  { value: 'downstream_business', label: '下游业务' },
  { value: 'unknown', label: '未知' },
  { value: 'legacy', label: '历史回填' },
];

export function groupFilterParams(draft: GroupFilterDraft): QueryParams {
  return {
    connectorId: draft.connectorId,
    status: draft.status,
    keyword: draft.keyword?.trim() || undefined,
    topic: draft.topic?.trim() || undefined,
    errorCode: draft.errorCode?.trim() || undefined,
    errorFamily: draft.errorFamily || undefined,
    recordKey: draft.recordKey?.trim() || undefined,
    partition: draft.partition,
    offset: draft.offset,
    dlqTopic: draft.dlqTopic?.trim() || undefined,
    dlqPartition: draft.dlqPartition,
    dlqOffset: draft.dlqOffset,
    evidenceComplete: draft.evidenceComplete,
    startMs: draft.range?.[0]?.valueOf(),
    endMs: draft.range?.[1]?.valueOf(),
  };
}

function numberParam(params: URLSearchParams, key: string): number | undefined {
  const raw = params.get(key);
  if (raw === null || raw === '') return undefined;
  const value = Number(raw);
  return Number.isFinite(value) ? value : undefined;
}

export function initialGroupDraft(params: URLSearchParams): GroupFilterDraft {
  // 老深链只有 connectorId/status/startMs；一旦用户操作过问题队列，就以 g* 为准，
  // 不再从“全部死信记录”的旧条件回填，避免重置后又被旧筛选带回来。
  const inheritLegacy = params.get('gInit') !== '1';
  const legacyStatus = inheritLegacy ? numberParam(params, 'status') : undefined;
  const status = numberParam(params, 'gStatus') ?? legacyStatus;
  const evidence = params.get('gEvidence');
  const start = numberParam(params, 'gStartMs') ?? (inheritLegacy ? numberParam(params, 'startMs') : undefined);
  const end = numberParam(params, 'gEndMs') ?? (inheritLegacy ? numberParam(params, 'endMs') : undefined);
  const range = start && end ? [dayjs(start), dayjs(end)] as [Dayjs, Dayjs] : null;
  return {
    connectorId: params.get('gConnectorId') ?? (inheritLegacy ? params.get('connectorId') : undefined) ?? undefined,
    status: status === 0 || status === 1 || status === 2 || status === 3 ? status : undefined,
    keyword: params.get('gKeyword') ?? undefined,
    topic: params.get('gTopic') ?? undefined,
    errorCode: params.get('gErrorCode') ?? undefined,
    errorFamily: params.get('gFamily') ?? undefined,
    recordKey: params.get('gRecordKey') ?? undefined,
    partition: numberParam(params, 'gPartition'),
    offset: numberParam(params, 'gOffset'),
    dlqTopic: params.get('gDlqTopic') ?? undefined,
    dlqPartition: numberParam(params, 'gDlqPartition'),
    dlqOffset: numberParam(params, 'gDlqOffset'),
    evidenceComplete: evidence === '0' ? false : evidence === '1' ? true : undefined,
    range: range?.[0] && range?.[1] ? range : null,
  };
}

function serializeDraft(draft: GroupFilterDraft): Record<string, string | undefined> {
  return {
    gConnectorId: draft.connectorId,
    gStatus: draft.status === undefined ? undefined : String(draft.status),
    gKeyword: draft.keyword?.trim() || undefined,
    gTopic: draft.topic?.trim() || undefined,
    gErrorCode: draft.errorCode?.trim() || undefined,
    gFamily: draft.errorFamily,
    gRecordKey: draft.recordKey?.trim() || undefined,
    gPartition: draft.partition === undefined ? undefined : String(draft.partition),
    gOffset: draft.offset === undefined ? undefined : String(draft.offset),
    gDlqTopic: draft.dlqTopic?.trim() || undefined,
    gDlqPartition: draft.dlqPartition === undefined ? undefined : String(draft.dlqPartition),
    gDlqOffset: draft.dlqOffset === undefined ? undefined : String(draft.dlqOffset),
    gEvidence: draft.evidenceComplete === undefined ? undefined : draft.evidenceComplete ? '1' : '0',
    gStartMs: draft.range?.[0] ? String(draft.range[0].valueOf()) : undefined,
    gEndMs: draft.range?.[1] ? String(draft.range[1].valueOf()) : undefined,
  };
}

export default function QueuePanel({
  initialParams,
  connectorOptions,
  connectorsLoading,
  connectorsError,
  dataVersion,
  onOpenGroup,
  onUrlChange,
  onSync,
  syncing,
}: {
  initialParams: URLSearchParams;
  connectorOptions: { value: Id; label: string }[];
  connectorsLoading: boolean;
  connectorsError: ApiError | null;
  dataVersion: number;
  onOpenGroup: (group: DbzDeadLetterGroupVo) => void;
  onUrlChange: (patch: Record<string, string | number | undefined>) => void;
  onSync: () => void;
  syncing: boolean;
}) {
  const [initial] = useState(() => initialGroupDraft(initialParams));
  const [draft, setDraft] = useState<GroupFilterDraft>(initial);
  const [advancedOpen, setAdvancedOpen] = useState(() => Boolean(
    initial.errorCode || initial.recordKey || initial.partition !== undefined ||
    initial.offset !== undefined || initial.dlqTopic || initial.dlqPartition !== undefined ||
    initial.dlqOffset !== undefined,
  ));
  const [sort, setSort] = useState<SpecSort | null>(null);

  const groups = usePagedQuery<DbzDeadLetterGroupVo>(
    (params) => deadLetterApi.groupPage(params),
    { ...groupFilterParams(initial), _orderBy: 'lastSeenMs:desc,id:desc' },
    Math.max(1, Math.min(200, Number(initialParams.get('gSize')) || 10)),
    'dbz-dead-letter-groups',
    Math.max(1, Number(initialParams.get('gPage')) || 1),
  );
  const overview = useAsync(
    () => deadLetterApi.overview({ connectorId: draft.connectorId }),
    [draft.connectorId],
    null,
    'dbz-dead-letter-overview',
  );

  useEffect(() => {
    if (dataVersion > 0) {
      groups.reload();
      overview.reload();
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dataVersion]);

  const apply = (next: GroupFilterDraft) => {
    setDraft(next);
    groups.search(groupFilterParams(next));
    onUrlChange({
      ...serializeDraft(next),
      gInit: '1',
      gPage: undefined,
      // 保留全部记录的旧筛选，切回 Tab 与浏览器返回时不丢；两套条件使用独立键。
    });
  };

  const patch = (partial: Partial<GroupFilterDraft>) => apply({ ...draft, ...partial });

  const reset = () => {
    const next: GroupFilterDraft = {};
    apply(next);
    setSort(null);
  };

  const handleSort = (next: SpecSort | null) => {
    setSort(next);
    groups.search({
      ...groups.filters,
      _orderBy: next ? `${next.field}:${next.dir}` : 'lastSeenMs:desc,id:desc',
    });
  };

  const advancedCount = [
    draft.errorCode,
    draft.recordKey,
    draft.partition !== undefined,
    draft.offset !== undefined,
    draft.dlqTopic,
    draft.dlqPartition !== undefined,
    draft.dlqOffset !== undefined,
  ].filter(Boolean).length;

  const columns = useMemo<ColumnsType<DbzDeadLetterGroupVo>>(() => [
    {
      title: '优先问题',
      key: 'issue',
      width: 300,
      fixed: 'left',
      render: (_, group) => (
        <div className="dbz-group-issue-cell">
          <div className="dbz-group-issue-title">
            <Button type="link" size="small" onClick={() => onOpenGroup(group)}>
              {orDash(group.errorCode)}
            </Button>
            <Tag color="warning">{errorFamilyLabel(group.errorFamily)}</Tag>
            {!group.evidenceComplete && <Tag color="warning">证据缺口</Tag>}
          </div>
          <Tooltip title={group.normalizedReason || group.reason}>
            <span className="dbz-ellipsis dbz-group-reason">{group.normalizedReason || group.reason}</span>
          </Tooltip>
          <Tooltip title={group.exceptionClass ?? ''}>
            <span className="dbz-mono dbz-ellipsis dbz-group-exception">{group.exceptionClass || '异常类未保存'}</span>
          </Tooltip>
        </div>
      ),
    },
    {
      title: '连接器 / Topic',
      key: 'connector',
      width: 190,
      render: (_, group) => (
        <div className="dbz-group-connector-cell">
          <span className="dbz-ellipsis" title={group.connectorName}>{orDash(group.connectorName)}</span>
          <span className="dbz-mono dbz-ellipsis" title={group.topic}>{orDash(group.topic)}</span>
          <span className="dbz-mono dbz-id">#{shortId(group.connectorId)}</span>
        </div>
      ),
    },
    {
      title: '待处理',
      dataIndex: 'pendingCount',
      width: 82,
      align: 'right',
      sorter: true,
      render: (value: number) => <strong className={value > 0 ? 'dbz-num-danger' : 'dbz-num-muted'}>{value}</strong>,
    },
    { title: '已写回待核实', dataIndex: 'retriedCount', width: 112, align: 'right', sorter: true },
    { title: '人工 / 废弃', key: 'closedCounts', width: 104, align: 'right', render: (_, g) => `${g.manualHandledCount} / ${g.discardedCount}` },
    { title: '失败事件', dataIndex: 'eventCount', width: 88, align: 'right', sorter: true },
    { title: '数据实例', dataIndex: 'recordCount', width: 88, align: 'right', sorter: true },
    { title: '重投', dataIndex: 'retryCount', width: 72, align: 'right', sorter: true },
    {
      title: '最近发生',
      dataIndex: 'lastSeenMs',
      width: 150,
      sorter: true,
      render: (value: string | number) => formatMs(value),
    },
    {
      title: '恢复判定',
      key: 'recovery',
      width: 132,
      render: (_, group) => (
        <Tooltip title="dbz 没有下游成功回执；需等待再次处理或到目标系统核实，不能凭写回成功判定恢复。">
          <Tag>{group.recoveryState === 'unverifiable' ? '无法自动关联恢复' : orDash(group.recoveryState)}</Tag>
        </Tooltip>
      ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 96,
      fixed: 'right',
      render: (_, group) => <Button type="link" size="small" onClick={() => onOpenGroup(group)}>查看组</Button>,
    },
  ], [onOpenGroup]);

  const ov = overview.data;
  const metric = (label: string, value: number | undefined, hint: string, onClick?: () => void, active?: boolean) => (
    <button
      type="button"
      className={`dbz-overview-metric ${onClick ? 'is-clickable' : ''} ${active ? 'is-active' : ''}`}
      onClick={onClick}
      disabled={!onClick}
      title={hint}
    >
      <span>{label}</span>
      <strong>{value ?? '--'}</strong>
      <small>{hint}</small>
    </button>
  );

  return (
    <div className="dbz-queue-panel">
      {overview.error && (
        <ErrorBlock error={overview.error} onRetry={overview.reload} noun="问题概览" />
      )}
      <section className="dbz-overview-strip" aria-label="死信问题概览">
        {metric('待处理问题组', ov?.pendingGroupCount, `共 ${ov?.groupCount ?? '--'} 个保留组`, () => patch({ status: 0 }), draft.status === 0)}
        {metric('待处理记录', ov?.pendingCount, '仍可重投或终结', () => patch({ status: 0 }), draft.status === 0)}
        {metric('近 24h 事件', ov?.last24hEventCount, '首次出现的 DLQ 事件')}
        {metric('已写回待核实', ov?.retriedCount, '不是下游恢复数', () => patch({ status: 1 }), draft.status === 1)}
        {metric('重投尝试', ov?.retryAttemptCount, '不可变历史总数')}
        {metric('证据缺口组', ov?.evidenceIncompleteGroupCount, '历史或截断证据', () => patch({ evidenceComplete: false }), draft.evidenceComplete === false)}
        {metric('恢复无法关联', ov?.unverifiableRecoveryGroupCount, '无下游成功回执')}
      </section>
      <div className="dbz-overview-foot">
        <span>
          当前保留记录 <strong>{ov?.recordCount ?? '--'}</strong> 条 · 人工终结 {ov?.manualHandledCount ?? '--'} · 废弃 {ov?.discardedCount ?? '--'}
        </span>
        <span>{ov ? `概览生成于 ${formatMs(ov.generatedAtMs)}` : '概览加载中…'}</span>
      </div>

      <div className="dbz-toolbar dbz-group-filter-bar">
        <Select
          allowClear
          showSearch
          optionFilterProp="label"
          placeholder="下游连接器"
          style={{ width: 170 }}
          options={connectorOptions}
          loading={connectorsLoading}
          value={draft.connectorId}
          onChange={(value: Id | undefined) => patch({ connectorId: value })}
        />
        <Select
          allowClear
          aria-label="问题组状态"
          placeholder="组内状态"
          style={{ width: 126 }}
          options={dicOptions(deadLetterStatusDic)}
          value={draft.status}
          onChange={(value: DeadLetterStatus | undefined) => patch({ status: value })}
        />
        <Input.Search
          allowClear
          placeholder="连接器 / topic / 错误 / 记录键"
          style={{ width: 230 }}
          value={draft.keyword ?? ''}
          onChange={(event) => setDraft((prev) => ({ ...prev, keyword: event.target.value }))}
          onClear={() => patch({ keyword: '' })}
          onSearch={() => apply(draft)}
        />
        <Select
          allowClear
          aria-label="错误族"
          placeholder="错误族"
          style={{ width: 145 }}
          options={ERROR_FAMILY_OPTIONS}
          value={draft.errorFamily}
          onChange={(value: string | undefined) => patch({ errorFamily: value })}
        />
        <Button
          type={advancedCount > 0 ? 'primary' : 'default'}
          icon={<FilterOutlined />}
          aria-expanded={advancedOpen}
          onClick={() => setAdvancedOpen((open) => !open)}
        >更多筛选{advancedCount > 0 ? ` (${advancedCount})` : ''}</Button>
        <ResetFiltersButton onReset={reset} />
        <span className="dbz-toolbar-spacer" />
        <Button icon={<ReloadOutlined />} loading={syncing} onClick={onSync}>同步 DLQ</Button>
        <Button icon={<ReloadOutlined />} loading={groups.loading} onClick={groups.reload}>刷新问题</Button>
      </div>
      {connectorsError && (
        <Alert
          type="warning"
          showIcon
          message="连接器名称下拉加载失败"
          description="不影响按已有 connectorId 查询；可稍后刷新页面重试。"
        />
      )}

      {advancedOpen && (
        <div className="dbz-advanced-filters dbz-group-advanced">
          <label><span>源 topic</span><Input value={draft.topic ?? ''} onChange={(e: ChangeEvent<HTMLInputElement>) => setDraft({ ...draft, topic: e.target.value })} onBlur={() => patch({ topic: draft.topic })} onPressEnter={() => patch({ topic: draft.topic })} /></label>
          <label><span>错误码</span><Input value={draft.errorCode ?? ''} onChange={(e: ChangeEvent<HTMLInputElement>) => setDraft({ ...draft, errorCode: e.target.value })} onBlur={() => patch({ errorCode: draft.errorCode })} onPressEnter={() => patch({ errorCode: draft.errorCode })} /></label>
          <label><span>记录键</span><Input value={draft.recordKey ?? ''} onChange={(e: ChangeEvent<HTMLInputElement>) => setDraft({ ...draft, recordKey: e.target.value })} onBlur={() => patch({ recordKey: draft.recordKey })} onPressEnter={() => patch({ recordKey: draft.recordKey })} /></label>
          <label><span>源分区</span><InputNumber value={draft.partition} onChange={(value) => patch({ partition: value ?? undefined })} /></label>
          <label><span>源 Offset</span><InputNumber value={draft.offset} onChange={(value) => patch({ offset: value ?? undefined })} /></label>
          <label><span>DLQ topic</span><Input value={draft.dlqTopic ?? ''} onChange={(e: ChangeEvent<HTMLInputElement>) => setDraft({ ...draft, dlqTopic: e.target.value })} onBlur={() => patch({ dlqTopic: draft.dlqTopic })} onPressEnter={() => patch({ dlqTopic: draft.dlqTopic })} /></label>
          <label><span>DLQ 分区</span><InputNumber value={draft.dlqPartition} onChange={(value) => patch({ dlqPartition: value ?? undefined })} /></label>
          <label><span>DLQ Offset</span><InputNumber value={draft.dlqOffset} onChange={(value) => patch({ dlqOffset: value ?? undefined })} /></label>
          <label><span>证据状态</span>
            <Select
              allowClear
              placeholder="全部"
              style={{ width: 130 }}
              value={draft.evidenceComplete}
              options={[{ value: false, label: '证据不完整' }, { value: true, label: '证据完整' }]}
              onChange={(value: boolean | undefined) => patch({ evidenceComplete: value })}
            />
          </label>
          <label className="dbz-group-range"><span>最近失败时间</span>
            <DatePicker.RangePicker
              showTime
              value={draft.range ?? null}
              onChange={(value) => patch({ range: value })}
            />
          </label>
          <Typography.Text type="secondary">时间筛选作用于最近失败时间；不选时由后端限定默认窗口。</Typography.Text>
        </div>
      )}

      <Alert
        type="warning"
        showIcon
        icon={<WarningOutlined />}
        className="dbz-recovery-alert"
        message="「已写回」只表示重投报文成功写入源 topic"
        description="记录会等待 Connect 再次处理；dbz 没有下游成功回执，不会自动标记“已恢复”。人工处理表示已在别处解决，废弃表示不再处理。"
      />
      <ErrorBlock error={groups.error} onRetry={groups.reload} noun="问题组" />

      <SpecTable<DbzDeadLetterGroupVo>
        pageKey="dbz-dead-letter-groups"
        onReload={groups.reload}
        sort={sort}
        onSortChange={handleSort}
        minWidth={1320}
        rowKey="id"
        loading={groups.loading}
        columns={columns}
        dataSource={groups.data.list}
        locale={{
          emptyText: groups.loading
            ? '正在聚合问题…'
            : groups.error
              ? '问题组暂不可用'
              : '当前筛选下没有问题组；可重置筛选，或同步 DLQ 后再看。',
        }}
        onRow={(group) => ({
          onClick: (event: React.MouseEvent<HTMLElement>) => {
            if ((event.target as HTMLElement).closest('button,a,input,select,label')) return;
            onOpenGroup(group);
          },
          style: { cursor: 'pointer' },
        })}
        pagination={{
          current: groups.pageNum,
          pageSize: groups.pageSize,
          total: groups.data.total,
          showSizeChanger: true,
          showTotal: (total: number) => `共 ${total} 个问题组`,
          onChange: (page, size) => {
            if (size !== groups.pageSize) {
              groups.setPageSize(size);
              onUrlChange({ gSize: size, gPage: 1 });
            } else {
              groups.setPageNum(page);
              onUrlChange({ gPage: page });
            }
          },
        }}
      />
    </div>
  );
}
