/** 问题队列：紧凑概览、组合筛选、问题组分页；完整证据在抽屉中逐级打开。 */
import { Alert, Button, Select, Tag, Tooltip } from '@/components/legacy-ui';
import { ResetFiltersButton, SearchInput, StatCard, StatCardRow } from '@/components/ui/primitives';
import { ReloadOutlined, WarningOutlined } from '@/components/icons';
import { useEffect, useMemo, useState } from 'react';
import { deadLetterApi } from '../../api/dead-letter';
import type {
  DbzDeadLetterGroupVo,
  DeadLetterStatus,
  Id,
} from '../../api/types';
import type { ApiError } from '../../api/client';
import {
  SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort,
} from '../../components/SpecTable';
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';
import { deadLetterStatusDic, dicOptions } from '../../dic';
import { useAsync } from '@/lib/useAsync';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { formatMs, orDash, shortId } from '@/lib/format';
import { errorFamilyLabel } from './evidence';
import { ErrorBlock } from './evidence';

/**
 * 组级条件：这三项不是某一列的值，而是跨记录的聚合条件，所以留在筛选行。
 *
 * - `keyword`：跨列关键字（连接器 / topic / 错误码族 / 异常类 / 记录键 / 归一化原因）；
 * - `status`：组内「至少有一条该状态的记录」，组本身没有状态列；
 * - `evidenceComplete`：证据是否完整，由概览卡片联动。
 *
 * 连接器、错误码、各类计数、最近失败时间、恢复判定都在组实体上，走表头列筛选。
 */
export interface GroupFilterDraft {
  keyword?: string;
  status?: DeadLetterStatus;
  evidenceComplete?: boolean;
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

/** 枚举选项值统一转字符串（参数按 `字段-0=值` 拼，后端按列类型解析）。 */
function stringOptions(options: { value: string | number; label: string }[]) {
  return options.map((item) => ({ value: String(item.value), label: item.label }));
}

export default function QueuePanel({
  initialParams,
  connectorOptions,
  connectorsError,
  dataVersion,
  onOpenGroup,
  onUrlChange,
  onSync,
  syncing,
}: {
  initialParams: URLSearchParams;
  connectorOptions: { value: Id; label: string }[];
  connectorsError: ApiError | null;
  dataVersion: number;
  onOpenGroup: (group: DbzDeadLetterGroupVo) => void;
  onUrlChange: (patch: Record<string, string | number | undefined>) => void;
  onSync: () => void;
  syncing: boolean;
}) {
  const [draft, setDraft] = useState<GroupFilterDraft>({});
  /** 表头列筛选：连接器 / 组内状态 / 错误族 / 计数 / 时间都在列上声明 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [sorts, setSorts] = useState<SpecSort[]>([]);

  const groups = usePagedQuery<DbzDeadLetterGroupVo>(
    (params) => deadLetterApi.groupSearch(params),
    {},
    Math.max(1, Math.min(200, Number(initialParams.get('gSize')) || 10)),
    'dbz-dead-letter-groups',
    { initialPageNum: Math.max(1, Number(initialParams.get('gPage')) || 1) },
  );
  const overview = useAsync(
    () => deadLetterApi.overview(),
    [],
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

  const columns = useMemo<SpecColumn<DbzDeadLetterGroupVo>[]>(() => [
    {
      title: '优先问题',
      key: 'issue',
      width: 300,
      fixed: 'left',
      // 后端问题组排序白名单不含这些文本列，显式关闭表头排序。
      sortable: false,
      filter: {
        fields: [
          { label: '错误码', field: 'error_code', type: 'text', required: false, placeholder: '错误码' },
          {
            label: '错误族',
            field: 'error_family',
            type: 'text',
            required: true,
            options: stringOptions(ERROR_FAMILY_OPTIONS),
          },
          { label: '原因', field: 'normalized_reason', type: 'text', required: false, placeholder: '归并原因包含…' },
          { label: '异常类', field: 'exception_class', type: 'text', required: false, placeholder: '异常类包含…' },
        ],
      },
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
      // 后端问题组排序白名单不含 connector_id / topic，显式关闭表头排序。
      sortable: false,
      filter: {
        fields: [
          {
            label: '连接器',
            field: 'connector_id',
            type: 'number',
            required: true,
            options: stringOptions(connectorOptions),
          },
          { label: 'Topic', field: 'topic', type: 'text', required: false, placeholder: 'topic 包含…' },
        ],
      },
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
      key: 'pendingCount',
      dataIndex: 'pendingCount',
      width: 82,
      align: 'right',
      sorter: true,
      filter: { field: 'pending_count', type: 'number' },
      render: (value: number) => <strong className={value > 0 ? 'dbz-num-danger' : 'dbz-num-muted'}>{value}</strong>,
    },
    {
      title: '已写回待核实', key: 'retriedCount', dataIndex: 'retriedCount', width: 112, align: 'right', sorter: true,
      filter: { field: 'retried_count', type: 'number' },
    },
    {
      title: '人工 / 废弃',
      key: 'closedCounts',
      width: 104,
      align: 'right',
      sortable: false,
      filter: {
        fields: [
          { label: '人工', field: 'manual_handled_count', type: 'number', required: true },
          { label: '废弃', field: 'discarded_count', type: 'number', required: true },
        ],
      },
      render: (_, g) => `${g.manualHandledCount} / ${g.discardedCount}`,
    },
    {
      title: '失败事件', key: 'eventCount', dataIndex: 'eventCount', width: 88, align: 'right', sorter: true,
      filter: { field: 'event_count', type: 'number' },
    },
    {
      title: '数据实例', key: 'recordCount', dataIndex: 'recordCount', width: 88, align: 'right', sorter: true,
      filter: { field: 'record_count', type: 'number' },
    },
    {
      title: '重投', key: 'retryCount', dataIndex: 'retryCount', width: 72, align: 'right', sorter: true,
      filter: { field: 'retry_count', type: 'number' },
    },
    {
      title: '最近发生',
      key: 'lastSeenMs',
      dataIndex: 'lastSeenMs',
      width: 150,
      sorter: true,
      filter: { field: 'last_seen_ms', type: 'datetime', precision: 'datetime', required: true },
      render: (value: string | number) => formatMs(value),
    },
    {
      title: '恢复判定',
      key: 'recovery',
      width: 132,
      filter: { field: 'recovery_state', type: 'text', required: true },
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
  ], [onOpenGroup, connectorOptions]);

  /**
   * 组级条件 + 列筛选一起下发。
   *
   * 用普通函数而不是 `useCallback`：它要读下方 `columns`，依赖数组在渲染期求值会
   * 踩到列声明的 TDZ。
   */
  const sendFilters = (
    nextColumnFilters: ColumnFilterValues,
    groupLevel: GroupFilterDraft,
  ) => {
    groups.search({
      _keyword: groupLevel.keyword?.trim() || undefined,
      status: groupLevel.status,
      evidenceComplete: groupLevel.evidenceComplete,
      ...specColumnFilterParams(columns, nextColumnFilters),
    });
    onUrlChange({ gInit: '1', gPage: undefined });
  };

  const applyColumnFilters = (next: ColumnFilterValues) => {
    setColumnFilters(next);
    sendFilters(next, draft);
  };

  const patch = (partial: Partial<GroupFilterDraft>) => {
    const next = { ...draft, ...partial };
    setDraft(next);
    sendFilters(columnFilters, next);
  };

  const reset = () => {
    setDraft({});
    setColumnFilters({});
    setSorts([]);
    groups.search({});
    onUrlChange({ gInit: '1', gPage: undefined });
  };

  const handleSort = (next: SpecSort[]) => {
    setSorts(next);
    groups.search({
      ...groups.filters,
      _orderBy: orderByParam(next, 'lastSeenMs:desc,id:desc'),
    });
  };

  const ov = overview.data;
  const pendingActive = draft.status === 0;
  const retriedActive = draft.status === 1;
  const evidenceActive = draft.evidenceComplete === false;

  return (
    <div className="dbz-queue-panel">
      {overview.error && (
        <ErrorBlock error={overview.error} onRetry={overview.reload} noun="问题概览" />
      )}
      <StatCardRow storageKey="dbz-dead-letter" title="死信概览" cols="sm:grid-cols-2 xl:grid-cols-4">
        <StatCard
          label="待处理问题组"
          value={ov?.pendingGroupCount ?? '--'}
          accent="danger"
          footer={`共 ${ov?.groupCount ?? '--'} 个保留组`}
          active={pendingActive}
          onPress={() => patch({ status: 0 })}
        />
        <StatCard
          label="待处理记录"
          value={ov?.pendingCount ?? '--'}
          accent="danger"
          footer="仍可重投或终结"
          active={pendingActive}
          onPress={() => patch({ status: 0 })}
        />
        <StatCard
          label="近 24h 事件"
          value={ov?.last24hEventCount ?? '--'}
          footer="首次出现的 DLQ 事件"
        />
        <StatCard
          label="已写回待核实"
          value={ov?.retriedCount ?? '--'}
          accent="warn"
          footer="不是下游恢复数"
          active={retriedActive}
          onPress={() => patch({ status: 1 })}
        />
        <StatCard
          label="重投尝试"
          value={ov?.retryAttemptCount ?? '--'}
          footer="不可变历史总数"
        />
        <StatCard
          label="证据缺口组"
          value={ov?.evidenceIncompleteGroupCount ?? '--'}
          accent="warn"
          footer="历史或截断证据"
          active={evidenceActive}
          onPress={() => patch({ evidenceComplete: false })}
        />
        <StatCard
          label="恢复无法关联"
          value={ov?.unverifiableRecoveryGroupCount ?? '--'}
          footer="无下游成功回执"
        />
        <StatCard
          label="当前保留记录"
          value={ov?.recordCount ?? '--'}
          footer="仍在台账中的 DLQ 记录"
        />
        <StatCard
          label="人工终结"
          value={ov?.manualHandledCount ?? '--'}
          footer="人工标记已处理"
        />
        <StatCard
          label="废弃"
          value={ov?.discardedCount ?? '--'}
          footer="已废弃，不计入待办"
        />
      </StatCardRow>
      <div className="dbz-overview-foot">
        <span>{ov ? `概览生成于 ${formatMs(ov.generatedAtMs)}` : '概览加载中…'}</span>
      </div>

      {/* 组级条件只留三项：关键字、组内状态、证据完整度。连接器 / 错误码 / 计数 / 时间 /
          恢复判定都在组实体列上，条件从表头漏斗下发（`search/group/page` 口径）。 */}
      <div className="dbz-toolbar dbz-group-filter-bar">
        <SearchInput
          placeholder="连接器 / topic / 错误 / 记录键"
          className="w-[260px]"
          ariaLabel="按关键字搜索问题组"
          value={draft.keyword ?? ''}
          onChange={(next) => setDraft((prev) => ({ ...prev, keyword: next }))}
          onEnter={(value) => patch({ keyword: value ?? draft.keyword ?? '' })}
          onEscape={() => patch({ keyword: '' })}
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
        <Select
          allowClear
          aria-label="证据完整度"
          placeholder="证据"
          style={{ width: 130 }}
          value={draft.evidenceComplete}
          options={[{ value: false, label: '证据不完整' }, { value: true, label: '证据完整' }]}
          onChange={(value: boolean | undefined) => patch({ evidenceComplete: value })}
        />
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
        sorts={sorts}
        onSortsChange={handleSort}
        columnFilters={columnFilters}
        onColumnFiltersChange={applyColumnFilters}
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
