/** 问题组详情：影响计数、处置建议、组内记录与不可变重投历史。 */
import { Alert, Button, Select, Space, Tag, Tooltip, Typography } from '@/components/legacy-ui';
import { Drawer } from '@/components/ui/compat';
import { SearchInput } from '@/components/ui/primitives';
import { CheckOutlined, RedoOutlined, UndoOutlined } from '@/components/icons';
import { useEffect, useMemo, useRef, useState } from 'react';
import { deadLetterApi } from '../../api/dead-letter';
import type {
  DbzDeadLetterAttemptVo,
  DbzDeadLetterGroupVo,
  DbzDeadLetterRecordSummaryVo,
  DeadLetterStatus,
  Id,
} from '../../api/types';
import { useAsync } from '@/lib/useAsync';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { deadLetterStatusDic, dicOptions } from '../../dic';
import { formatMs, orDash, shortId } from '@/lib/format';
import { DicStatusTag as StatusTag } from '@/components/ui/DicStatusTag';
import { useAuth } from '../../auth/AuthContext';
import {
  SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort,
} from '../../components/SpecTable';
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';
import { AttemptTimeline, ErrorBlock, EvidenceWarnings, errorFamilyLabel } from './evidence';

export type DeadLetterActionTarget = Pick<DbzDeadLetterRecordSummaryVo, 'id' | 'status'> & {
  payloadTruncated?: boolean | null;
};

function suggestionOf(group: DbzDeadLetterGroupVo): string {
  switch (group.errorFamily) {
    case 'field_validation':
      return '先核对目标字段类型、必填项与报文值；修复上游数据或在允许时编辑完整待投报文，再单条重投验证。';
    case 'constraint_violation':
      return '核对主键、唯一键、外键及目标库约束；先在目标侧修复冲突或补齐依赖，避免批量重投放大重复写入。';
    case 'transport_timeout':
      return '检查下游可用性、超时与限流；恢复后先小批量重投，并等待再次消费结果，不能把写回成功当作恢复。';
    case 'connection_config':
      return '检查连接器地址、认证、网络与目标配置；配置恢复并通过连接器检测后再重投。';
    case 'data_format':
    case 'serialization':
      return '核对原始消息格式、序列化方式与连接器转换器；不要把未知异常强行当作可编辑的字段问题。';
    case 'downstream_business':
      return '查看下游返回的业务错误与目标系统处理记录；先消除业务拒绝原因，再选择待处理记录重投。';
    default:
      return '展开异常全文与 Connect trace 定位未知错误；保留错误码和坐标，必要时结合 DLQ 原始记录核查。';
  }
}

export default function GroupDrawer({
  groupId,
  fallback,
  dataVersion,
  onClose,
  onOpenRecord,
  onRetry,
  onDiscard,
  onMarkHandled,
  onUndoHandled,
}: {
  groupId: Id;
  fallback?: DbzDeadLetterGroupVo;
  dataVersion: number;
  onClose: () => void;
  onOpenRecord: (id: Id) => void;
  onRetry: (records: DeadLetterActionTarget[]) => void;
  onDiscard: (records: DeadLetterActionTarget[]) => void;
  onMarkHandled: (records: DeadLetterActionTarget[]) => void;
  onUndoHandled: (records: DeadLetterActionTarget[]) => void;
}) {
  const groupState = useAsync<DbzDeadLetterGroupVo | null>(
    () => deadLetterApi.groupDetail(groupId),
    [groupId],
    fallback ?? null,
    'dbz-dead-letter-group-detail',
    { keepPrevious: false },
  );
  const group = groupState.data ?? fallback ?? null;
  const { hasPerm } = useAuth();
  const canRetry = hasPerm('POST:/dbz/dead-letter/retry');
  const canDiscard = hasPerm('POST:/dbz/dead-letter/discard');
  const canHandle = hasPerm('POST:/dbz/dead-letter/mark-handled');
  const canUndo = hasPerm('POST:/dbz/dead-letter/unmark-handled');
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [sorts, setSorts] = useState<SpecSort[]>([]);
  const sortsRef = useRef<SpecSort[]>([]);
  sortsRef.current = sorts;
  const [keywordDraft, setKeywordDraft] = useState('');
  const [keyword, setKeyword] = useState('');
  /** 证据完整度是派生的（由截断标记推断），记录上没有这一列，留在筛选行 */
  const [evidenceOnly, setEvidenceOnly] = useState<boolean | undefined>(undefined);
  const [selectedIds, setSelectedIds] = useState<Id[]>([]);

  const recordsQuery = usePagedQuery<DbzDeadLetterRecordSummaryVo>(
    (params) => deadLetterApi.groupRecordsSearch(groupId, params),
    {},
    8,
    `dbz-dead-letter-group-records:${groupId}`,
    { initialPageNum: 1 },
  );
  const attemptsQuery = usePagedQuery<DbzDeadLetterAttemptVo>(
    (params) => deadLetterApi.groupAttempts(groupId, params),
    { includePayload: true },
    5,
    `dbz-dead-letter-group-attempts:${groupId}`,
    { initialPageNum: 1 },
  );

  useEffect(() => {
    setSelectedIds([]);
    recordsQuery.search({
      _keyword: keyword.trim() || undefined,
      evidenceComplete: evidenceOnly,
      ...specColumnFilterParams(columnsRef.current, columnFilters),
      ...(sortsRef.current.length > 0 ? { _orderBy: orderByParam(sortsRef.current, '') } : {}),
    });
    // 筛选变化只在显式应用时触发；search 引用稳定。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [columnFilters, keyword, evidenceOnly, groupId]);

  const firstVersion = useRef(dataVersion);
  useEffect(() => {
    if (dataVersion === firstVersion.current) return;
    groupState.reload();
    recordsQuery.search({
      _keyword: keyword.trim() || undefined,
      evidenceComplete: evidenceOnly,
      ...specColumnFilterParams(columnsRef.current, columnFilters),
      ...(sortsRef.current.length > 0 ? { _orderBy: orderByParam(sortsRef.current, '') } : {}),
    });
    attemptsQuery.reload();
    // dataVersion 是页面写操作后的统一刷新信号。
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [dataVersion]);

  useEffect(() => {
    attemptsQuery.search({ includePayload: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [groupId]);

  const selected = recordsQuery.data.list.filter((item) => selectedIds.includes(item.id));
  const pending = selected.filter((item) => item.status === 0);
  const manual = selected.filter((item) => item.status === 3);

  const columns = useMemo<SpecColumn<DbzDeadLetterRecordSummaryVo>[]>(() => [
    {
      title: '记录 / 坐标',
      key: 'record',
      width: 190,
      filter: {
        fields: [
          { label: '记录', field: 'record_key', type: 'text', required: false, placeholder: 'record_key 包含…' },
          { label: '分区', field: 'partition', type: 'number', required: false, placeholder: '分区' },
          { label: '偏移', field: 'offset', type: 'number', required: false, placeholder: 'offset' },
        ],
      },
      render: (_, record) => (
        <div className="dbz-group-record-primary">
          <Button type="link" size="small" onClick={() => onOpenRecord(record.id)}>
            #{shortId(record.id)}
          </Button>
          <span className="dbz-mono dbz-ellipsis" title={record.recordKey}>{orDash(record.recordKey)}</span>
          <span className="dbz-mono dbz-record-coord">
            {orDash(record.partition)} / {orDash(record.offset)}
          </span>
        </div>
      ),
    },
    {
      title: '状态',
      key: 'status',
      dataIndex: 'status',
      width: 92,
      filter: {
        field: 'status',
        type: 'number',
        required: true,
        options: dicOptions(deadLetterStatusDic).map((item) => ({ value: String(item.value), label: item.label })),
      },
      render: (value: DeadLetterStatus) => <StatusTag dic={deadLetterStatusDic} value={value} />,
    },
    {
      title: '异常 / 证据',
      key: 'evidence',
      width: 210,
      sortable: false,
      render: (_, record) => (
        <div className="dbz-group-exception">
          <Tooltip title={record.exceptionMessage ?? record.reason}>
            <span className="dbz-ellipsis">{record.exceptionMessage || record.reason}</span>
          </Tooltip>
          <Space size={3} wrap>
            {record.evidenceComplete === false && <Tag color="warning">证据缺失</Tag>}
            {record.payloadTruncated === true && <Tag color="warning">报文截断</Tag>}
            {record.stacktraceTruncated === true && <Tag color="warning">堆栈截断</Tag>}
            {record.evidenceComplete !== false && record.payloadTruncated !== true && record.stacktraceTruncated !== true && (
              <Tag>证据已保存</Tag>
            )}
          </Space>
        </div>
      ),
    },
    {
      title: '最近发生',
      key: 'lastSeenMs',
      dataIndex: 'lastSeenMs',
      width: 142,
      filter: { field: 'last_seen_ms', type: 'datetime', precision: 'datetime', required: true },
      render: (value: string | number) => formatMs(value),
    },
    {
      title: '操作',
      key: 'actions',
      width: 180,
      sortable: false,
      render: (_, record) => (
        <Space size={2} wrap>
          <Button type="link" size="small" onClick={() => onOpenRecord(record.id)}>证据</Button>
          {record.status === 0 && record.payloadTruncated !== true && canRetry && (
            <Button type="link" size="small" icon={<RedoOutlined />} onClick={() => onRetry([record])}>重投</Button>
          )}
          {record.status === 0 && canHandle && (
            <Button type="link" size="small" icon={<CheckOutlined />} onClick={() => onMarkHandled([record])}>处理</Button>
          )}
          {record.status === 0 && canDiscard && (
            <Button type="link" size="small" danger onClick={() => onDiscard([record])}>废弃</Button>
          )}
          {record.status === 3 && canUndo && (
            <Button type="link" size="small" icon={<UndoOutlined />} onClick={() => onUndoHandled([record])}>撤销</Button>
          )}
        </Space>
      ),
    },
  ], [canDiscard, canHandle, canRetry, canUndo, onDiscard, onMarkHandled, onOpenRecord, onRetry, onUndoHandled]);

  // 记录查询的筛选参数要读列声明（同上：用 ref 避开 TDZ）
  const columnsRef = useRef<SpecColumn<DbzDeadLetterRecordSummaryVo>[]>([]);
  columnsRef.current = columns;

  const applyColumnFilters = (next: ColumnFilterValues) => {
    setColumnFilters(next);
    setSelectedIds([]);
    recordsQuery.search({
      _keyword: keyword.trim() || undefined,
      evidenceComplete: evidenceOnly,
      ...specColumnFilterParams(columns, next),
      ...(sorts.length > 0 ? { _orderBy: orderByParam(sorts, '') } : {}),
    });
  };

  const handleSort = (next: SpecSort[]) => {
    setSorts(next);
    setSelectedIds([]);
    recordsQuery.search({
      ...recordsQuery.filters,
      ...(next.length > 0 ? { _orderBy: orderByParam(next, '') } : { _orderBy: undefined }),
    });
  };

  return (
    <Drawer
      open
      title={group ? `问题组 · ${group.errorCode}` : '问题组详情'}
      width="760px"
      onClose={onClose}
      extra={group && (
        <Space wrap>
          {canRetry && <Button size="small" icon={<RedoOutlined />} disabled={pending.length === 0} onClick={() => onRetry(pending)}>重投选中待处理</Button>}
          {canHandle && <Button size="small" disabled={pending.length === 0} onClick={() => onMarkHandled(pending)}>标记已处理</Button>}
          {canDiscard && <Button size="small" danger disabled={pending.length === 0} onClick={() => onDiscard(pending)}>废弃</Button>}
          {canUndo && <Button size="small" disabled={manual.length === 0} onClick={() => onUndoHandled(manual)}>撤销处理</Button>}
        </Space>
      )}
    >
      <div className="dbz-group-drawer">
        <ErrorBlock error={groupState.error} onRetry={groupState.reload} noun="问题组详情" />
        {!group && groupState.loading && <div className="dbz-inline-loading">正在加载问题组…</div>}
        {group && (
          <>
            <Alert
              type="info"
              showIcon
              message="处置建议"
              description={suggestionOf(group)}
            />
            <EvidenceWarnings complete={group.evidenceComplete} />
            <section className="dbz-group-summary">
              <div className="dbz-section-head">
                <Typography.Title level={5}>{orDash(group.connectorName)}</Typography.Title>
                <Typography.Text type="secondary">{group.stage} · {errorFamilyLabel(group.errorFamily)}</Typography.Text>
              </div>
              <p className="dbz-group-normalized-reason">{group.normalizedReason || group.reason}</p>
              {group.exceptionClass && <div className="dbz-mono dbz-group-exception-class">{group.exceptionClass}</div>}
              <div className="dbz-mono dbz-group-topic">{orDash(group.topic)}</div>
              <div className="dbz-group-count-grid">
                <div><strong>{group.pendingCount}</strong><span>待处理</span></div>
                <div><strong>{group.retriedCount}</strong><span>已写回待核实</span></div>
                <div><strong>{group.manualHandledCount}</strong><span>人工终结</span></div>
                <div><strong>{group.discardedCount}</strong><span>废弃</span></div>
                <div><strong>{group.eventCount}</strong><span>失败事件</span></div>
                <div><strong>{group.recordCount}</strong><span>不同数据实例</span></div>
                <div><strong>{group.retryCount}</strong><span>重投尝试</span></div>
              </div>
              <div className="dbz-group-time-range">
                <span>首次 {formatMs(group.firstSeenMs)}</span>
                <span>最近 {formatMs(group.lastSeenMs)}</span>
                <Tag>{group.recoveryState === 'unverifiable' ? '恢复无法自动关联' : group.recoveryState}</Tag>
                {!group.evidenceComplete && <Tag color="warning">组内存在证据缺口</Tag>}
              </div>
              {group.lastRetryMessage && (
                <Alert
                  type={group.lastRetrySuccess ? 'success' : 'error'}
                  message={group.lastRetrySuccess ? '最近一次写回成功，等待再次处理' : '最近一次重投失败'}
                  description={`${formatMs(group.lastRetryMs)} · ${group.lastRetryMessage}`}
                />
              )}
            </section>

            <section className="dbz-group-records">
              <div className="dbz-section-head">
                <Typography.Title level={5}>组内记录</Typography.Title>
                <Button size="small" onClick={recordsQuery.reload} loading={recordsQuery.loading}>刷新记录</Button>
              </div>
              <div className="dbz-group-filter-bar">
                <Select
                  allowClear
                  aria-label="证据完整度"
                  placeholder="证据状态"
                  style={{ width: 130 }}
                  value={evidenceOnly}
                  options={[{ value: false, label: '证据不完整' }, { value: true, label: '证据完整' }]}
                  onChange={(value: boolean | undefined) => setEvidenceOnly(value)}
                />
                <SearchInput
                  placeholder="记录键 / 异常 / 原因"
                  className="w-[210px]"
                  ariaLabel="筛选组内记录"
                  value={keywordDraft}
                  onChange={setKeywordDraft}
                  onEnter={(value) => setKeyword((value ?? keywordDraft).trim())}
                  onEscape={() => { setKeywordDraft(''); setKeyword(''); }}
                />
              </div>
              <ErrorBlock error={recordsQuery.error} onRetry={recordsQuery.reload} noun="组内记录" />
              <SpecTable<DbzDeadLetterRecordSummaryVo>
                pageKey="dbz-dead-letter-group-records"
                onReload={recordsQuery.reload}
                sorts={sorts}
                onSortsChange={handleSort}
                fill={false}
                seq={false}
                minWidth={760}
                rowKey="id"
                loading={recordsQuery.loading}
                columns={columns}
                columnFilters={columnFilters}
                onColumnFiltersChange={applyColumnFilters}
                dataSource={recordsQuery.data.list}
                locale={{ emptyText: recordsQuery.loading ? '加载中…' : '当前筛选下没有组内记录' }}
                rowSelection={{
                  selectedRowKeys: selectedIds,
                  onChange: (keys) => setSelectedIds(keys as Id[]),
                  getCheckboxProps: (record) => ({ disabled: record.status === 1 || record.status === 2 }),
                }}
                pagination={{
                  current: recordsQuery.pageNum,
                  pageSize: recordsQuery.pageSize,
                  total: recordsQuery.data.total,
                  showSizeChanger: false,
                  showTotal: (total: number) => `共 ${total} 条`,
                  onChange: (page: number) => recordsQuery.setPageNum(page),
                }}
              />
            </section>

            <AttemptTimeline
              attempts={attemptsQuery.data.list}
              loading={attemptsQuery.loading}
              error={attemptsQuery.error}
              page={attemptsQuery.pageNum}
              total={attemptsQuery.data.total}
              pageSize={attemptsQuery.pageSize}
              onPage={attemptsQuery.setPageNum}
              onReload={attemptsQuery.reload}
              onOpenRecord={onOpenRecord}
            />
          </>
        )}
      </div>
    </Drawer>
  );
}
