/**
 * # 上游连接器管理
 *
 * 上游连接器 = Debezium source connector。列表里的「状态」是**检查任务的结论**（回写库），
 * 不是集群上的实时状态；要看实时状态请到「集群连接器」页。
 */

import {
  HistoryOutlined,
  PlusOutlined,
  ReloadOutlined,
  SyncOutlined,
  ThunderboltOutlined,
} from '@/components/icons';
import { App as AntdApp, Alert, Button, Card, Space, Tag, Tooltip } from '@/components/legacy-ui';
import { SearchInput } from '@/components/ui/primitives';
import { Drawer } from '@/components/ui/compat';
import { useState } from 'react';
import { sourceConnectorApi } from '../../api/source-connector';
import type { ConnectorRunStatus, DbzSourceConnectorVo, Id } from '../../api/types';
import DetectResultModal, {
  type DetectOutcome,
} from '../control-panel/DetectResultModal';
import ResetOffsetsModal, {
  type ResetOffsetsTarget,
} from '../../components/connector-ops/ResetOffsetsModal';
import {
  DETECT_KIND_LABEL,
  detectConnector,
  detectFailure,
  detectKeyOf,
} from '../../components/connector-ops/detect';
import { restartManagedConnector } from '../../components/connector-ops/restart';
import EnabledSwitch from '../../components/EnabledSwitch';
import { useControlledDelete } from '../../components/ControlledDeleteModal';
import { DicStatusTag as StatusTag } from '@/components/ui/DicStatusTag';
import { connectorRunStatusDic, dicOptions } from '../../dic';
import { useClusterOptions } from '../../hooks/useOptions';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { errorMessage } from '@/lib/error-hints';
import { formatMs, orDash, prettyJson, shortId } from '@/lib/format';
import SnapshotModal from './SnapshotModal';
import SourceConnectorForm from './SourceConnectorForm';
import { SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort } from '../../components/SpecTable';
import { columnValuesLoader } from '@/lib/crud-api';

const loadColumnValues = columnValuesLoader('/dbz/source-connector');
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';

import { listImportConfig } from "@/lib/list-import";

/** 列表导入：经 adm 代理走 IEH，逐行调用 `POST /dbz/source-connector`。 */
const importConfig = listImportConfig({
  prefix: "/dbz/source-connector",
  title: "上游连接器",
  columns: [
    { label: "Kafka Connect 集群ID", field: "kafkaConnectId", required: true },
    { label: "名称", field: "name", required: true },
    { label: "连接器名称", field: "connectorName", required: true },
    { label: "连接器配置", field: "connectorConfig", required: true },
    { label: "备注", field: "remark" },
  ],
});

/** 筛选草稿 */
interface FilterDraft {
  /** 跨列关键字；集群 / 状态 / 启用已各自有列，走表头列筛选 */
  keyword?: string;
}

export default function SourceConnectorPage() {
  const { message, modal } = AntdApp.useApp();
  const cluster = useClusterOptions();
  const [draft, setDraft] = useState<FilterDraft>({});
  /** 表头列筛选：与筛选行的跨列关键字并存，参数一起随分页请求下发 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<DbzSourceConnectorVo | null>(null);
  const [preview, setPreview] = useState<DbzSourceConnectorVo | null>(null);
  // 不为空表示「重新同步」弹窗的目标记录
  const [snapshotTarget, setSnapshotTarget] = useState<DbzSourceConnectorVo | null>(null);
  const [snapshotOpen, setSnapshotOpen] = useState(false);
  // 与控制面板同口径的检测结果（一次只看一条）
  const [detectOutcome, setDetectOutcome] = useState<DetectOutcome | null>(null);
  const [checkingId, setCheckingId] = useState<Id | null>(null);
  const [restartingId, setRestartingId] = useState<Id | null>(null);
  // 不为空表示「重置位点」弹窗的目标记录
  const [resetTarget, setResetTarget] = useState<ResetOffsetsTarget | null>(null);

  const { data, loading, error, filters, pageNum, pageSize, search, reload, setPageNum, setPageSize } =
    usePagedQuery<DbzSourceConnectorVo>((params) => sourceConnectorApi.page(params), {}, 10, 'dbz-source-page');
  const controlledDelete = useControlledDelete(reload);

  /**
   * 筛选行只留跨列关键字：集群 / 状态 / 启用都有自己的列，改由表头漏斗下发。
   * 这里用普通函数而不是 useCallback：它要读 `columns` 拼列筛选参数，
   * 而列声明在下方，用 useCallback 会让依赖数组在渲染时求值踩到 TDZ。
   */
  const applyFilters = (next: FilterDraft) => {
    setDraft(next);
    search({
      _keyword: next.keyword?.trim() || undefined,
      ...specColumnFilterParams(columns, columnFilters),
    });
  };

  /** 列筛选变化：只重发分页请求，不动筛选行的草稿 */
  const applyColumnFilters = (next: ColumnFilterValues) => {
    setColumnFilters(next);
    search({
      _keyword: draft.keyword?.trim() || undefined,
      ...specColumnFilterParams(columns, next),
    });
  };

  const handleDelete = (record: DbzSourceConnectorVo) => {
    controlledDelete.open({
      title: `删除上游连接器「${record.name}」？`,
      description: '删除会先从集群注销连接器，再删除记录；注销失败则删除失败。若仍有下游挂载，删除会被阻止，请先处理下游。',
      remove: (auditPswd) => sourceConnectorApi.remove(record.id, auditPswd),
    });
  };

  /** 一致性检测：与控制面板同一套口径，检测完刷新让「配置不一致」标记立即生效 */
  const handleCheck = async (record: DbzSourceConnectorVo) => {
    const key = detectKeyOf('source', record.id);
    setCheckingId(record.id);
    try {
      const outcome = await detectConnector(
        'source',
        record,
        key,
        DETECT_KIND_LABEL.source,
      );
      setDetectOutcome(outcome);
      reload();
    } catch (reason) {
      setDetectOutcome(detectFailure(record.name, key, DETECT_KIND_LABEL.source, reason));
    } finally {
      setCheckingId(null);
    }
  };

  /** 重启集群上的连接器（含任务），不写库，状态由下一轮检查回写 */
  const handleRestart = (record: DbzSourceConnectorVo) => {
    modal.confirm({
      title: `重启连接器「${record.name}」？`,
      content:
        '会重启集群上运行的连接器及其任务，不修改已保存的配置；状态由下一轮检查回写。',
      okText: '重启',
      cancelText: '取消',
      onOk: async () => {
        setRestartingId(record.id);
        try {
          await restartManagedConnector(record);
          message.success('已提交重启，状态稍后刷新');
          reload();
        } catch (reason) {
          message.error(errorMessage(reason));
        } finally {
          setRestartingId(null);
        }
      },
    });
  };

  /** 列头三态排序：null 回到接口默认顺序 */
  const [sorts, setSorts] = useState<SpecSort[]>([]);

  const handleSort = (next: SpecSort[]) => {
    setSorts(next);
    search({ ...filters, _orderBy: next.length > 0 ? orderByParam(next, "") : undefined });
  };

  const columns: SpecColumn<DbzSourceConnectorVo>[] = [
    {
      title: '名称',
      dataIndex: 'name',
      width: 150,
      fixed: 'left',
      filter: { required: true, placeholder: '名称包含…' },
      render: (name: string, record) => (
        <Space direction="vertical" size={0}>
          <span className="dbz-ellipsis" style={{ fontWeight: 500 }} title={orDash(name)}>
            {orDash(name)}
          </span>
          <Tooltip title={`完整 ID：${record.id}`}>
            <span className="dbz-mono dbz-id" tabIndex={0}>
              #{shortId(record.id)}
            </span>
          </Tooltip>
        </Space>
      ),
    },
    {
      title: '连接器名称',
      dataIndex: 'connectorName',
      width: 170,
      ellipsis: true,
      filter: { required: true, placeholder: '连接器名包含…' },
      render: (connectorName: string) => (
        <Tooltip title={connectorName}>
          <span className="dbz-mono">{orDash(connectorName)}</span>
        </Tooltip>
      ),
    },
    {
      title: '所属集群',
      dataIndex: 'kafkaConnectId',
      width: 120,
      ellipsis: true,
      filter: {
        type: 'number',
        required: true,
        dbValues: true,
        field: 'kafka_connect_id',
        options: cluster.options.map((option) => ({ value: String(option.value), label: option.label })),
      },
      render: (id: Id) =>
        cluster.byId.get(id)?.name ??
        (id ? <span className="dbz-mono">#{shortId(id)}</span> : orDash(null)),
    },
    {
      title: '状态',
      dataIndex: 'runStatus',
      type: 'number',
      width: 140,
      filter: {
        type: 'number',
        required: true,
        field: 'run_status',
        options: dicOptions(connectorRunStatusDic).map((option) => ({
          value: String(option.value),
          label: option.label,
        })),
      },
      render: (value: ConnectorRunStatus, record) => (
        <Space size={4} wrap={false}>
          <StatusTag
            dic={connectorRunStatusDic}
            value={value}
            detail={{
              summary: `运行详情 · ${record.name}`,
              rows: [
                {
                  label: '连接器',
                  value: <span className="dbz-mono">{orDash(record.connectorName)}</span>,
                },
                {
                  label: '所属集群',
                  value:
                    cluster.byId.get(record.kafkaConnectId)?.name ??
                    `#${shortId(record.kafkaConnectId)}`,
                },
                { label: '结论时间', value: formatMs(record.updateMs) },
              ],
              reason: record.runMsg,
            }}
          />
          {record.inconsistent && <Tag color="warning">配置不一致</Tag>}
        </Space>
      ),
    },
    {
      title: '备注',
      dataIndex: 'remark',
      width: 120,
      ellipsis: true,
      filter: { required: false, placeholder: '备注包含…' },
      render: (remark?: string | null) => (
        <span className="dbz-ellipsis" title={orDash(remark)}>
          {orDash(remark)}
        </span>
      ),
    },
    {
      title: '更新时间',
      dataIndex: 'updateMs',
      width: 150,
      className: 'dbz-num',
      filter: { type: 'datetime', required: true, field: 'update_ms' },
      render: (ms: string) => formatMs(ms),
    },
    {
      title: '启用',
      dataIndex: 'enabled',
      width: 100,
      fixed: 'right',
      toggle: true,
      filter: true,
      render: (enabled: boolean, record) => (
        <EnabledSwitch
          enabled={enabled}
          name={record.name}
          confirmContent="禁用后该连接器不参与健康检查，并会先从集群上注销；重新启用时再当场部署回去。"
          onToggle={async (next) => {
            await sourceConnectorApi.modify({ id: record.id, enabled: next });
            reload();
          }}
        />
      ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 470,
      fixed: 'right',
      render: (_, record) => (
        <Space size={4} wrap>
          <Button
            type="link"
            size="small"
            icon={<ThunderboltOutlined />}
            loading={checkingId === record.id}
            onClick={() => void handleCheck(record)}
          >
            检测
          </Button>
          <Button
            type="link"
            size="small"
            icon={<SyncOutlined />}
            loading={restartingId === record.id}
            onClick={() => handleRestart(record)}
          >
            重启
          </Button>
          <Button
            type="link"
            size="small"
            icon={<HistoryOutlined />}
            onClick={() =>
              setResetTarget({
                kind: 'source',
                id: record.id,
                name: record.name,
                record,
              })
            }
          >
            重置位点
          </Button>
          <Button
            type="link"
            size="small"
            onClick={() => {
              setEditing(record);
              setFormOpen(true);
            }}
          >
            编辑
          </Button>
          <Button type="link" size="small" onClick={() => setPreview(record)}>
            配置
          </Button>
          <Button
            type="link"
            size="small"
            onClick={() => {
              setSnapshotTarget(record);
              setSnapshotOpen(true);
            }}
          >
            重新同步
          </Button>
          <Button type="link" size="small" danger onClick={() => handleDelete(record)}>
            删除
          </Button>
        </Space>
      ),
    },
  ];

  return (
    <Card variant="borderless">
      <div className="dbz-toolbar">
        <SearchInput
          placeholder="搜索名称 / 连接器名称 / 备注"
          className="w-[220px]"
          ariaLabel="按关键字搜索"
          value={draft.keyword ?? ''}
          onChange={(next) => setDraft((prev) => ({ ...prev, keyword: next }))}
          onEnter={(value) => applyFilters({ ...draft, keyword: value ?? draft.keyword ?? '' })}
          onEscape={() => applyFilters({ ...draft, keyword: '' })}
        />
        <Button
          onClick={() => {
            setDraft({});
            setColumnFilters({});
            search({});
          }}
        >
          重置
        </Button>

        <span className="dbz-toolbar-spacer" />

        <Button
          icon={<ReloadOutlined />}
          onClick={() => {
            reload();
            cluster.reload();
          }}
        >
          刷新
        </Button>
        <Button
          type="primary"
          icon={<PlusOutlined />}
          onClick={() => {
            setEditing(null);
            setFormOpen(true);
          }}
        >
          新增上游连接器
        </Button>
      </div>

      {error && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          message="加载上游连接器失败"
          description={errorMessage(error)}
          action={
            <Button size="small" onClick={reload}>
              重试
            </Button>
          }
        />
      )}

      <SpecTable<DbzSourceConnectorVo>
        importConfig={importConfig}
        pageKey="dbz-source-connector"
        onReload={reload}
        sorts={sorts}
        onSortsChange={handleSort}
        columnFilters={columnFilters}
        onColumnFiltersChange={applyColumnFilters}
        loadColumnValues={loadColumnValues}
        minWidth={1420}
        rowKey="id"
        loading={loading}
        columns={columns}
        dataSource={data.list}
        locale={{ emptyText: loading ? '加载中…' : '暂无上游连接器' }}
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

      <SourceConnectorForm
        open={formOpen}
        record={editing}
        clusterOptions={cluster.options}
        onCancel={() => setFormOpen(false)}
        onSuccess={() => {
          setFormOpen(false);
          reload();
        }}
      />

      <SnapshotModal
        open={snapshotOpen}
        record={snapshotTarget}
        onClose={() => setSnapshotOpen(false)}
      />

      <DetectResultModal
        open={detectOutcome !== null}
        outcome={detectOutcome}
        onClose={() => setDetectOutcome(null)}
      />

      <ResetOffsetsModal
        target={resetTarget}
        onClose={() => setResetTarget(null)}
        onDone={reload}
      />

      <Drawer
        open={Boolean(preview)}
        title={preview ? `连接器配置 · ${preview.connectorName}` : '连接器配置'}
        width="min(640px, 92vw)"
        onClose={() => setPreview(null)}
      >
        <pre className="dbz-json-view">{prettyJson(preview?.connectorConfig)}</pre>
      </Drawer>
      {controlledDelete.dialog}
    </Card>
  );
}
