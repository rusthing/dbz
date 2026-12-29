/**
 * # 下游连接器管理
 *
 * 下游连接器把 Kafka 变更写到目标存储。列表里的「状态」是检查任务回写库内的结论，
 * 集群上的实时状态与已安装插件请到「集群连接器」页。
 */

import {
  HistoryOutlined,
  PlusOutlined,
  ReloadOutlined,
  SyncOutlined,
  ThunderboltOutlined,
  WarningOutlined,
} from '@/components/icons';
import { App as AntdApp, Alert, Button, Card, Space, Tag, Tooltip } from '@/components/legacy-ui';
import { SearchInput } from '@/components/ui/primitives';
import { Drawer } from '@/components/ui/compat';
import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { sinkConnectorApi } from '../../api/sink-connector';
import type {
  ConnectorRunStatus,
  DbzSinkConnectorVo,
  DeadLetterConnectorType,
  Id,
} from '../../api/types';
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
import { useClusterOptions, useSourceOptions } from '../../hooks/useOptions';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { errorMessage } from '@/lib/error-hints';
import { formatMs, orDash, prettyJson, shortId } from '@/lib/format';
import SinkConnectorForm from './SinkConnectorForm';
import { SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort } from '../../components/SpecTable';
import { columnValuesLoader } from '@/lib/crud-api';

const loadColumnValues = columnValuesLoader('/dbz/sink-connector');
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';

import { listImportConfig } from "@/lib/list-import";

/** 列表导入：经 adm 代理走 IEH，逐行调用 `POST /dbz/sink-connector`。 */
const importConfig = listImportConfig({
  prefix: "/dbz/sink-connector",
  title: "下游连接器",
  columns: [
    { label: "上游连接器ID", field: "sourceConnectorId", required: true },
    { label: "Kafka Connect 集群ID", field: "kafkaConnectId", required: true },
    { label: "名称", field: "name", required: true },
    { label: "连接器名称", field: "connectorName", required: true },
    { label: "连接器配置", field: "connectorConfig", required: true },
    { label: "备注", field: "remark" },
  ],
});

/** 筛选草稿 */
interface FilterDraft {
  /** 跨列关键字；上游连接器 / 运行集群 / 状态 / 启用已各自有列，走表头列筛选 */
  keyword?: string;
}

export default function SinkConnectorPage() {
  const { message, modal } = AntdApp.useApp();
  const navigate = useNavigate();
  const cluster = useClusterOptions();
  const source = useSourceOptions();
  const [draft, setDraft] = useState<FilterDraft>({});
  /** 表头列筛选：与筛选行的跨列关键字并存，参数一起随分页请求下发 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<DbzSinkConnectorVo | null>(null);
  const [preview, setPreview] = useState<DbzSinkConnectorVo | null>(null);
  // 与控制面板同口径的检测结果（一次只看一条）
  const [detectOutcome, setDetectOutcome] = useState<DetectOutcome | null>(null);
  const [checkingId, setCheckingId] = useState<Id | null>(null);
  const [restartingId, setRestartingId] = useState<Id | null>(null);
  // 不为空表示「重置位点」弹窗的目标记录
  const [resetTarget, setResetTarget] = useState<ResetOffsetsTarget | null>(null);

  const { data, loading, error, filters, pageNum, pageSize, search, reload, setPageNum, setPageSize } =
    usePagedQuery<DbzSinkConnectorVo>((params) => sinkConnectorApi.page(params), {}, 10, 'dbz-sink-page');
  const controlledDelete = useControlledDelete(reload);

  /**
   * 筛选行只留跨列关键字：上游连接器 / 运行集群 / 状态 / 启用都有自己的列，
   * 改由表头漏斗下发。用普通函数而非 useCallback：它要读下方声明的 `columns`
   * 拼列筛选参数，而 useCallback 的依赖数组在渲染时求值会踩到列声明的 TDZ。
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

  const handleDelete = (record: DbzSinkConnectorVo) => {
    controlledDelete.open({
      title: `删除下游连接器「${record.name}」？`,
      description: '删除会先从集群注销该连接器，成功后再删除记录；注销失败则本次删除失败。删除不可恢复，并会记录删除审计。',
      remove: (auditPswd) => sinkConnectorApi.remove(record.id, auditPswd),
    });
  };

  /** 一致性检测：与控制面板同一套口径，检测完刷新让「配置不一致」标记立即生效 */
  const handleCheck = async (record: DbzSinkConnectorVo) => {
    const key = detectKeyOf('sink', record.id);
    setCheckingId(record.id);
    try {
      const outcome = await detectConnector('sink', record, key, DETECT_KIND_LABEL.sink);
      setDetectOutcome(outcome);
      reload();
    } catch (reason) {
      setDetectOutcome(detectFailure(record.name, key, DETECT_KIND_LABEL.sink, reason));
    } finally {
      setCheckingId(null);
    }
  };

  /** 重启集群上的连接器（含任务），不写库，状态由下一轮检查回写 */
  const handleRestart = (record: DbzSinkConnectorVo) => {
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

  const columns: SpecColumn<DbzSinkConnectorVo>[] = [
    {
      title: '名称',
      dataIndex: 'name',
      filter: { required: true, placeholder: '名称包含…' },
      width: 150,
      fixed: 'left',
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
      filter: { required: true, placeholder: '连接器名包含…' },
      width: 170,
      ellipsis: true,
      render: (connectorName: string) => (
        <Tooltip title={connectorName}>
          <span className="dbz-mono">{orDash(connectorName)}</span>
        </Tooltip>
      ),
    },
    {
      title: '上游连接器',
      dataIndex: 'sourceConnectorId',
      filter: {
        type: 'number',
        required: true,
        dbValues: true,
        field: 'source_connector_id',
        options: source.options.map((option) => ({ value: String(option.value), label: option.label })),
      },
      width: 130,
      ellipsis: true,
      render: (id: Id) =>
        source.byId.get(id)?.name ?? (id ? <span className="dbz-mono">#{shortId(id)}</span> : orDash(null)),
    },
    {
      title: '运行集群',
      dataIndex: 'kafkaConnectId',
      filter: {
        type: 'number',
        required: true,
        dbValues: true,
        field: 'kafka_connect_id',
        options: cluster.options.map((option) => ({ value: String(option.value), label: option.label })),
      },
      width: 120,
      ellipsis: true,
      render: (id: Id) =>
        cluster.byId.get(id)?.name ?? (id ? <span className="dbz-mono">#{shortId(id)}</span> : orDash(null)),
    },
    {
      title: '状态',
      dataIndex: 'runStatus',
      filter: {
        type: 'number',
        required: true,
        field: 'run_status',
        options: dicOptions(connectorRunStatusDic).map((option) => ({
          value: String(option.value),
          label: option.label,
        })),
      },
      width: 150,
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
                {
                  label: '上游连接器',
                  value:
                    source.byId.get(record.sourceConnectorId)?.name ??
                    `#${shortId(record.sourceConnectorId)}`,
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
      title: '更新时间',
      dataIndex: 'updateMs',
      filter: { type: 'datetime', required: true, field: 'update_ms' },
      width: 150,
      className: 'dbz-num',
      render: (ms: string) => formatMs(ms),
    },
    {
      title: '启用',
      dataIndex: 'enabled',
      toggle: true,
      filter: true,
      width: 100,
      fixed: 'right',
      render: (enabled: boolean, record) => (
        <EnabledSwitch
          enabled={enabled}
          name={record.name}
          confirmContent="禁用后该连接器不参与健康检查，并会先从集群上注销；重新启用时再当场部署回去。"
          onToggle={async (next) => {
            await sinkConnectorApi.modify({ id: record.id, enabled: next });
            reload();
          }}
        />
      ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 530,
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
                kind: 'sink',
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
            icon={<WarningOutlined />}
            onClick={() => {
              const type: DeadLetterConnectorType = 2;
              navigate(`/dead-letter?connectorType=${type}&connectorId=${record.id}`);
            }}
          >
            死信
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
          className="w-[200px]"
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
            source.reload();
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
          新增下游连接器
        </Button>
      </div>

      {error && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          message="加载下游连接器失败"
          description={errorMessage(error)}
          action={
            <Button size="small" onClick={reload}>
              重试
            </Button>
          }
        />
      )}

      <SpecTable<DbzSinkConnectorVo>
        importConfig={importConfig}
        pageKey="dbz-sink-connector"
        onReload={reload}
        sorts={sorts}
        onSortsChange={handleSort}
        columnFilters={columnFilters}
        onColumnFiltersChange={applyColumnFilters}
        loadColumnValues={loadColumnValues}
        minWidth={1500}
        rowKey="id"
        loading={loading}
        columns={columns}
        dataSource={data.list}
        locale={{ emptyText: loading ? '加载中…' : '暂无下游连接器' }}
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

      <SinkConnectorForm
        open={formOpen}
        record={editing}
        onCancel={() => setFormOpen(false)}
        onSuccess={() => {
          setFormOpen(false);
          reload();
        }}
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
