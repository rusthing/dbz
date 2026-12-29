/**
 * # Kafka Connect 集群管理
 *
 * 集群是连接器实际运行的地方，也是健康检查的入口：每轮检查逐台探测连通性，再检查名下
 * 已启用的上游/下游连接器。因此「地址」的改动会牵动集群上的部署，提示写在表单里；
 * 「启用」是一个会注销集群上连接器的动作，放在列表的开关里做，关之前先确认。
 */

import {
  DownloadOutlined,
  PlusOutlined,
  ReloadOutlined,
  ThunderboltOutlined,
  UploadOutlined,
} from '@/components/icons';
import { Alert, Button, Card, Space, Tooltip } from '@/components/legacy-ui';
import { SearchInput } from '@/components/ui/primitives';
import { useRef, useState, type ChangeEvent } from 'react';
import { useNavigate } from 'react-router-dom';
import { kafkaConnectApi } from '../../api/kafka-connect';
import type { DbzKafkaConnectVo, Id, KafkaConnectStatus } from '../../api/types';
import DetectResultModal, {
  type DetectOutcome,
} from '../control-panel/DetectResultModal';
import ExportConnectorsModal from '../../components/connector-ops/ExportConnectorsModal';
import ImportConnectorsModal, {
  type ConnectorImportRequest,
} from '../../components/connector-ops/ImportConnectorsModal';
import {
  DETECT_KIND_LABEL,
  detectConnect,
  detectFailure,
  detectKeyOf,
} from '../../components/connector-ops/detect';
import EnabledSwitch from '../../components/EnabledSwitch';
import { useControlledDelete } from '../../components/ControlledDeleteModal';
import { DicStatusTag as StatusTag } from '@/components/ui/DicStatusTag';
import type { StatusDetail } from '@/components/ui/status-tag';
import { dicOptions, kafkaConnectStatusDic } from '../../dic';
import { useBrokerOptions } from '../../hooks/useOptions';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { errorMessage } from '@/lib/error-hints';
import { formatMs, orDash, shortId } from '@/lib/format';
import KafkaConnectForm from './KafkaConnectForm';
import { SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort } from '../../components/SpecTable';
import { columnValuesLoader } from '@/lib/crud-api';

const loadColumnValues = columnValuesLoader('/dbz/kafka-connect');
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';

import { listImportConfig } from "@/lib/list-import";

/** 列表导入：经 adm 代理走 IEH，逐行调用 `POST /dbz/kafka-connect`。 */
const importConfig = listImportConfig({
  prefix: "/dbz/kafka-connect",
  title: "Kafka Connect 集群",
  columns: [
    { label: "名称", field: "name", required: true },
    { label: "地址", field: "url", required: true },
    { label: "Kafka 集群ID", field: "kafkaBrokerId", required: true },
    { label: "备注", field: "remark" },
  ],
});

/** 筛选表单的草稿状态 */
interface FilterDraft {
  /** 跨列关键字；状态 / 启用已各自有列，走表头列筛选 */
  keyword?: string;
}

/**
 * 状态悬停详情
 *
 * 集群的「连接失败」多半是地址写错、端口不通或 REST 被挡，探测到的具体错误由系统
 * 写进 `run_msg`；悬停直接给出来，省一次「去服务器上看日志」。
 */
function statusDetailOf(record: DbzKafkaConnectVo, brokerName: string): StatusDetail {
  return {
    summary: `运行详情 · ${record.name}`,
    rows: [
      { label: '地址', value: <span className="dbz-mono">{orDash(record.url)}</span> },
      { label: 'Kafka 集群', value: brokerName },
      { label: '结论时间', value: formatMs(record.updateMs) },
      ...(record.runStatus === 0
        ? [{ label: '说明', value: '刚新增或改过地址，等下一轮检查给结论' }]
        : []),
    ],
    reason: record.runMsg,
  };
}

export default function KafkaConnectPage() {
  const navigate = useNavigate();
  const broker = useBrokerOptions();
  const [draft, setDraft] = useState<FilterDraft>({});
  /** 表头列筛选：与筛选行的跨列关键字并存，参数一起随分页请求下发 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<DbzKafkaConnectVo | null>(null);
  const [detectOutcome, setDetectOutcome] = useState<DetectOutcome | null>(null);
  const [checkingId, setCheckingId] = useState<Id | null>(null);
  const [exportTarget, setExportTarget] = useState<DbzKafkaConnectVo | null>(null);
  const [importRequest, setImportRequest] = useState<ConnectorImportRequest | null>(null);
  const importFileRef = useRef<HTMLInputElement>(null);
  const pendingImportTarget = useRef<DbzKafkaConnectVo | null>(null);

  const { data, loading, error, filters, pageNum, pageSize, search, reload, setPageNum, setPageSize } =
    usePagedQuery<DbzKafkaConnectVo>((params) => kafkaConnectApi.page(params), {}, 10, 'dbz-connect-page');
  const controlledDelete = useControlledDelete(reload);

  /** 把草稿翻译成 QueryDto 的查询参数；空值不传，避免变成等值条件 */
  /**
   * 筛选行只留跨列关键字：状态 / 启用都有自己的列，改由表头漏斗下发。
   * 用普通函数而非 useCallback：它要读下方声明的 `columns` 拼列筛选参数，
   * useCallback 的依赖数组在渲染时求值会踩到列声明的 TDZ。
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

  const handleDelete = (record: DbzKafkaConnectVo) => {
    controlledDelete.open({
      title: `删除集群「${record.name}」？`,
      description: '如果还有连接器挂在这台集群上，删除会被阻止；请先删除或改挂这些连接器。删除不可恢复，并会记录删除审计。',
      remove: (auditPswd) => kafkaConnectApi.remove(record.id, auditPswd),
    });
  };

  /** 检测：可达性 / 版本 / worker / 连接器 / 插件，并同步纳管记录（与控制面板同源） */
  const handleCheck = async (record: DbzKafkaConnectVo) => {
    const key = detectKeyOf('connect', record.id);
    setCheckingId(record.id);
    try {
      const outcome = await detectConnect(record, key, DETECT_KIND_LABEL.connect);
      setDetectOutcome(outcome);
      reload();
    } catch (reason) {
      setDetectOutcome(detectFailure(record.name, key, DETECT_KIND_LABEL.connect, reason));
    } finally {
      setCheckingId(null);
    }
  };

  /** 导入入口：先记住目标集群，选完文件再交给共享弹窗 */
  const handleImportClick = (record: DbzKafkaConnectVo) => {
    pendingImportTarget.current = record;
    if (importFileRef.current) {
      importFileRef.current.value = '';
      importFileRef.current.click();
    }
  };

  const handleImportFileChange = (event: ChangeEvent<HTMLInputElement>) => {
    const selected = event.target.files?.[0];
    const target = pendingImportTarget.current;
    event.target.value = '';
    pendingImportTarget.current = null;
    if (!selected || !target) {
      return;
    }
    setImportRequest({ target, file: selected, fileName: selected.name });
  };

  /** 列头三态排序：null 回到接口默认顺序 */
  const [sorts, setSorts] = useState<SpecSort[]>([]);

  const handleSort = (next: SpecSort[]) => {
    setSorts(next);
    search({ ...filters, _orderBy: next.length > 0 ? orderByParam(next, "") : undefined });
  };

  const columns: SpecColumn<DbzKafkaConnectVo>[] = [
    {
      title: '名称',
      dataIndex: 'name',
      filter: { required: true, placeholder: '名称包含…' },
      width: 160,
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
      title: '地址',
      dataIndex: 'url',
      filter: { required: true, placeholder: '地址包含…' },
      width: 210,
      ellipsis: true,
      render: (url: string) => (
        <Tooltip title={url}>
          <span className="dbz-mono">{orDash(url)}</span>
        </Tooltip>
      ),
    },
    {
      title: 'Kafka 集群',
      dataIndex: 'kafkaBrokerId',
      filter: {
        type: 'number',
        required: true,
        dbValues: true,
        field: 'kafka_broker_id',
        options: broker.options.map((option) => ({ value: String(option.value), label: option.label })),
      },
      width: 140,
      ellipsis: true,
      render: (id: Id) => {
        const name = broker.byId.get(id)?.name;
        return name ? (
          <span className="dbz-ellipsis" title={name}>
            {name}
          </span>
        ) : (
          <span className="dbz-mono">#{shortId(id)}</span>
        );
      },
    },
    {
      title: '状态',
      dataIndex: 'runStatus',
      filter: {
        type: 'number',
        required: true,
        field: 'run_status',
        options: dicOptions(kafkaConnectStatusDic).map((option) => ({
          value: String(option.value),
          label: option.label,
        })),
      },
      width: 100,
      render: (value: KafkaConnectStatus, record) => (
        <StatusTag
          dic={kafkaConnectStatusDic}
          value={value}
          detail={statusDetailOf(
            record,
            broker.byId.get(record.kafkaBrokerId)?.name ?? `#${shortId(record.kafkaBrokerId)}`,
          )}
        />
      ),
    },
    {
      title: '备注',
      dataIndex: 'remark',
      filter: { required: false, placeholder: '备注包含…' },
      width: 100,
      ellipsis: true,
      render: (remark?: string | null) => (
        <span className="dbz-ellipsis" title={orDash(remark)}>
          {orDash(remark)}
        </span>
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
          confirmContent="禁用后这台集群不参与健康检查，名下连接器会先从集群上注销；重新启用后由下一轮检查重新部署。"
          onToggle={async (next) => {
            await kafkaConnectApi.modify({ id: record.id, enabled: next });
            reload();
          }}
        />
      ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 480,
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
            icon={<DownloadOutlined />}
            onClick={() => setExportTarget(record)}
          >
            导出
          </Button>
          <Button
            type="link"
            size="small"
            icon={<UploadOutlined />}
            onClick={() => handleImportClick(record)}
          >
            导入
          </Button>
          <Button
            type="link"
            size="small"
            onClick={() => navigate(`/kafka-connector?kafkaConnectId=${record.id}`)}
          >
            连接器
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
          placeholder="搜索名称 / 地址 / 备注"
          className="w-[260px]"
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
            broker.reload();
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
          新增集群
        </Button>
      </div>

      {error && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 16 }}
          message="加载集群列表失败"
          description={errorMessage(error)}
          action={
            <Button size="small" onClick={reload}>
              重试
            </Button>
          }
        />
      )}

      <SpecTable<DbzKafkaConnectVo>
        importConfig={importConfig}
        pageKey="dbz-kafka-connect"
        onReload={reload}
        sorts={sorts}
        onSortsChange={handleSort}
        columnFilters={columnFilters}
        onColumnFiltersChange={applyColumnFilters}
        loadColumnValues={loadColumnValues}
        minWidth={1440}
        rowKey="id"
        loading={loading}
        columns={columns}
        dataSource={data.list}
        locale={{ emptyText: loading ? '加载中…' : '暂无集群' }}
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

      <KafkaConnectForm
        open={formOpen}
        record={editing}
        onCancel={() => setFormOpen(false)}
        onSuccess={() => {
          setFormOpen(false);
          reload();
        }}
      />

      <input
        ref={importFileRef}
        type="file"
        accept=".json,application/json"
        style={{ display: 'none' }}
        data-import-file
        onChange={handleImportFileChange}
      />

      <DetectResultModal
        open={detectOutcome !== null}
        outcome={detectOutcome}
        onClose={() => setDetectOutcome(null)}
      />

      <ExportConnectorsModal
        target={exportTarget}
        onClose={() => setExportTarget(null)}
      />

      <ImportConnectorsModal
        request={importRequest}
        onClose={() => setImportRequest(null)}
        onDone={reload}
      />
      {controlledDelete.dialog}
    </Card>
  );
}
