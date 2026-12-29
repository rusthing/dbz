/**
 * # Kafka 集群（broker 侧）管理
 *
 * 这一页管的是**消息集群**：上游连接器的信号往哪个集群投、认证怎么配、集群通不通。
 * 与「Kafka Connect」页的区别是那边管连接器跑在哪台 worker，两页的记录通过
 * Connect 表单上的「Kafka 集群」下拉关联起来。
 *
 * 状态只由「检测」改写：手动点按钮，或 jobx 每轮健康检查先跑一遍集群检测。改地址、
 * 改认证、重新启用都会把状态置回「无状态」，等下一轮检查给结论。
 */

import {
  DownloadOutlined,
  PlusOutlined,
  ThunderboltOutlined,
  UploadOutlined,
} from '@/components/icons';
import { App as AntdApp, Alert, Button, Card, Space, Tooltip } from '@/components/legacy-ui';
import { SearchInput } from '@/components/ui/primitives';
import { useRef, useState, type ChangeEvent } from 'react';
import { backupApi } from '../../api/backup';
import { kafkaBrokerApi } from '../../api/kafka-broker';
import type { DbzKafkaBrokerVo, KafkaBrokerStatus } from '../../api/types';
import RestoreClusterModal, {
  type RestoreClusterRequest,
} from '../../components/connector-ops/RestoreClusterModal';
import { backupFileName, downloadJson } from '../control-panel/connect-transfer';
import EnabledSwitch from '../../components/EnabledSwitch';
import { useControlledDelete } from '../../components/ControlledDeleteModal';
import { DicStatusTag as StatusTag } from '@/components/ui/DicStatusTag';
import type { StatusDetail } from '@/components/ui/status-tag';
import {
  dicLabel,
  dicOptions,
  kafkaBrokerStatusDic,
  kafkaSaslMechanismDic,
  kafkaSecurityProtocolDic,
} from '../../dic';
import { usePagedQuery } from '@/lib/usePagedQuery';
import { errorMessage } from '@/lib/error-hints';
import { formatDuration, formatMs, orDash, shortId } from '@/lib/format';
import KafkaBrokerForm from './KafkaBrokerForm';
import { SpecTable, specColumnFilterParams, type SpecColumn, type SpecSort } from '../../components/SpecTable';
import { orderByParam } from '../../lib/table-sort';
import type { ColumnFilterValues } from '../../components/crud/column-filter';

import { listImportConfig } from "@/lib/list-import";

/** 列表导入：经 adm 代理走 IEH，逐行调用 `POST /dbz/kafka-broker`。 */
const importConfig = listImportConfig({
  prefix: "/dbz/kafka-broker",
  title: "Kafka 集群",
  columns: [
    { label: "名称", field: "name", required: true },
    { label: "Broker 地址", field: "bootstrapServers", required: true },
    { label: "安全协议", field: "securityProtocol", kind: 1, required: true },
    { label: "SASL 机制", field: "saslMechanism", kind: 1, required: true },
    { label: "认证用户名", field: "saslUsername" },
    { label: "认证密码", field: "saslPassword" },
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
 * 列表里的状态是「最近一次检测」的结论，悬停要回答的是：怎么连、什么时候得出的、
 * 失败原因是什么。原因由系统在检测时写进 `run_msg`，不看这份就得去翻日志。
 */
function statusDetailOf(record: DbzKafkaBrokerVo): StatusDetail {
  const auth =
    record.securityProtocol === 0
      ? 'PLAINTEXT（无认证）'
      : `SASL_PLAINTEXT · ${dicLabel(kafkaSaslMechanismDic, record.saslMechanism)}${
          record.saslUsername ? ` · ${record.saslUsername}` : ''
        }`;
  return {
    summary: `运行详情 · ${record.name}`,
    rows: [
      { label: '地址', value: <span className="dbz-mono">{orDash(record.bootstrapServers)}</span> },
      { label: '认证', value: auth },
      { label: '结论时间', value: formatMs(record.updateMs) },
      ...(record.runStatus === 0
        ? [{ label: '说明', value: '刚新增或改过地址/认证，等下一轮检测给结论' }]
        : []),
    ],
    reason: record.runMsg,
  };
}

export default function KafkaBrokerPage() {
  const { message, modal } = AntdApp.useApp();
  const [draft, setDraft] = useState<FilterDraft>({});
  /** 表头列筛选：与筛选行的跨列关键字并存，参数一起随分页请求下发 */
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});
  const [formOpen, setFormOpen] = useState(false);
  const [editing, setEditing] = useState<DbzKafkaBrokerVo | null>(null);
  /** 正在检测的记录ID，用来给按钮转圈 */
  const [checking, setChecking] = useState<string | null>(null);
  /** 恢复入口：选好备份文件后交给共享弹窗预览与执行 */
  const [restoreRequest, setRestoreRequest] = useState<RestoreClusterRequest | null>(null);
  const restoreFileRef = useRef<HTMLInputElement>(null);

  const { data, loading, error, filters, pageNum, pageSize, search, reload, setPageNum, setPageSize } =
    usePagedQuery<DbzKafkaBrokerVo>((params) => kafkaBrokerApi.page(params), {}, 10, 'dbz-broker-page');
  const controlledDelete = useControlledDelete(reload);

  /**
   * 筛选行只留跨列关键字：状态 / 启用都有自己的列，改由表头漏斗下发。
   * 用普通函数而非 useCallback：它要读下方声明的 `columns` 拼列筛选参数，
   * useCallback 的依赖数组会在渲染时求值，踩到列声明的 TDZ。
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

  /**
   * # 检测连通性
   *
   * 连不上也是 200（`reachable = false`），所以这里不能只看有没有抛错：
   * 抛错说明记录不存在之类的调用问题，`reachable = false` 才是集群不通。
   */
  const handleCheck = async (record: DbzKafkaBrokerVo) => {
    setChecking(record.id);
    try {
      const result = await kafkaBrokerApi.check(record.id);
      if (result.reachable) {
        message.success(
          `「${record.name}」连接正常，${result.topicCount} 个 topic，耗时 ${formatDuration(result.elapsedMs)}`,
        );
      } else {
        modal.warning({
          title: `「${record.name}」连接失败`,
          content: result.message ?? '没有返回失败原因',
          okText: '知道了',
        });
      }
      reload();
    } catch (reason) {
      message.error(errorMessage(reason));
    } finally {
      setChecking(null);
    }
  };

  const handleDelete = (record: DbzKafkaBrokerVo) => {
    controlledDelete.open({
      title: `删除 Kafka 集群「${record.name}」？`,
      description: '如果还有集群或连接器记录挂在它上面，删除会被阻止；请先删除或改挂这些记录。删除不可恢复，并会记录删除审计。',
      remove: (auditPswd) => kafkaBrokerApi.remove(record.id, auditPswd),
    });
  };

  /** 备份当前集群：后端按库内记录生成备份，前端只负责下载 */
  const handleBackup = (record: DbzKafkaBrokerVo) => {
    modal.confirm({
      title: `导出 Kafka 集群「${record.name}」？`,
      content:
        '备份含集群连接与认证配置、名下 Connect 及其连接器；文件里有 sasl_password 等凭据，请只在可信环境之间传递。',
      okText: '下载备份文件',
      cancelText: '取消',
      onOk: async () => {
        try {
          const file = await backupApi.exportCluster(record.id);
          downloadJson(backupFileName(file.broker.name), file);
          const connectors = file.connects.reduce(
            (sum, item) => sum + item.connectors.length,
            0,
          );
          message.success(
            `已导出集群「${file.broker.name}」：${file.connects.length} 台 Connect、${connectors} 个连接器（含凭据）`,
          );
        } catch (reason) {
          message.error(`导出失败：${errorMessage(reason)}`);
        }
      },
    });
  };

  /** 选好备份文件后交给共享弹窗：预览、策略与执行都在组件里 */
  const handleRestoreFileChange = (event: ChangeEvent<HTMLInputElement>) => {
    const selected = event.target.files?.[0];
    event.target.value = '';
    if (!selected) {
      return;
    }
    setRestoreRequest({ file: selected, fileName: selected.name, mode: 'restore' });
  };

  /** 列头三态排序：null 回到接口默认顺序 */
  const [sorts, setSorts] = useState<SpecSort[]>([]);

  const handleSort = (next: SpecSort[]) => {
    setSorts(next);
    search({ ...filters, _orderBy: next.length > 0 ? orderByParam(next, "") : undefined });
  };

  const columns: SpecColumn<DbzKafkaBrokerVo>[] = [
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
      title: 'Broker 地址',
      dataIndex: 'bootstrapServers',
      filter: { required: true, placeholder: '地址包含…' },
      width: 200,
      render: (servers: string) => (
        <Tooltip title={servers}>
          <span className="dbz-mono">{orDash(servers)}</span>
        </Tooltip>
      ),
      ellipsis: true,
    },
    {
      title: '安全协议',
      dataIndex: 'securityProtocol',
      filter: {
        type: 'number',
        required: true,
        field: 'security_protocol',
        options: dicOptions(kafkaSecurityProtocolDic).map((option) => ({
          value: String(option.value),
          label: option.label,
        })),
      },
      width: 150,
      render: (value: number) => <StatusTag dic={kafkaSecurityProtocolDic} value={value} />,
    },
    {
      title: '认证账号',
      dataIndex: 'saslUsername',
      filter: { required: false, placeholder: '账号包含…' },
      width: 110,
      ellipsis: true,
      render: (username?: string | null) => orDash(username),
    },
    {
      title: '状态',
      dataIndex: 'runStatus',
      filter: {
        type: 'number',
        required: true,
        field: 'run_status',
        options: dicOptions(kafkaBrokerStatusDic).map((option) => ({
          value: String(option.value),
          label: option.label,
        })),
      },
      width: 100,
      render: (value: KafkaBrokerStatus, record) => (
        <StatusTag dic={kafkaBrokerStatusDic} value={value} detail={statusDetailOf(record)} />
      ),
    },
    {
      title: '备注',
      dataIndex: 'remark',
      filter: { required: false, placeholder: '备注包含…' },
      width: 110,
      ellipsis: true,
      render: (remark?: string | null) => (
        <span className="dbz-ellipsis" title={orDash(remark)}>
          {orDash(remark)}
        </span>
      ),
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
          confirmContent="禁用后这台集群不参与健康检查，挂在它上面的连接器发不了 Kafka 信号；重新启用后下一轮检查会重新判定。"
          onToggle={async (next) => {
            await kafkaBrokerApi.modify({ id: record.id, enabled: next });
            reload();
          }}
        />
      ),
    },
    {
      title: '操作',
      key: 'actions',
      width: 260,
      fixed: 'right',
      render: (_, record) => (
        <Space size={4} wrap>
          <Button
            type="link"
            size="small"
            icon={<ThunderboltOutlined />}
            loading={checking === record.id}
            onClick={() => handleCheck(record)}
          >
            检测
          </Button>
          <Button
            type="link"
            size="small"
            icon={<DownloadOutlined />}
            onClick={() => handleBackup(record)}
          >
            备份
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
          icon={<UploadOutlined />}
          onClick={() => {
            if (restoreFileRef.current) {
              restoreFileRef.current.value = '';
              restoreFileRef.current.click();
            }
          }}
        >
          恢复集群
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
          message="加载 Kafka 集群列表失败"
          description={errorMessage(error)}
          action={
            <Button size="small" onClick={reload}>
              重试
            </Button>
          }
        />
      )}

      <SpecTable<DbzKafkaBrokerVo>
        importConfig={importConfig}
        pageKey="dbz-kafka-broker"
        onReload={reload}
        sorts={sorts}
        onSortsChange={handleSort}
        columnFilters={columnFilters}
        onColumnFiltersChange={applyColumnFilters}
        minWidth={1180}
        rowKey="id"
        loading={loading}
        columns={columns}
        dataSource={data.list}
        locale={{ emptyText: loading ? '加载中…' : '暂无 Kafka 集群' }}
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

      <KafkaBrokerForm
        open={formOpen}
        record={editing}
        onCancel={() => setFormOpen(false)}
        onSuccess={() => {
          setFormOpen(false);
          reload();
        }}
      />

      <input
        ref={restoreFileRef}
        type="file"
        accept=".json,application/json"
        style={{ display: 'none' }}
        data-restore-file
        onChange={handleRestoreFileChange}
      />

      <RestoreClusterModal
        request={restoreRequest}
        onClose={() => setRestoreRequest(null)}
        onDone={reload}
      />
      {controlledDelete.dialog}
    </Card>
  );
}
