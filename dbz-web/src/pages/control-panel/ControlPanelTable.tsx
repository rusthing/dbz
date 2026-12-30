/**
 * 控制面板的表格视图。
 *
 * 与图形视图共用同一份 `nodes`（`scopeNodes`）和同一套操作回调：
 * 图里能做的操作这里也能做，选中行也走同一个 `selectedNodeKey`，
 * 属性面板（由 index.tsx 渲染）在两个视图里保持同一份内容。
 *
 * 排序值/启用状态都从节点记录读，不额外请求接口。操作列复用图形视图的
 * `CanvasNodeAction` 枚举，避免两套操作口径漂移。
 */
import { Button, Space, Switch, Tag, Tooltip } from '@/components/legacy-ui';
import {
  NODE_KIND_COLOR,
  NODE_KIND_LABEL,
  type CanvasNode,
  type CanvasNodeAction,
  type CanvasNodeKind,
} from './canvas-model';
import {
  connectorRunStatusDic,
  dicItem,
  kafkaBrokerStatusDic,
  kafkaConnectStatusDic,
} from '../../dic';
import { SpecTable, filterSpecRows, type SpecColumn, type SpecSort } from '../../components/SpecTable';
import type { ColumnFilterValues } from '@/components/crud/column-filter';
import { sortRows } from '@/lib/table-sort';
import { useMemo, useState } from 'react';

/** 状态折算：与图形视图的属性面板同一套字典，不新增口径。 */
function statusOf(node: CanvasNode): { value: number; label: string; color: string } {
  let dic = connectorRunStatusDic;
  let value = 0;
  if (node.kind === 'broker') {
    dic = kafkaBrokerStatusDic;
    const broker = node.record as { enabled: boolean; runStatus: number };
    value = !broker.enabled ? 2 : broker.runStatus === 1 ? 1 : broker.runStatus === 3 ? 5 : 0;
  } else if (node.kind === 'connect') {
    dic = kafkaConnectStatusDic;
    value = !node.cluster?.enabled
      ? 2
      : node.health?.error || node.health?.health?.reachable === false || node.liveIssue
        ? 3
        : node.health?.health?.reachable
          ? 1
          : 0;
  } else {
    const record = node.record as { enabled: boolean; runStatus?: number };
    value = !record.enabled || node.connectDisabled ? 2 : (record.runStatus ?? 0);
  }
  const item = dicItem(dic as never, value as never);
  return { value, label: item?.label ?? `未知状态(${value})`, color: item?.color ?? 'default' };
}

/** 每个节点可用的操作，与图形视图卡片操作行保持一致。 */
function actionsOf(node: CanvasNode): CanvasNodeAction[] {
  const base: CanvasNodeAction[] = ['check', 'edit'];
  if (node.kind === 'broker') {
    return [...base, 'backup-cluster', 'restore-cluster', 'delete'];
  }
  if (node.kind === 'connect') {
    return [...base, 'export-connectors', 'import-connectors', 'delete'];
  }
  return [...base, 'restart', 'reset-offsets', 'inspect-inconsistent', 'dead-letter', 'delete'];
}

const ACTION_LABEL: Record<CanvasNodeAction, string> = {
  check: '检测',
  restart: '重启',
  'reset-offsets': '重置位点',
  resync: '重新同步',
  'export-connectors': '导出连接器',
  'import-connectors': '导入连接器',
  'backup-cluster': '备份集群',
  'restore-cluster': '恢复集群',
  'inspect-inconsistent': '核对配置',
  edit: '编辑',
  delete: '删除',
  'dead-letter': '死信',
};

export interface ControlPanelTableProps {
  nodes: CanvasNode[];
  selectedNodeKey: string | null;
  onSelectNode: (key: string) => void;
  onNodeAction: (node: CanvasNode, action: CanvasNodeAction) => void;
  onToggleNode: (node: CanvasNode, enabled: boolean) => void;
  togglingNodeKey: string | null;
}

export function ControlPanelTable({
  nodes,
  selectedNodeKey,
  onSelectNode,
  onNodeAction,
  onToggleNode,
  togglingNodeKey,
}: ControlPanelTableProps) {
  // 侧栏表就是画布里的全量节点（不再单独请求），属于快照表：表头漏斗本地筛。
  const [columnFilters, setColumnFilters] = useState<ColumnFilterValues>({});

  const columns: SpecColumn<CanvasNode>[] = [
    {
      title: '类型',
      dataIndex: 'kind',
      width: 130,
      // 有 options 即按枚举处理（多选 + 全选/取消），不要另写 type。
      filter: {
        options: (Object.keys(NODE_KIND_LABEL) as CanvasNodeKind[]).map((kind) => ({
          value: kind,
          label: NODE_KIND_LABEL[kind],
        })),
      },
      render: (kind: CanvasNodeKind) => (
        <Tag color={NODE_KIND_COLOR[kind]}>{NODE_KIND_LABEL[kind]}</Tag>
      ),
    },
    {
      title: '名称',
      dataIndex: 'name',
      width: 200,
      filter: true,
      render: (name: string, node) => (
        <button
          type="button"
          className="dbz-table-link"
          onClick={() => onSelectNode(node.key)}
        >
          {name}
        </button>
      ),
    },
    { title: '标识 / topic', dataIndex: 'sub', ellipsis: true, filter: true },
    {
      title: '所属集群',
      key: 'broker',
      width: 160,
      ellipsis: true,
      filter: true,
      render: (_: unknown, node) => node.broker?.name ?? '—',
    },
    {
      title: '状态',
      key: 'status',
      width: 110,
      // 状态文案跨种类取自不同字典（Kafka / Connect / 连接器各有词表），
      // 拼一份并集选项既难维护又会随字典漂移，这里按文案文本筛。
      filter: true,
      render: (_: unknown, node) => {
        const s = statusOf(node);
        return <Tag color={s.color}>{s.label}</Tag>;
      },
    },
    {
      title: '启用',
      key: 'enabled',
      fixed: 'right',
      width: 78,
      // 开关列：布尔量必须用开关的筛法（是 / 否）而不是文本框。
      filter: { type: 'boolean' },
      render: (_: unknown, node) => {
        const record = node.record as { enabled: boolean };
        const busy = togglingNodeKey === node.key;
        return (
          <Tooltip title={record.enabled ? '关闭即停用' : '打开即启用'}>
            <span aria-busy={busy}>
              <Switch
                size="small"
                checked={record.enabled}
                loading={busy}
                onChange={(checked) => onToggleNode(node, checked)}
              />
            </span>
          </Tooltip>
        );
      },
    },
    {
      title: '操作',
      key: 'actions',
      width: 220,
      render: (_: unknown, node) => (
        <Space size={2} wrap>
          {actionsOf(node).map((action) => (
            <Button
              key={action}
              size="small"
              type={action === 'delete' ? 'text' : 'link'}
              danger={action === 'delete'}
              onClick={() => onNodeAction(node, action)}
            >
              {ACTION_LABEL[action]}
            </Button>
          ))}
        </Space>
      ),
    },
  ];

  /** 画布侧栏：全量节点本地排序 */
  const [sorts, setSorts] = useState<SpecSort[]>([]);
  const rows = useMemo(() => sortRows(nodes, sorts), [nodes, sorts]);

  return (
    <div className="dbz-control-table">
      <SpecTable<CanvasNode>
        pageKey="dbz-control-canvas"
        fill={false}
        sorts={sorts}
        onSortsChange={setSorts}
        minWidth={1100}
        rowKey="key"
        columns={columns}
        columnFilters={columnFilters}
        onColumnFiltersChange={setColumnFilters}
        dataSource={filterSpecRows(rows, columns, columnFilters, (node, key) => {
          // 派生列（集群名、状态文案、开关值）按渲染口径取值，和用户看到的字一致。
          if (key === 'broker') return node.broker?.name ?? '';
          if (key === 'status') return statusOf(node).label;
          if (key === 'enabled') return (node.record as { enabled?: boolean }).enabled;
          return (node as unknown as Record<string, unknown>)[key];
        })}
        pagination={{ pageSize: 50, showSizeChanger: false }}
        rowClassName={(node) => (node.key === selectedNodeKey ? 'dbz-table-row-selected' : '')}
        onRow={(node) => ({ onClick: () => onSelectNode(node.key) })}
      />
    </div>
  );
}
