/** Connect 当前运行故障：独立于 DLQ 数据问题，查询失败不阻塞死信列表。 */
import { Alert, Button, Tag, Typography } from '@/components/legacy-ui';
import { ReloadOutlined, WarningOutlined } from '@/components/icons';
import type { DbzDeadLetterRuntimeFaultsVo } from '../../api/types';
import { errorMessage } from '@/lib/error-hints';
import { formatMs, orDash } from '@/lib/format';
import type { ApiError } from '../../api/client';
import type { MouseEvent as ReactMouseEvent } from 'react';

export default function RuntimeFaults({
  data,
  loading,
  error,
  onReload,
  onLocateConnector,
}: {
  data: DbzDeadLetterRuntimeFaultsVo | null;
  loading: boolean;
  error: ApiError | null;
  onReload: () => void;
  onLocateConnector: (connectorId: string, connectorType: string) => void;
}) {
  const unavailable = data?.unavailableConnectCount ?? 0;
  const faults = data?.faultCount ?? 0;
  const hasIssue = faults > 0 || unavailable > 0;

  return (
    <section className="dbz-runtime-faults" aria-label="Connect 当前运行故障">
      <div className="dbz-runtime-head">
        <div className="dbz-runtime-title">
          <WarningOutlined />
          <strong>Connect 当前运行故障</strong>
          {data && (
            <Tag color={hasIssue ? 'warning' : 'success'} bordered={false}>
              {faults} 个异常 · {unavailable} 台不可用
            </Tag>
          )}
          <Typography.Text type="secondary">
            实时读取，不是死信记录，也不代表 DLQ 数据问题的根因结论
          </Typography.Text>
        </div>
        <div className="dbz-runtime-actions">
          {data?.checkedMs && (
            <span className="dbz-runtime-time">检查于 {formatMs(data.checkedMs)}</span>
          )}
          <Button size="small" icon={<ReloadOutlined />} loading={loading} onClick={onReload}>
            刷新故障
          </Button>
        </div>
      </div>

      {error && (
        <Alert
          type={error.status === 403 ? 'warning' : 'error'}
          showIcon
          message={error.status === 403 ? '没有查看 Connect 运行故障的权限' : '运行故障加载失败'}
          description={error.status === 403 ? '死信问题队列与全部记录仍可独立使用。' : errorMessage(error)}
          action={error.status !== 403 ? <Button size="small" onClick={onReload}>重试</Button> : undefined}
        />
      )}

      {!error && loading && !data && <div className="dbz-runtime-empty">正在读取 Connect 当前状态…</div>}
      {!error && !loading && data && !hasIssue && (
        <div className="dbz-runtime-empty">已查询的 Connect 未返回连接器或任务异常。</div>
      )}

      {data && hasIssue && (
        <div className="dbz-runtime-list">
          {data.connects.map((connect) => (
            <div key={connect.kafkaConnectId} className="dbz-runtime-connect">
              <div className="dbz-runtime-connect-head">
                <span>{orDash(connect.kafkaConnectName)}</span>
                <span className="dbz-mono dbz-id">#{connect.kafkaConnectId}</span>
                {!connect.available && <Tag color="error">不可用 / 已禁用</Tag>}
                {!connect.available && connect.message && (
                  <span className="dbz-runtime-unavailable">{connect.message}</span>
                )}
              </div>
              {connect.faults.map((fault, index) => (
                <details
                  key={`${fault.connectorName}-${fault.scope}-${fault.taskId ?? 'c'}-${index}`}
                  className="dbz-runtime-fault"
                >
                  <summary>
                    <Tag color="error">{orDash(fault.state)}</Tag>
                    <span className="dbz-mono">{orDash(fault.connectorName)}</span>
                    <span className="dbz-runtime-scope">
                      {fault.scope === 'task' ? `任务 #${orDash(fault.taskId)}` : '连接器'}
                      {fault.workerId ? ` · ${fault.workerId}` : ''}
                    </span>
                    {fault.traceSummary && (
                      <span className="dbz-runtime-summary">{fault.traceSummary}</span>
                    )}
                    {fault.connectorId && (
                      <Button
                        type="link"
                        size="small"
                        onClick={(event: ReactMouseEvent<HTMLElement>) => {
                          event.preventDefault();
                          event.stopPropagation();
                          onLocateConnector(fault.connectorId!, fault.connectorType);
                        }}
                      >
                        在控制面板定位
                      </Button>
                    )}
                  </summary>
                  {fault.trace ? (
                    <pre className="dbz-json-view dbz-runtime-trace">{fault.trace}</pre>
                  ) : (
                    <Typography.Text type="secondary">Connect 未返回 trace，不补造异常堆栈。</Typography.Text>
                  )}
                </details>
              ))}
            </div>
          ))}
        </div>
      )}
    </section>
  );
}
