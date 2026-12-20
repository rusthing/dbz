/** 死信证据展示的共享小部件：原文还原、复制、缺口提示与重投时间线。 */
import { App as AntdApp, Alert, Button, Empty, Spin, Tag, Typography } from '@/components/legacy-ui';
import { CheckCircleOutlined, CloseOutlined, CopyOutlined, ReloadOutlined } from '@/components/icons';
import type { DbzDeadLetterAttemptVo } from '../../api/types';
import type { ApiError } from '../../api/client';
import { errorMessage } from '@/lib/error-hints';
import { formatMs, orDash, shortId } from '@/lib/format';

const ERROR_FAMILY_LABELS: Record<string, string> = {
  transport_timeout: '传输 / 超时',
  data_format: '数据格式',
  field_validation: '字段校验',
  constraint_violation: '约束冲突',
  serialization: '序列化',
  connection_config: '连接 / 配置',
  downstream_business: '下游业务',
  unknown: '未知',
  legacy: '历史回填',
};

/** 展示用中文标签；查询与复制原始错误码时仍使用后端枚举值。 */
export function errorFamilyLabel(family?: string | null): string {
  return family ? ERROR_FAMILY_LABELS[family] ?? family : '—';
}

export async function copyText(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    // 非安全上下文或剪贴板权限不可用时退回临时 textarea。
  }
  const textarea = document.createElement('textarea');
  textarea.value = text;
  textarea.style.position = 'fixed';
  textarea.style.opacity = '0';
  document.body.appendChild(textarea);
  textarea.select();
  const copied = document.execCommand('copy');
  textarea.remove();
  return copied;
}

export function CopyButton({ text, label = '文本', ariaLabel }: { text: string; label?: string; ariaLabel?: string }) {
  const { message } = AntdApp.useApp();
  return (
    <Button
      type="text"
      size="small"
      icon={<CopyOutlined />}
      aria-label={ariaLabel ?? `复制${label}`}
      onClick={() => void copyText(text).then((ok) => {
        if (ok) message.success(`${label}已复制`);
        else message.error('复制失败，请手动选择文本');
      })}
    />
  );
}

/** DLQ 的非 JSON 文本/有损 UTF-8 包装需要拆开显示，不能让包装键冒充业务报文。 */
export function payloadText(value: unknown): string {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    const raw = (value as Record<string, unknown>).__raw_utf8;
    if (typeof raw === 'string') return raw;
  }
  return JSON.stringify(value ?? null, null, 2) ?? '';
}

export function isRawPayload(value: unknown): boolean {
  return Boolean(
    value && typeof value === 'object' && !Array.isArray(value) &&
      typeof (value as Record<string, unknown>).__raw_utf8 === 'string',
  );
}

export function payloadTruncationMeta(value: unknown): { truncated: boolean; originalBytes?: number } {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return { truncated: false };
  const row = value as Record<string, unknown>;
  return {
    truncated: row.__truncated === true,
    originalBytes: typeof row.__original_bytes === 'number' ? row.__original_bytes : undefined,
  };
}

export function EvidenceWarnings({
  complete,
  payloadTruncated,
  stacktraceTruncated,
  payload,
}: {
  complete?: boolean | null;
  payloadTruncated?: boolean | null;
  stacktraceTruncated?: boolean | null;
  payload?: unknown;
}) {
  const payloadMeta = payloadTruncationMeta(payload);
  const truncatedPayload = payloadTruncated === true || payloadMeta.truncated;
  if (complete !== false && !truncatedPayload && stacktraceTruncated !== true) return null;
  return (
    <div className="dbz-evidence-warnings">
      {complete === false && (
        <Alert
          type="warning"
          showIcon
          message="历史证据不完整"
          description="缺失的异常类、堆栈或 DLQ 坐标保持为空，不代表 Connect 没有返回过；请结合原始 DLQ 记录核查。"
        />
      )}
      {truncatedPayload && (
        <Alert
          type="warning"
          showIcon
          message="原始报文快照已截断"
          description={`页面只保存了前一段内容${payloadMeta.originalBytes ? `（原始约 ${payloadMeta.originalBytes} 字节）` : ''}。截断快照禁止直接按原文重投；请到 DLQ topic 核对完整原文，或在允许修改时提交完整报文。`}
        />
      )}
      {stacktraceTruncated === true && (
        <Alert
          type="warning"
          showIcon
          message="异常堆栈已截断"
          description="保存的堆栈超过证据长度上限；异常类、消息与错误码仍保留，完整堆栈需查 Connect 日志。"
        />
      )}
    </div>
  );
}

export function ErrorBlock({ error, onRetry, noun }: { error: ApiError | null; onRetry?: () => void; noun: string }) {
  if (!error) return null;
  const forbidden = error.status === 403;
  return (
    <Alert
      type={forbidden ? 'warning' : 'error'}
      showIcon
      message={forbidden ? `没有查看${noun}的权限` : `${noun}加载失败`}
      description={forbidden ? '请联系管理员分配现有死信查询权限；其它可用区域不受影响。' : errorMessage(error)}
      action={!forbidden && onRetry ? <Button size="small" onClick={onRetry}>重试</Button> : undefined}
    />
  );
}

export function AttemptTimeline({
  attempts = [],
  loading,
  error,
  page,
  total,
  pageSize,
  onPage,
  onReload,
  onOpenRecord,
  compact = false,
}: {
  attempts: DbzDeadLetterAttemptVo[];
  loading: boolean;
  error: ApiError | null;
  page: number;
  total: number;
  pageSize: number;
  onPage: (page: number) => void;
  onReload: () => void;
  onOpenRecord?: (id: string) => void;
  compact?: boolean;
}) {
  const pages = Math.max(1, Math.ceil(total / pageSize));
  return (
    <section className={`dbz-attempts ${compact ? 'dbz-attempts-compact' : ''}`}>
      <div className="dbz-section-head">
        <div>
          <Typography.Title level={5}>重投尝试时间线</Typography.Title>
          <Typography.Text type="secondary">
            成功仅表示写回源 topic，等待 Connect 再次处理，不代表下游已恢复。
          </Typography.Text>
        </div>
        <Button size="small" icon={<ReloadOutlined />} loading={loading} onClick={onReload}>刷新</Button>
      </div>
      <ErrorBlock error={error} onRetry={onReload} noun="重投历史" />
      {loading && attempts.length === 0 && <div className="dbz-inline-loading"><Spin /> 正在加载尝试历史…</div>}
      {!loading && !error && attempts.length === 0 && (
        <Empty image={Empty.PRESENTED_IMAGE_SIMPLE} description="还没有重投尝试" />
      )}
      <ol className="dbz-timeline">
        {attempts.map((attempt) => (
          <li key={attempt.id} className={attempt.success ? 'is-success' : 'is-failure'}>
            <span className="dbz-timeline-dot">
              {attempt.success ? <CheckCircleOutlined /> : <CloseOutlined />}
            </span>
            <div className="dbz-timeline-body">
              <div className="dbz-timeline-title">
                <strong>第 {attempt.attemptNo} 次</strong>
                <Tag color={attempt.success ? 'success' : 'error'}>
                  {attempt.success ? '已写回，等待再次处理' : '写回失败'}
                </Tag>
                <Tag>{attempt.payloadMode === 'modified' ? '修改报文' : '原始报文'}</Tag>
                <span>{formatMs(attempt.createMs)}</span>
              </div>
              <div className="dbz-timeline-meta">
                <span>操作人 #{shortId(attempt.operatorId)}</span>
                <span className="dbz-mono">目标 {orDash(attempt.targetTopic)}{attempt.targetPartition != null ? `#${attempt.targetPartition}` : ''}</span>
                {onOpenRecord && (
                  <Button type="link" size="small" onClick={() => onOpenRecord(attempt.deadLetterId)}>
                    记录 #{shortId(attempt.deadLetterId)}
                  </Button>
                )}
              </div>
              <pre className="dbz-attempt-result">{orDash(attempt.resultMessage)}</pre>
              {attempt.payload !== undefined && attempt.payload !== null && (
                <details className="dbz-attempt-payload">
                  <summary>查看本次实际发送的报文快照</summary>
                  <div className="dbz-detail-section-head">
                    <span />
                    <CopyButton text={payloadText(attempt.payload)} label="尝试报文" />
                  </div>
                  <pre className="dbz-json-view">{payloadText(attempt.payload)}</pre>
                </details>
              )}
            </div>
          </li>
        ))}
      </ol>
      {total > pageSize && (
        <div className="dbz-pager">
          <Button size="small" disabled={page <= 1 || loading} onClick={() => onPage(page - 1)}>上一页</Button>
          <span>第 {page} / {pages} 页 · 共 {total} 次</span>
          <Button size="small" disabled={page >= pages || loading} onClick={() => onPage(page + 1)}>下一页</Button>
        </div>
      )}
    </section>
  );
}
