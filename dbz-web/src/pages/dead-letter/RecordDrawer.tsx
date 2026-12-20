/** 单条死信完整证据、待投报文编辑与该记录的重投历史。 */
import { Alert, Button, Col, Empty, Input, Row, Space, Tag, Typography } from '@/components/legacy-ui';
import { DeleteOutlined, EditOutlined, RedoOutlined, SaveOutlined, UndoOutlined, WarningOutlined, CheckOutlined } from '@/components/icons';
import { Drawer } from '@/components/ui/compat';
import type {
  DbzDeadLetterAttemptVo,
  DbzDeadLetterVo,
  DeadLetterStatus,
  Id,
} from '../../api/types';
import type { ApiError } from '../../api/client';
import { DicStatusTag as StatusTag } from '@/components/ui/DicStatusTag';
import { useAuth } from '../../auth/AuthContext';
import { deadLetterFailureCategoryDic, deadLetterFailureSubtypeDic, deadLetterStatusDic } from '../../dic';
import { formatMs, orDash, shortId } from '../../utils/format';
import {
  AttemptTimeline,
  CopyButton,
  ErrorBlock,
  EvidenceWarnings,
  errorFamilyLabel,
  isRawPayload,
  payloadText,
} from './evidence';

const STATUS_PENDING: DeadLetterStatus = 0;
const STATUS_RETRIED: DeadLetterStatus = 1;
const STATUS_MANUAL: DeadLetterStatus = 3;

export default function RecordDrawer({
  recordId,
  detail,
  loading,
  error,
  onReload,
  onClose,
  nameOf,
  payloadDraft,
  payloadError,
  onPayloadChange,
  savingPayload,
  acting,
  onSavePayload,
  onRetryOriginal,
  onRetryEdited,
  onDiscard,
  onMarkHandled,
  onUndoHandled,
  onLocateConnector,
  attempts,
  attemptsLoading,
  attemptsError,
  attemptPage,
  attemptTotal,
  attemptPageSize,
  onAttemptPage,
  onReloadAttempts,
}: {
  recordId: Id | null;
  detail: DbzDeadLetterVo | null;
  loading: boolean;
  error: ApiError | null;
  onReload: () => void;
  onClose: () => void;
  nameOf: (id: Id) => string;
  payloadDraft: string;
  payloadError?: string;
  onPayloadChange: (value: string) => void;
  savingPayload: boolean;
  acting: boolean;
  onSavePayload: () => void;
  onRetryOriginal: (record: DbzDeadLetterVo) => void;
  onRetryEdited: (record: DbzDeadLetterVo) => void;
  onDiscard: (records: DbzDeadLetterVo[]) => void;
  onMarkHandled: (records: DbzDeadLetterVo[]) => void;
  onUndoHandled: (records: DbzDeadLetterVo[]) => void;
  onLocateConnector: (id: Id) => void;
  attempts: DbzDeadLetterAttemptVo[];
  attemptsLoading: boolean;
  attemptsError: ApiError | null;
  attemptPage: number;
  attemptTotal: number;
  attemptPageSize: number;
  onAttemptPage: (page: number) => void;
  onReloadAttempts: () => void;
}) {
  const pending = detail?.status === STATUS_PENDING;
  const manual = detail?.status === STATUS_MANUAL;
  const { hasPerm } = useAuth();
  const canRetry = hasPerm('POST:/dbz/dead-letter/retry');
  const canEdit = hasPerm('POST:/dbz/dead-letter/edit-payload');
  const canDiscard = hasPerm('POST:/dbz/dead-letter/discard');
  const canHandle = hasPerm('POST:/dbz/dead-letter/mark-handled');
  const canUndo = hasPerm('POST:/dbz/dead-letter/unmark-handled');

  return (
    <Drawer
      open={Boolean(recordId)}
      title={detail ? `死信证据 · #${shortId(detail.id)}` : '死信证据'}
      width="760px"
      onClose={onClose}
      extra={detail && (
        <Space wrap>
          <Button size="small" onClick={() => onLocateConnector(detail.connectorId)}>定位连接器</Button>
          {pending && detail.payloadTruncated !== true && canRetry && (
            <Button size="small" icon={<RedoOutlined />} loading={acting} onClick={() => onRetryOriginal(detail)}>
              按原报文重投
            </Button>
          )}
          {pending && canHandle && (
            <Button size="small" icon={<CheckOutlined />} onClick={() => onMarkHandled([detail])}>已处理</Button>
          )}
          {pending && canDiscard && (
            <Button size="small" danger icon={<DeleteOutlined />} onClick={() => onDiscard([detail])}>废弃</Button>
          )}
          {manual && canUndo && (
            <Button size="small" icon={<UndoOutlined />} loading={acting} onClick={() => onUndoHandled([detail])}>
              撤销处理
            </Button>
          )}
        </Space>
      )}
    >
      <div className="dbz-record-drawer">
        <ErrorBlock error={error} onRetry={onReload} noun="死信完整证据" />
        {loading && !detail && <div className="dbz-inline-loading">正在读取完整报文与异常上下文…</div>}
        {!loading && !detail && !error && <Empty description="记录不存在或已被清理" />}

        {detail && (
          <>
            <Alert
              type="info"
              showIcon
              className="dbz-recovery-alert"
              message={detail.status === STATUS_RETRIED ? '已写回，等待再次处理' : '重投成功不等于下游恢复'}
              description={
                detail.status === STATUS_RETRIED
                  ? '该记录已成功写回源 topic，只表示 Kafka 接收成功；需等待 Connect 再次消费，并以新的失败记录或下游核实为准。'
                  : '系统没有下游成功回执，不能把一次成功写回标记为“已恢复”。人工处理与废弃是两种不同结论。'
              }
            />
            <EvidenceWarnings
              complete={detail.evidenceComplete}
              payloadTruncated={detail.payloadTruncated}
              stacktraceTruncated={detail.stacktraceTruncated}
              payload={detail.payload}
            />

            <section className="dbz-detail-section">
              <div className="dbz-section-head">
                <Typography.Title level={5}>概览与影响</Typography.Title>
                <Space size={6} wrap>
                  <StatusTag dic={deadLetterStatusDic} value={detail.status} />
                  <StatusTag dic={deadLetterFailureCategoryDic} value={detail.failureCategory} />
                  <StatusTag dic={deadLetterFailureSubtypeDic} value={detail.failureSubtype} />
                  {detail.evidenceComplete === false && <Tag color="warning">证据不完整</Tag>}
                </Space>
              </div>
              <div className="dbz-detail-grid">
                <div><span>下游连接器</span><strong>{nameOf(detail.connectorId)}</strong><small className="dbz-mono">{detail.connectorId}</small></div>
                <div><span>源 Topic</span><strong className="dbz-mono">{orDash(detail.topic)}</strong></div>
                <div><span>源分区 / Offset</span><strong className="dbz-mono">{orDash(detail.partition)} / {orDash(detail.offset)}</strong></div>
                <div><span>记录键</span><strong className="dbz-mono dbz-break-all">{orDash(detail.recordKey)}</strong></div>
                <div><span>错误码</span><strong className="dbz-mono">{orDash(detail.errorCode)}</strong></div>
                <div><span>错误族</span><strong>{errorFamilyLabel(detail.errorFamily)}</strong></div>
                <div><span>首次发生</span><strong>{formatMs(detail.firstSeenMs)}</strong></div>
                <div><span>最近发生</span><strong>{formatMs(detail.lastSeenMs)}</strong></div>
                <div><span>处理人</span><strong>{detail.handledBy ? `#${shortId(detail.handledBy)}` : '--'}</strong></div>
                <div><span>处理时间</span><strong>{formatMs(detail.handledMs)}</strong></div>
              </div>
              {detail.remark && <div className="dbz-handled-remark"><span>处理说明</span><p>{detail.remark}</p></div>}
            </section>

            <section className="dbz-detail-section">
              <div className="dbz-section-head">
                <Typography.Title level={5}>异常全文与 DLQ 坐标</Typography.Title>
                {detail.failureDetail && <CopyButton text={detail.failureDetail} label="异常全文" />}
              </div>
              <div className="dbz-coordinate-grid">
                <div><span>异常类</span><code>{orDash(detail.exceptionClass)}</code><CopyButton text={detail.exceptionClass ?? ''} label="异常类" /></div>
                <div><span>异常消息</span><code>{orDash(detail.exceptionMessage)}</code><CopyButton text={detail.exceptionMessage ?? ''} label="异常消息" /></div>
                <div><span>DLQ Topic</span><code>{orDash(detail.dlqTopic)}</code></div>
                <div><span>DLQ 分区 / Offset</span><code>{orDash(detail.dlqPartition)} / {orDash(detail.dlqOffset)}</code></div>
              </div>
              <Typography.Paragraph strong className="dbz-error-reason">{orDash(detail.reason)}</Typography.Paragraph>
              {detail.failureDetail ? (
                <pre className="dbz-json-view dbz-full-stacktrace">{detail.failureDetail}</pre>
              ) : (
                <Typography.Text type="secondary">没有保存异常上下文全文。</Typography.Text>
              )}
            </section>

            <section className="dbz-detail-section">
              <Typography.Title level={5}>原始报文与待投报文</Typography.Title>
              <Row gutter={16} className="dbz-payload-row">
                <Col span={detail.canEditPayload && canEdit ? 12 : 24}>
                  <div className="dbz-detail-section-head">
                    <Typography.Text strong>原始报文（永不覆盖）</Typography.Text>
                    <CopyButton text={payloadText(detail.payload)} label="原始报文" />
                  </div>
                  {isRawPayload(detail.payload) && (
                    <Typography.Text type="secondary">非 JSON 文本按原文展示；保留包装仅用于接口传输。</Typography.Text>
                  )}
                  <pre className="dbz-json-view">{payloadText(detail.payload)}</pre>
                </Col>
                {detail.canEditPayload && canEdit && (
                  <Col span={12}>
                    <div className="dbz-detail-section-head">
                      <Typography.Text strong>已保存的待投报文</Typography.Text>
                      <CopyButton text={payloadText(detail.pendingPayload ?? detail.payload)} label="待投报文" />
                    </div>
                    <div className="dbz-payload-meta">
                      <span>编辑人 {detail.payloadEditedBy ? `#${shortId(detail.payloadEditedBy)}` : '尚未单独保存'}</span>
                      <span>{formatMs(detail.payloadEditedMs)}</span>
                    </div>
                    <pre className="dbz-json-view">{payloadText(detail.pendingPayload ?? detail.payload)}</pre>
                  </Col>
                )}
              </Row>

              {detail.canEditPayload && canEdit ? (
                <div className="dbz-payload-editor">
                  <Alert
                    type="info"
                    showIcon
                    message="修改只保存为待投报文"
                    description="原始报文不会被覆盖；提交前校验 JSON，是否满足下游字段约束由服务端与再次消费结果决定。"
                  />
                  <Typography.Title level={5}><EditOutlined /> 编辑待投报文</Typography.Title>
                  <Input.TextArea
                    className="dbz-json-editor"
                    value={payloadDraft}
                    status={payloadError ? 'error' : undefined}
                    autoSize={{ minRows: 9, maxRows: 18 }}
                    onChange={(event) => onPayloadChange(event.target.value)}
                  />
                  {payloadError && <Alert type="error" showIcon message="报文校验未通过" description={payloadError} />}
                  <Space wrap>
                    <Button icon={<SaveOutlined />} loading={savingPayload} onClick={onSavePayload}>保存待投</Button>
                    <Button type="primary" icon={<RedoOutlined />} loading={acting} disabled={!pending} onClick={() => onRetryEdited(detail)}>
                      用编辑后的报文重投
                    </Button>
                    <Button icon={<UndoOutlined />} onClick={() => onPayloadChange(payloadText(detail.pendingPayload ?? detail.payload))}>恢复编辑框</Button>
                  </Space>
                </div>
              ) : (
                <Alert
                  type="warning"
                  showIcon
                  icon={<WarningOutlined />}
                  message="该记录不允许修改报文"
                  description="只有字段不合规类且服务端允许编辑的 JSON 报文可修改；其它记录只能按原文重投或废弃。"
                />
              )}
            </section>

            <AttemptTimeline
              attempts={attempts}
              loading={attemptsLoading}
              error={attemptsError}
              page={attemptPage}
              total={attemptTotal}
              pageSize={attemptPageSize}
              onPage={onAttemptPage}
              onReload={onReloadAttempts}
            />
          </>
        )}
      </div>
    </Drawer>
  );
}
