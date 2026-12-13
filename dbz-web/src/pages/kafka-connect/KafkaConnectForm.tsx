/**
 * # 集群表单
 *
 * 新增与编辑共用一个弹窗：有 `record` 就是编辑，没有就是新增。
 *
 * 两件事要在这里定下来：
 *
 * 1. **地址**（`url`）—— 健康检查的探测目标。系统在改地址时会先把旧地址上的
 *    连接器全部注销，所以这里给出明确提示，避免运维误以为只是换个字符串。
 * 2. **Kafka 集群**（`kafkaBrokerId`）—— 这台 worker 上的连接器把信号投到哪个
 *    集群。「再同步」走 Kafka 通道时要顺着它找 broker，所以新增、编辑都必填。
 *
 * 「启用」不在这里：它在列表的启用列上切换（见 `EnabledSwitch`），因为禁用会连带
 * 注销集群上的连接器，不适合混在「改个名字、改个地址」的表单里一起提交。
 */

import { Alert, App as AntdApp, Button, Form, Input, Select } from '@/components/legacy-ui';
import { Modal } from '../../lib/federated-overlay';
import { useCallback, useEffect, useState } from 'react';
import { kafkaBrokerApi } from '../../api/kafka-broker';
import { kafkaConnectApi } from '../../api/kafka-connect';
import type { DbzKafkaConnectVo, Id } from '../../api/types';
import { useCancelConfirm } from '../../hooks/useCancelConfirm';
import { errorMessage } from '../../utils/format';

interface KafkaConnectFormProps {
  open: boolean;
  /** 为空表示新增 */
  record?: DbzKafkaConnectVo | null;
  /** 从控制面 Kafka 集群节点的「+」新增时，所属集群已固定，表单不再出现该选择 */
  fixedKafkaBrokerId?: Id | null;
  onCancel: () => void;
  onSuccess: () => void;
}

interface FormValues {
  name: string;
  url: string;
  kafkaBrokerId?: Id;
  remark?: string;
}

export default function KafkaConnectForm({
  open,
  record,
  fixedKafkaBrokerId,
  onCancel,
  onSuccess,
}: KafkaConnectFormProps) {
  const { message } = AntdApp.useApp();
  const [form] = Form.useForm<FormValues>();
  const [submitting, setSubmitting] = useState(false);
  const [brokerOptions, setBrokerOptions] = useState<{ value: Id; label: string }[]>([]);
  const [brokerError, setBrokerError] = useState<string | null>(null);
  const isEdit = Boolean(record);
  /** 所属 Kafka 集群已确定（编辑或从控制面 + 新增）时整项不出现 */
  const hideKafkaBrokerId = isEdit || fixedKafkaBrokerId != null;
  const { handleCancel, markPristine } = useCancelConfirm(form, onCancel);

  /**
   * 打开时拉一次 Kafka 集群列表：集群数量不多，而选项要显示「名称 + 地址」，
   * 由页面传进来会多一层参数传递，这里自己取更省事。
   */
  const loadBrokers = useCallback(() => {
    setBrokerError(null);
    kafkaBrokerApi
      .list()
      .then((brokers) => {
        setBrokerOptions(
          brokers.map((broker) => ({
            value: broker.id,
            label: `${broker.name}（${broker.bootstrapServers}）`,
          })),
        );
      })
      .catch((error: unknown) => {
        // 空下拉 + 「还没有记录」会让人误以为真的没建过集群，必须说清是加载失败
        setBrokerOptions([]);
        setBrokerError(errorMessage(error));
      });
  }, []);

  useEffect(() => {
    if (open && !hideKafkaBrokerId) {
      loadBrokers();
    }
  }, [open, hideKafkaBrokerId, loadBrokers]);

  /**
   * # 弹窗完全打开后同步表单
   *
   * Modal 的子树是**懒挂载**的：`open` 从 false 变 true 的那次提交里 Form 还没挂上，
   * 此时在 effect 里调 `setFieldsValue` 会静默失效（form 未连接）。放在
   * `afterOpenChange` 里就一定能拿到已挂载的实例。
   */
  const syncForm = (visible: boolean) => {
    if (!visible) {
      return;
    }
    // 先清空上一次的取值与 touched，避免「新建 -> 立刻编辑」时残留状态
    form.resetFields();
    if (record) {
      form.setFieldsValue({
        name: record.name,
        url: record.url,
        kafkaBrokerId: record.kafkaBrokerId,
        remark: record.remark ?? '',
      });
    }
    // 回填完成，记录基线；此后值有变化才算脏
    markPristine();
  };

  const handleSubmit = async () => {
    const values = await form.validateFields().catch(() => null);
    if (!values) {
      return;
    }

    setSubmitting(true);
    try {
      const common = {
        name: values.name.trim(),
        url: values.url.trim(),
        // 传空串而不是 undefined：ModifyDto 用 Option<Option<String>> 区分「不改」与「清空」
        remark: values.remark?.trim() ?? '',
      };
      if (record) {
        // 编辑不改所属 Kafka 集群；不带 enabled：没传的字段不会被写回，不会覆盖列表上的开关
        await kafkaConnectApi.modify({ ...common, id: record.id });
      } else {
        const kafkaBrokerId = fixedKafkaBrokerId ?? values.kafkaBrokerId;
        if (!kafkaBrokerId) {
          message.error('请选择 Kafka 集群');
          setSubmitting(false);
          return;
        }
        // 新增不提交状态字段，由系统库默认值启用；之后在列表的启用列里切换
        await kafkaConnectApi.add({ ...common, kafkaBrokerId });
      }
      message.success(isEdit ? '修改成功' : '新增成功');
      onSuccess();
    } catch (error) {
      message.error(errorMessage(error));
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <Modal
      open={open}
      title={isEdit ? `编辑集群 · ${record?.name ?? ''}` : '新增 Kafka Connect 集群'}
      okText="保存"
      cancelText="取消"
      confirmLoading={submitting}
      onOk={handleSubmit}
      onCancel={handleCancel}
      afterOpenChange={syncForm}
      width={600}
    >
      <Form form={form} layout="vertical" style={{ marginTop: 12 }}>
        <Form.Item
          name="name"
          label="名称"
          rules={[
            { required: true, whitespace: true, message: '请填写名称' },
            // 库列 `name` 是 varchar(50)
            { max: 50, message: '名称不能超过 50 个字符' },
          ]}
        >
          <Input placeholder="例如 生产集群-华东" allowClear />
        </Form.Item>

        <Form.Item
          name="url"
          label="地址"
          extra="Kafka Connect REST 地址，形如 http://host:8083。修改地址会先注销旧地址上的全部连接器，再由下一轮检查重新部署。"
          rules={[
            { required: true, whitespace: true, message: '请填写地址' },
            // 库列 `url` 是 varchar(100)
            { max: 100, message: '地址不能超过 100 个字符' },
            { pattern: /^https?:\/\/.+/, message: '地址需以 http:// 或 https:// 开头' },
          ]}
        >
          <Input placeholder="http://10.0.0.1:8083" allowClear />
        </Form.Item>

        {!hideKafkaBrokerId && brokerError && (
          <Alert
            type="error"
            showIcon
            style={{ marginBottom: 16 }}
            message="Kafka 集群列表加载失败"
            description={brokerError}
            action={
              <Button size="small" onClick={loadBrokers}>
                重试
              </Button>
            }
          />
        )}

        {/* 所属 Kafka 集群已确定（编辑或从控制面 + 新增）时整项不出现 */}
        {!hideKafkaBrokerId && (
          <Form.Item
            name="kafkaBrokerId"
            label="Kafka 集群"
            extra="这台 worker 上的连接器把变更（以及再同步的信号）写到这里。没有可选项时先去「Kafka 集群」页建一条。"
            rules={[{ required: true, message: '请选择 Kafka 集群' }]}
          >
            <Select
              showSearch
              optionFilterProp="label"
              placeholder={brokerError ? '列表加载失败，请先重试' : '选择 Kafka 集群'}
              options={brokerOptions}
              notFoundContent={brokerError ? '加载失败' : '还没有 Kafka 集群记录'}
            />
          </Form.Item>
        )}

        <Form.Item name="remark" label="备注">
          <Input.TextArea rows={2} maxLength={50} showCount placeholder="选填" />
        </Form.Item>
      </Form>
    </Modal>
  );
}
