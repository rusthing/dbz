/** 取消时比对表单快照；脏表单继续使用统一 Confirm，不引入第二套弹窗。 */
import { useCallback, useRef } from 'react';
import { useConfirm } from '@/components/ui/overlay';

interface FormInstanceLike {
  getFieldsValue: (all?: boolean) => unknown;
  resetFields: () => void;
}

export function useCancelConfirm(form: FormInstanceLike, onCancel: () => void) {
  const confirm = useConfirm();
  const pristineRef = useRef('');
  const markPristine = useCallback(() => {
    pristineRef.current = JSON.stringify(form.getFieldsValue(true));
  }, [form]);

  const handleCancel = useCallback(() => {
    if (JSON.stringify(form.getFieldsValue(true)) === pristineRef.current) {
      onCancel();
      return;
    }
    void confirm({
      title: '放弃未保存的修改？',
      description: '关闭后本次修改不会保留，重新打开会恢复为原值。',
      confirmText: '放弃修改',
      cancelText: '继续编辑',
      tone: 'danger',
    }).then((accepted) => {
      if (!accepted) return;
      form.resetFields();
      onCancel();
    });
  }, [confirm, form, onCancel]);

  return { handleCancel, markPristine };
}
