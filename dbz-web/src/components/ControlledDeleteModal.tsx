import { useEffect, useState, type ReactNode } from "react";
import { AuditPasswordField } from "@/components/ui/audit-password";
import { Button } from "@/components/ui/primitives";
import { Modal, useToast } from "@/components/ui/overlay";
import { sm3 } from "@/lib/sm3";
import { errorMessage } from "@/utils/format";

export interface ControlledDeleteTarget {
  title: string;
  description: ReactNode;
  confirmText?: string;
  /** 接收 SM3 摘要；后端 X-Audit-Pswd 只接受摘要。 */
  run: (auditPswd: string) => Promise<void>;
}

/**
 * 四个 CRUD 资源共用的审核删除弹窗。
 * 不在前端额外调用 verify-audit-password：dbz 删除接口自身会校验并写审计，
 * 预先再验一次会增加错误次数且没有安全收益。
 */
export function ControlledDeleteModal({
  target, running, error, onClose, onError,
}: {
  target: ControlledDeleteTarget | null;
  running: boolean;
  error: string | null;
  onClose: () => void;
  onError: (message: string | null) => void;
}) {
  const [password, setPassword] = useState("");
  useEffect(() => {
    if (target) { setPassword(""); onError(null); }
  }, [target]); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <Modal
      open={target !== null}
      onClose={() => { if (!running) onClose(); }}
      title={target?.title ?? "删除"}
      description={target?.description}
      dismissable={!running}
      footer={
        <>
          <Button variant="ghost" disabled={running} onClick={onClose}>取消</Button>
          <Button
            variant="danger" loading={running} disabled={!password}
            data-delete-confirm="true"
            onClick={() => { if (password) void target?.run(sm3(password)); }}
          >{target?.confirmText ?? "校验口令并删除"}</Button>
        </>
      }
    >
      <div className="flex flex-col gap-3">
        <AuditPasswordField
          value={password}
          onChange={(next) => { setPassword(next); onError(null); }}
          error={error ?? undefined}
          disabled={running}
          autoFocus
        />
        <p className="text-[11.5px] leading-relaxed text-muted">
          口令先在浏览器内做 SM3，摘要经 X-Audit-Pswd 交给 dbz，再由后端转交 adm 校验；未设置审核口令时使用登录口令。
        </p>
      </div>
    </Modal>
  );
}

/** 页面只需提供资源文案与真实删除请求。 */
export function useControlledDelete(onDeleted: () => void) {
  const toast = useToast();
  const [target, setTarget] = useState<ControlledDeleteTarget | null>(null);
  const [running, setRunning] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const open = (next: Omit<ControlledDeleteTarget, "run"> & {
    remove: (auditPswd: string) => Promise<unknown>;
  }) => {
    setError(null);
    setTarget({
      ...next,
      run: async (auditPswd) => {
        setRunning(true);
        setError(null);
        try {
          await next.remove(auditPswd);
          toast.success("删除成功，删除人与时间已写入审计");
          setTarget(null);
          onDeleted();
        } catch (reason) {
          setError(errorMessage(reason));
        } finally {
          setRunning(false);
        }
      },
    });
  };

  const close = () => { if (!running) setTarget(null); };
  const dialog = (
    <ControlledDeleteModal
      target={target}
      running={running}
      error={error}
      onClose={close}
      onError={setError}
    />
  );
  return { open, close, dialog };
}
