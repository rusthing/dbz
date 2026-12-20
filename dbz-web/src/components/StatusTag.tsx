/**
 * # 状态标签（dbz 侧）
 *
 * 标签与悬停明细都由 kit 的 `ui/status-tag` 负责，这里只把 dbz 的字典
 * （`DicItem[]`：值 → 文案 → 颜色）接上去，端内不再自己维护一份实现。
 *
 * 传 `detail` 时鼠标移上去（键盘 Tab 也弹）弹出运行详情：状态是怎么得出的、
 * 失败原因是什么、什么时候检查的、在哪台集群上。列表里的状态是**检查任务的结论**，
 * 光看一个标签回答不了「为什么失败」，而原因其实都在手边（库里的 `run_msg`、
 * 远端集群返回的连接器 trace），悬停展示比让人去翻日志省事得多。
 */
import { StatusTag as KitStatusTag, type StatusDetail as KitStatusDetail } from '@/components/ui/status-tag';
import type { DicItem } from '../dic';
import { EMPTY_TEXT } from '../utils/format';

/** 悬停详情：一句话概括 + 明细行 + 失败原因 */
export type StatusDetail = KitStatusDetail;

interface StatusTagProps {
  /** 字典表 */
  dic: DicItem[];
  /** 系统返回的整数判别式 */
  value?: number | null;
  /** 悬停详情；不传则只是普通标签 */
  detail?: StatusDetail;
}

export default function StatusTag({ dic, value, detail }: StatusTagProps) {
  return <KitStatusTag items={dic} value={value} detail={detail} emptyText={EMPTY_TEXT} />;
}
