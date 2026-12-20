/**
 * # dbz 业务码 → 可操作提示
 *
 * 系统已经给了「哪个键重复 / 哪条外键不存在」这类细节，前端再补一句「接下来该怎么做」，
 * 避免运维只看到一句数据库错误。业务码映射是本端业务知识，公共库 `lib/format` 的
 * `errorMessage(error, codeHints)` 只提供注入入口，不内置任何端的业务码。
 */

import { errorMessage as baseErrorMessage } from '@/lib/format';

export const CODE_HINTS: Record<string, string> = {
  RTW00001: '名称已被占用，请换一个再保存',
  RTW00002: '关联的集群或上游连接器不存在，请刷新后重新选择',
  RTW00003: '仍有关联记录，请先处理关联记录再删除',
};

/** # 带本端业务码提示的错误文案 */
export function errorMessage(error: unknown): string {
  return baseErrorMessage(error, CODE_HINTS);
}
