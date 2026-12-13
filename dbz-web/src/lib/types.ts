/** 跨页面通用认证/菜单类型；业务 DTO 仍保留在 api/types.ts。 */
export type { AuthSession } from "@/lib/auth-core";
export type { AdmMenuContract as AdmMenuVo } from "@/lib/adm-contract";

export interface PageResult<T> {
  list: T[];
  total: number | string;
  pageNum?: number;
  pageSize?: number;
}
