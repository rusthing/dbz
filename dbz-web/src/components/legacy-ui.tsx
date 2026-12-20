/**
 * dbz 历史导入路径的兼容出口。
 *
 * 实现只有一份：`@/components/ui/compat`（frontend-kit 受管，平台唯一 antd 形状适配层）。
 * 新代码直接使用 `@/components/ui/primitives|overlay|tabs|accordion`。
 */
export * from "@/components/ui/compat";
