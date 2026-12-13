/** 兼容出口：弹层统一走 kit Modal/Drawer，Portal 由入口绑定当前联邦根节点。 */
export { Modal, Drawer } from "@/components/legacy-ui";

export function FederatedOverlayRoot({ children }: { resolve?: () => HTMLElement | null; children: React.ReactNode }) {
  return <>{children}</>;
}
