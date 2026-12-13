import { describe, expect, it } from "vitest";
import { titleOfPath } from "./title";
import type { AdmMenuContract } from "@/lib/adm-contract";

const menus: AdmMenuContract[] = [
  { id: "1", appId: "dbz", treeCode: "001", code: "control-panel", name: "控制面板", path: "/control-panel", component: "control-panel", linkType: 1, keepAlive: false, visible: true, enabled: true },
  { id: "2", appId: "dbz", treeCode: "006", code: "dead-letter", name: "死信", path: "/dead-letter", component: "dead-letter", linkType: 1, keepAlive: false, visible: true, enabled: true },
];

describe("联邦窗口标题", () => {
  it("隐藏页与旧别名使用真实标题", () => {
    expect(titleOfPath("/kafka-connector", menus)).toBe("集群连接器");
    expect(titleOfPath("/control-panel", menus)).toBe("控制面板");
  });
  it("动态菜单按最长路径返回后端名称，未知页回退控制面板", () => {
    expect(titleOfPath("/dead-letter", menus)).toBe("死信");
    expect(titleOfPath("/unknown", menus)).toBe("控制面板");
  });
});
