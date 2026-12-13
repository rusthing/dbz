import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";
import { PAGE_COMPONENTS, PAGE_PERMS } from "./registry";
import { DEFAULT_HOME_PATH, LEGACY_PAGE_COMPONENTS, LEGACY_REDIRECTS } from "@/routes";

const here = dirname(fileURLToPath(import.meta.url));
const dataDir = resolve(here, "../../../data");
const manifest = JSON.parse(readFileSync(resolve(dataDir, "page-components.json"), "utf8"));
const parseLines = (text: string) => text.split("\n").filter(Boolean).map((line) => JSON.parse(line));
const menus = parseLines(readFileSync(resolve(dataDir, "menu.jsonl"), "utf8"));
const routes = parseLines(readFileSync(resolve(dataDir, "route.jsonl"), "utf8"));

describe("dbz 页面注册与旧路由", () => {
  it("manifest 与 registry 完全一致", () => {
    expect(manifest.app).toBe("dbz");
    expect([...manifest.components].sort()).toEqual(Object.keys(PAGE_COMPONENTS).sort());
  });

  it("六个菜单 cp 全部登记，隐藏 kafka-connector 也保留", () => {
    for (const menu of menus) expect(PAGE_COMPONENTS[menu.cp], menu.cp).toBeDefined();
    expect(PAGE_COMPONENTS["kafka-connector"]).toBeDefined();
    expect(Object.keys(PAGE_COMPONENTS)).toHaveLength(7);
  });

  it("默认入口与旧地址重定向不丢失", () => {
    expect(DEFAULT_HOME_PATH).toBe("/control-panel");
    expect(LEGACY_PAGE_COMPONENTS["/control-panel"]).toBe("control-panel");
    expect(LEGACY_REDIRECTS).toMatchObject({
      "/connector-topology": "/control-panel",
      "/control-plane": "/control-panel",
      "/dashboard": "/control-panel",
      "/remote-connector": "/kafka-connector",
    });
  });

  it("每个页面都有真实 GET URN，且精确存在或可由资源根覆盖", () => {
    const keys = new Set(routes.map((route: { m: string; p: string }) => `${route.m}:${route.p}`));
    for (const [component, urn] of Object.entries(PAGE_PERMS)) {
      const path = urn.slice("GET:".length);
      const root = path.replace(/\/(?:search\/)?(?:page|page-ex|list|list-ex)$/, "");
      expect(keys.has(urn) || keys.has(`GET:${root}`), component).toBe(true);
    }
  });
});
