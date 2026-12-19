import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { afterEach, describe, expect, it, vi } from "vitest";
import { SpecTable, specColumnFilterParams, specFilterableColumns } from "./SpecTable";
import type { SpecColumn } from "./SpecTable";

afterEach(() => {
  vi.unstubAllGlobals();
});

type Row = { id: string; name: string; enabled: boolean; updateMs: string };

const columns: SpecColumn<Row>[] = [
  { title: "名称", dataIndex: "name", filter: true },
  { title: "启用", dataIndex: "enabled", filter: { type: "boolean" } },
  { title: "更新时间", dataIndex: "updateMs", filter: { type: "datetime", required: true } },
  { title: "操作", key: "action" },
];

describe("SpecTable 列筛选", () => {
  it("只把声明了 filter 的列映射成可筛列，字段名按 dataIndex 转 snake_case", () => {
    const list = specFilterableColumns(columns);
    expect(list.map((item) => item.key)).toEqual(["name", "enabled", "updateMs"]);
    expect(list.map((item) => item.column.sortKey)).toEqual(["name", "enabled", "update_ms"]);
    expect(list[0].column.label).toBe("名称");
  });

  it("sortFields 声明的后端字段名优先于 dataIndex 推断", () => {
    const list = specFilterableColumns(columns, { updateMs: "update_at_ms" });
    expect(list[2].column.sortKey).toBe("update_at_ms");
  });

  it("文本列走 ct + 忽略大小写，布尔列等值，时间列按区间", () => {
    expect(
      specColumnFilterParams(columns, { name: { kind: "text", text: "火焰" } }),
    ).toEqual({ "name-op": "ct", "name-ic": "true", "name-0": "火焰" });

    expect(
      specColumnFilterParams(columns, { enabled: { kind: "boolean", value: "false" } }),
    ).toEqual({ enabled: "false" });

    expect(
      specColumnFilterParams(columns, {
        updateMs: {
          kind: "date",
          range: { start: "2026-12-19 10:00", end: "2026-12-19 11:00" },
        },
      }),
    ).toMatchObject({ "update_ms-op": "bt" });
  });

  it("必填列不给空值条件，非必填列给 ey/ny", () => {
    const params = specColumnFilterParams(
      [{ title: "名称", dataIndex: "name", filter: { required: false } }],
      { name: { kind: "empty", mode: "blank" } },
    );
    expect(params).toEqual({ "name-op": "ey" });
  });

  it("未声明 onColumnFiltersChange 时不渲染漏斗，声明后每列一个", () => {
    const plain = renderToStaticMarkup(createElement(SpecTable<Row>, {
      pageKey: "spec-filter-off", rowKey: "id", dataSource: [], columns,
    }));
    expect(plain).not.toContain("按「名称」筛选");

    const withFilter = renderToStaticMarkup(createElement(SpecTable<Row>, {
      pageKey: "spec-filter-on", rowKey: "id", dataSource: [], columns,
      columnFilters: {}, onColumnFiltersChange: vi.fn(),
    }));
    expect(withFilter).toContain("按「名称」筛选");
    expect(withFilter).toContain("按「启用」筛选");
    expect(withFilter).not.toContain("按「操作」筛选");
  });

  it("有激活条件时在表头下方显示条件标签与清除全部", () => {
    const html = renderToStaticMarkup(createElement(SpecTable<Row>, {
      pageKey: "spec-filter-chips", rowKey: "id", dataSource: [], columns,
      columnFilters: { name: { kind: "text", text: "火焰" } },
      onColumnFiltersChange: vi.fn(),
    }));
    expect(html).toContain("名称包含「火焰」");
    expect(html).toContain("清除全部");
  });
});
