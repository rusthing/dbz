import { afterEach, describe, expect, it, vi } from "vitest";
import { kafkaBrokerApi } from "./kafka-broker";
import { kafkaConnectApi } from "./kafka-connect";
import { sourceConnectorApi } from "./source-connector";
import { sinkConnectorApi } from "./sink-connector";
import { backupApi } from "./backup";

const success = (extra: unknown = null) => ({
  result: 1,
  msg: "ok",
  timestamp: Date.now(),
  extra,
});

afterEach(() => vi.unstubAllGlobals());

describe("受控删除与备份豁免", () => {
  it("四个 CRUD 删除把 SM3 摘要放在 X-Audit-Pswd，而不是 URL 或 body", async () => {
    const fetchMock = vi.fn().mockImplementation(async () => new Response(JSON.stringify(success()), { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);
    const auditPswd = "a".repeat(64);
    await kafkaBrokerApi.remove("401", auditPswd);
    await kafkaConnectApi.remove("101", auditPswd);
    await sourceConnectorApi.remove("201", auditPswd);
    await sinkConnectorApi.remove("301", auditPswd);

    expect(fetchMock).toHaveBeenCalledTimes(4);
    for (const [url, init] of fetchMock.mock.calls) {
      expect(init.method).toBe("DELETE");
      expect(url).not.toContain(auditPswd);
      expect(init.body).toBeUndefined();
      const headers = new Headers(init.headers);
      expect(headers.get("X-Audit-Pswd")).toBe(auditPswd);
    }
  });

  it("备份导出/恢复 API 不要求审核口令字段", async () => {
    const fetchMock = vi.fn().mockImplementation(async () => new Response(JSON.stringify(success({})), { status: 200 }));
    vi.stubGlobal("fetch", fetchMock);
    await backupApi.exportCluster("401");
    await backupApi.restore({ version: 1 } as never, "skip", true);
    for (const [, init] of fetchMock.mock.calls) {
      const headers = new Headers(init.headers);
      expect(headers.has("X-Audit-Pswd")).toBe(false);
      if (init.body) expect(String(init.body)).not.toContain("auditPswd");
    }
  });
});
