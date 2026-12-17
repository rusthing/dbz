import type { AdmMenuContract } from "@/lib/adm-contract";

/** 仅开发免登录且 adm 不可达时使用；生产严格依赖 /adm/auth/me。 */
export const BUILTIN_MENUS: AdmMenuContract[] = [
  ["001", "control-panel", "控制面板", "/control-panel", "layout-dashboard"],
  ["002", "kafka-broker", "Kafka 集群", "/kafka-broker", "database"],
  ["003", "kafka-connect", "Kafka Connect", "/kafka-connect", "boxes"],
  ["004", "source-connector", "上游连接器", "/source-connector", "import"],
  ["005", "sink-connector", "下游连接器", "/sink-connector", "export"],
  ["006", "dead-letter", "死信", "/dead-letter", "mail-warning"],
].map(([treeCode, code, name, path, icon]) => ({
  id: `builtin-${code}`,
  appId: "dbz",
  treeCode,
  code,
  name,
  path,
  component: code,
  linkType: 1,
  icon,
  keepAlive: false,
  visible: true,
  enabled: true,
}));

export const BUILTIN_PERM_URNS = [
  "GET:/dbz/control-plane/layout",
  "GET:/dbz/kafka-broker/page",
  "GET:/dbz/kafka-connect/page",
  "GET:/dbz/source-connector/page",
  "GET:/dbz/sink-connector/page",
  "GET:/dbz/dead-letter/page",
  "GET:/dbz/dead-letter/overview",
  "GET:/dbz/dead-letter/group/page",
  "GET:/dbz/dead-letter/runtime-faults",
  "POST:/dbz/dead-letter/retry",
  "POST:/dbz/dead-letter/discard",
  "POST:/dbz/dead-letter/mark-handled",
  "POST:/dbz/dead-letter/unmark-handled",
  "POST:/dbz/dead-letter/edit-payload",
  "POST:/dbz/dead-letter/sync",
  "DELETE:/dbz/dead-letter/purge",
  "GET:/dbz/kafka-connector/page",
];
