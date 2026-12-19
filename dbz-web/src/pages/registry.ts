import type { ComponentType } from "react";
import ControlPanelPage from "./control-panel";
import KafkaBrokerPage from "./kafka-broker";
import KafkaConnectPage from "./kafka-connect";
import SourceConnectorPage from "./source-connector";
import SinkConnectorPage from "./sink-connector";
import KafkaConnectorPage from "./kafka-connector";
import DeadLetterPage from "./dead-letter";

/** 菜单 component、旧路由与 manifest 的唯一登记处。 */
export const PAGE_COMPONENTS: Record<string, ComponentType> = {
  "control-panel": ControlPanelPage,
  "kafka-broker": KafkaBrokerPage,
  "kafka-connect": KafkaConnectPage,
  "source-connector": SourceConnectorPage,
  "sink-connector": SinkConnectorPage,
  "kafka-connector": KafkaConnectorPage,
  "dead-letter": DeadLetterPage,
};

/** 均为 data/route.jsonl 中真实存在的 GET 查询 URN（根 URN 可覆盖 /page）。 */
export const PAGE_PERMS: Record<string, string> = {
  "control-panel": "GET:/dbz/control-plane/layout",
  "kafka-broker": "GET:/dbz/kafka-broker",
  "kafka-connect": "GET:/dbz/kafka-connect",
  "source-connector": "GET:/dbz/source-connector",
  "sink-connector": "GET:/dbz/sink-connector",
  "kafka-connector": "GET:/dbz/kafka-connector/list",
  "dead-letter": "GET:/dbz/dead-letter/page",
};

export const PAGE_PERM_EXCEPTIONS: Record<string, string> = {
};

export const PAGE_TITLES: Record<string, string> = {
  "control-panel": "控制面板",
  "kafka-broker": "Kafka 集群（broker）",
  "kafka-connect": "Kafka Connect 集群",
  "source-connector": "上游连接器",
  "sink-connector": "下游连接器",
  "kafka-connector": "集群连接器",
  "dead-letter": "死信与重试",
};

export function isRegisteredComponent(component?: string): boolean {
  return Boolean(component && PAGE_COMPONENTS[component]);
}
