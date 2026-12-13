/** 旧书签与隐藏页的兼容路径；App 与静态路由测试共用。 */
export const LEGACY_REDIRECTS: Readonly<Record<string, string>> = {
  "/connector-topology": "/control-panel",
  "/control-plane": "/control-panel",
  "/dashboard": "/control-panel",
  "/remote-connector": "/kafka-connector",
};

/** 这些路径不依赖后端是否再次下发菜单，始终保留直接访问能力。 */
export const LEGACY_PAGE_COMPONENTS: Readonly<Record<string, string>> = {
  "/control-panel": "control-panel",
  "/kafka-broker": "kafka-broker",
  "/kafka-connect": "kafka-connect",
  "/source-connector": "source-connector",
  "/sink-connector": "sink-connector",
  "/dead-letter": "dead-letter",
  "/kafka-connector": "kafka-connector",
};

export const DEFAULT_HOME_PATH = "/control-panel";
