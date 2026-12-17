/*==============================================================*/
/* DBMS name:      PostgreSQL 9.x                               */
/* Created on:     2026/11/10 22:36:56                          */
/*==============================================================*/


/*==============================================================*/
/* Table: dbz_control_plane_edge_layout                         */
/*==============================================================*/
create table dbz_control_plane_edge_layout (
   id                   INT8                 not null,
   edge_id              VARCHAR(255)         not null,
   mid_y                FLOAT8               not null,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   start_dx             FLOAT8               not null default 0,
   end_dx               FLOAT8               not null default 0,
   constraint PK_DBZ_CONTROL_PLANE_EDGE_LAYO primary key (id),
   constraint AK_EDGE_ID_DBZ_CONTROL_PLANE_EDGE_LAYOUT unique (edge_id)
);

comment on table dbz_control_plane_edge_layout is
'控制面画布连线折点';

comment on column dbz_control_plane_edge_layout.id is
'ID';

comment on column dbz_control_plane_edge_layout.edge_id is
'连线 ID（由两端节点 key 拼成，如 own:broker:1:connect:2）';

comment on column dbz_control_plane_edge_layout.mid_y is
'正交走线中间水平段的世界坐标 Y；拖动折点只改这一个值';

comment on column dbz_control_plane_edge_layout.creater_id is
'创建者ID';

comment on column dbz_control_plane_edge_layout.create_ms is
'创建时间戳';

comment on column dbz_control_plane_edge_layout.updater_id is
'更新者ID';

comment on column dbz_control_plane_edge_layout.update_ms is
'更新时间戳';

comment on column dbz_control_plane_edge_layout.start_dx is
'上游连接点相对卡片中心的横向偏移，0 表示默认位置';

comment on column dbz_control_plane_edge_layout.end_dx is
'下游连接点相对卡片中心的横向偏移，0 表示默认位置';

/*==============================================================*/
/* Index: dbz_control_plane_edge_layout_P                       */
/*==============================================================*/
create unique index dbz_control_plane_edge_layout_P on dbz_control_plane_edge_layout (
id
);

/*==============================================================*/
/* Table: dbz_control_plane_layout                              */
/*==============================================================*/
create table dbz_control_plane_layout (
   id                   INT8                 not null,
   node_type            INT2                 not null,
   node_id              INT8                 not null,
   x                    FLOAT8               not null,
   y                    FLOAT8               not null,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   constraint PK_DBZ_CONTROL_PLANE_LAYOUT primary key (id),
   constraint AK_NODE_AND_TYPE_DBZ_CONTROL_PLANE_LAYOUT unique (node_type, node_id)
);

comment on table dbz_control_plane_layout is
'控制面画布节点位置';

comment on column dbz_control_plane_layout.id is
'ID';

comment on column dbz_control_plane_layout.node_type is
'节点类型
@enum ControlPlaneNodeType default=Broker
  1=Broker   Kafka 集群
  2=Connect  Kafka Connect
  3=Source   上游连接器
  4=Sink     下游连接器';

comment on column dbz_control_plane_layout.node_id is
'对应业务表的记录 ID';

comment on column dbz_control_plane_layout.x is
'画布世界坐标 X';

comment on column dbz_control_plane_layout.y is
'画布世界坐标 Y';

comment on column dbz_control_plane_layout.creater_id is
'创建者ID';

comment on column dbz_control_plane_layout.create_ms is
'创建时间戳';

comment on column dbz_control_plane_layout.updater_id is
'更新者ID';

comment on column dbz_control_plane_layout.update_ms is
'更新时间戳';

/*==============================================================*/
/* Index: dbz_control_plane_layout_PK                           */
/*==============================================================*/
create unique index dbz_control_plane_layout_PK on dbz_control_plane_layout (
id
);

/*==============================================================*/
/* Table: dbz_dead_letter                                       */
/*==============================================================*/
create table dbz_dead_letter (
   id                   INT8                 not null,
   connector_type       INT2                 not null,
   connector_id         INT8                 not null,
   connector_name       VARCHAR(255)         not null default '',
   topic                VARCHAR(255)         not null,
   record_key           VARCHAR(512)         not null default '',
   payload              JSONB                not null,
   failure_category     INT2                 not null,
   failure_detail       TEXT                 not null default '',
   retry_count          INT4                 not null default 0,
   first_seen_ms        INT8                 not null,
   last_seen_ms         INT8                 not null,
   status               INT2                 not null default 0,
   handled_by           INT8                 null,
   handled_ms           INT8                 null,
   remark               VARCHAR(500)         null,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   failure_subtype      INT2                 not null default 0,
   pending_payload      JSONB                null,
   payload_edited_by    INT8                 null,
   payload_edited_ms    INT8                 null,
   last_retry_success   BOOL                 null,
   last_retry_ms        INT8                 null,
   last_retry_message   TEXT                 null,
   last_attempt_no      INT4                 not null default 0,
   reason               TEXT                 not null default '',
   partition            INT4                 not null,
   "offset"             INT8                 not null,
   group_id             INT8                 null,
   error_code           VARCHAR(100)         not null default 'legacy',
   error_family         VARCHAR(50)          not null default 'legacy',
   stage                VARCHAR(32)          not null default 'legacy',
   normalized_reason    TEXT                 not null default 'legacy',
   exception_class      TEXT                 null,
   exception_message    TEXT                 null,
   dlq_topic            VARCHAR(255)         null,
   dlq_partition        INT4                 null,
   dlq_offset           INT8                 null,
   evidence_complete    BOOL                 not null default false,
   payload_truncated    BOOL                 null,
   stacktrace_truncated BOOL                 null,
   constraint PK_DBZ_DEAD_LETTER primary key (id)
);

comment on table dbz_dead_letter is
'死信记录（Kafka Connect DLQ 镜像 + 人工处置）；事实来源是 DLQ topic，本表只做页面索引与人工结论';

comment on column dbz_dead_letter.id is
'ID';

comment on column dbz_dead_letter.connector_type is
'连接器类型；Connect 的 DLQ 只适用于 sink，故恒为 2
@enum DeadLetterConnectorType default=Sink
  1=Source  上游连接器（历史取值，不再产生死信）
  2=Sink    下游连接器';

comment on column dbz_dead_letter.connector_id is
'下游连接器记录 ID（由 DLQ 上下文头里的连接器名反查，未知为 0）；与 connector_name/topic/partition/offset 组成幂等键';

comment on column dbz_dead_letter.connector_name is
'产生该死信的连接器名（DLQ 上下文头原值，反查不到记录时也保留）；与 connector_id/topic/partition/offset 组成幂等键';

comment on column dbz_dead_letter.topic is
'原始消息所在的源 topic（来自 __connect.errors.topic）；与 connector_name/connector_id/partition/offset 组成幂等键';

comment on column dbz_dead_letter.record_key is
'原始消息的 key（来自 DLQ 记录 key，无 key 时空串）';

comment on column dbz_dead_letter.payload is
'DLQ 记录的原始报文（JSONB）；非 JSON 文本包成 {"__raw_utf8": ...} 保留';

comment on column dbz_dead_letter.failure_category is
'异常分类，由 DLQ 记录头里的异常类名推导，只用于页面展示，不参与重试决策
@enum DeadLetterFailureCategory default=Deterministic
  1=Deterministic  数据/格式/配置类异常（DataException、序列化失败等）
  2=Transient      投递类异常（RetriableException、超时、IO、HTTP 错误）
  3=Unknown        其它无法归类的异常';

comment on column dbz_dead_letter.failure_detail is
'DLQ 上下文原文：异常类名、消息、堆栈与 DLQ 坐标，原样保存不截断';

comment on column dbz_dead_letter.retry_count is
'保留列：Connect 的重试次数不写进 DLQ，故恒为 0';

comment on column dbz_dead_letter.first_seen_ms is
'Kafka 记录时间戳（毫秒）';

comment on column dbz_dead_letter.last_seen_ms is
'Kafka 记录时间戳（毫秒），与 first_seen_ms 相同';

comment on column dbz_dead_letter.status is
'处理状态
@enum DeadLetterStatus default=Pending
  0=Pending        待处理
  1=Retried        已重投（报文写回源 topic）
  2=Discarded      已废弃
  3=ManualHandled  已人工处理';

comment on column dbz_dead_letter.handled_by is
'处理人 ID';

comment on column dbz_dead_letter.handled_ms is
'处理时间戳（毫秒）';

comment on column dbz_dead_letter.remark is
'备注';

comment on column dbz_dead_letter.creater_id is
'创建者ID';

comment on column dbz_dead_letter.create_ms is
'创建时间戳';

comment on column dbz_dead_letter.updater_id is
'更新者ID';

comment on column dbz_dead_letter.update_ms is
'更新时间戳';

comment on column dbz_dead_letter.failure_subtype is
'异常细分子类，由 DLQ 异常消息推导
@enum DeadLetterFailureSubtype default=Other
  0=Other            未细分
  1=FieldValidation  字段不合规，允许修改报文后重投';

comment on column dbz_dead_letter.pending_payload is
'修改后的待投报文（JSONB）；原始报文 payload 永不覆盖，为空表示没有修改过';

comment on column dbz_dead_letter.payload_edited_by is
'待投报文的最后编辑人 ID';

comment on column dbz_dead_letter.payload_edited_ms is
'待投报文的最后编辑时间戳（毫秒）';

comment on column dbz_dead_letter.last_retry_success is
'最近一次人工重投是否成功；为空表示还没有人工重投过';

comment on column dbz_dead_letter.last_retry_ms is
'最近一次人工重投的时间戳（毫秒）';

comment on column dbz_dead_letter.last_retry_message is
'最近一次人工重投的结果说明（写回源 topic 的结果）';

comment on column dbz_dead_letter.last_attempt_no is
'已分配的最大重投尝试序号；独立于可清理的 retry 行，删除历史后也不复用，允许历史插入失败留下序号空洞';

comment on column dbz_dead_letter.reason is
'给人看的一句失败原因，由后端按异常分类统一生成；原始技术内容在 failure_detail';

comment on column dbz_dead_letter.partition is
'原始消息所在分区（来自 __connect.errors.partition）；与 connector_name/connector_id/topic/offset 组成幂等键';

comment on column dbz_dead_letter."offset" is
'原始消息 offset（来自 __connect.errors.offset）；与 connector_name/connector_id/topic/partition 组成幂等键';

/*==============================================================*/
/* Index: dbz_dead_letter_PK                                    */
/*==============================================================*/
create unique index dbz_dead_letter_PK on dbz_dead_letter (
id
);

/*==============================================================*/
/* Index: ux_dbz_dead_letter_key                                */
/*==============================================================*/
create unique index ux_dbz_dead_letter_key on dbz_dead_letter (
connector_name,
connector_id,
topic,
partition,
"offset"
);

/*==============================================================*/
/* Table: dbz_dead_letter_tombstone                             */
/*==============================================================*/
create table dbz_dead_letter_tombstone (
   id                   INT8                 not null,
   connector_type       INT2                 not null default 2,
   connector_id         INT8                 not null default 0,
   connector_name       VARCHAR(255)         not null default '',
   topic                VARCHAR(255)         not null,
   partition            INT4                 not null,
   "offset"             INT8                 not null,
   purged_by            INT8                 null,
   purged_ms            INT8                 not null,
   remark               VARCHAR(500)         null,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   constraint PK_DBZ_DEAD_LETTER_TOMBSTONE primary key (id)
);

comment on table dbz_dead_letter_tombstone is
'死信清理墓碑：按条件清理死信时先记下被删记录的坐标，同步时命中即跳过。Kafka 里的报文不能按条件删，这张表让「已清理」在重启重扫后依然成立；随死信保留期一起过期';

comment on column dbz_dead_letter_tombstone.id is
'主键 ID';

comment on column dbz_dead_letter_tombstone.connector_type is
'连接器类型；Connect 的 DLQ 只适用于 sink，故恒为 2（与死信索引同义）';

comment on column dbz_dead_letter_tombstone.connector_id is
'下游连接器记录 ID（由连接器名反查，查不到记 0）；与 connector_name/topic/partition/offset 组成墓碑唯一键';

comment on column dbz_dead_letter_tombstone.connector_name is
'产生该死信的连接器名（DLQ 上下文头原值）；与 connector_id 一起区分同源 topic 的多条连接器';

comment on column dbz_dead_letter_tombstone.topic is
'原始消息所在的源 topic；墓碑唯一键之一';

comment on column dbz_dead_letter_tombstone.partition is
'原始消息所在分区；墓碑唯一键之一';

comment on column dbz_dead_letter_tombstone."offset" is
'原始消息 offset；墓碑唯一键之一';

comment on column dbz_dead_letter_tombstone.purged_by is
'执行清理的操作人 ID；定时保留清理写入 0';

comment on column dbz_dead_letter_tombstone.purged_ms is
'清理时间戳（毫秒）；墓碑按它随死信保留期一起过期';

comment on column dbz_dead_letter_tombstone.remark is
'清理备注（为什么清掉这批记录）';

comment on column dbz_dead_letter_tombstone.creater_id is
'创建者ID';

comment on column dbz_dead_letter_tombstone.create_ms is
'创建时间戳';

comment on column dbz_dead_letter_tombstone.updater_id is
'更新者ID';

comment on column dbz_dead_letter_tombstone.update_ms is
'更新时间戳';

/*==============================================================*/
/* Index: dbz_dead_letter_tombstone_PK                          */
/*==============================================================*/
create unique index dbz_dead_letter_tombstone_PK on dbz_dead_letter_tombstone (
id
);

/*==============================================================*/
/* Index: ux_dbz_dead_letter_tombstone_key                      */
/*==============================================================*/
create unique index ux_dbz_dead_letter_tombstone_key on dbz_dead_letter_tombstone (
connector_name,
connector_id,
topic,
partition,
"offset"
);

/*==============================================================*/
/* Table: dbz_delete_audit                                      */
/*==============================================================*/
create table dbz_delete_audit (
   id                   INT8                 not null,
   node_type            VARCHAR(32)          not null,
   node_id              INT8                 not null,
   node_name            VARCHAR(255)         not null,
   operator_id          INT8                 not null,
   delete_ms            INT8                 not null,
   constraint PK_DBZ_DELETE_AUDIT primary key (id)
);

comment on table dbz_delete_audit is
'控制面删除审计';

comment on column dbz_delete_audit.id is
'ID';

comment on column dbz_delete_audit.node_type is
'节点类型：broker / connect / source / sink';

comment on column dbz_delete_audit.node_id is
'节点记录 ID';

comment on column dbz_delete_audit.node_name is
'删除前的节点名称';

comment on column dbz_delete_audit.operator_id is
'删除人（当前登录用户）';

comment on column dbz_delete_audit.delete_ms is
'删除时间戳（毫秒）';

/*==============================================================*/
/* Index: dbz_delete_audit_PK                                   */
/*==============================================================*/
create unique index dbz_delete_audit_PK on dbz_delete_audit (
id
);

/*==============================================================*/
/* Table: dbz_kafka_broker                                      */
/*==============================================================*/
create table dbz_kafka_broker (
   id                   INT8                 not null,
   name                 VARCHAR(50)          not null,
   bootstrap_servers    VARCHAR(500)         not null,
   security_protocol    INT2                 not null default 0,
   sasl_mechanism       INT2                 not null default 0,
   sasl_username        VARCHAR(100)         null,
   sasl_password        VARCHAR(200)         null,
   run_status           INT2                 not null default 0,
   run_msg              VARCHAR(500)         null,
   remark               VARCHAR(50)          null,
   enabled              BOOL                 not null default true,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   constraint PK_DBZ_KAFKA_BROKER primary key (id),
   constraint AK_NAME_DBZ_KAFKA_BROKER unique (name),
   constraint AK_BOOTSTRAP_SERVERS_DBZ_KAFKA_BROKER unique (bootstrap_servers)
);

comment on table dbz_kafka_broker is
'Kafka Broker';

comment on column dbz_kafka_broker.id is
'ID';

comment on column dbz_kafka_broker.name is
'名称
@len 1..=50';

comment on column dbz_kafka_broker.bootstrap_servers is
'Broker 地址(host:port，多个用逗号分隔)
@len 1..=500';

comment on column dbz_kafka_broker.security_protocol is
'安全协议
@enum KafkaSecurityProtocol default=Plaintext
  0=Plaintext      明文
  1=SaslPlaintext  SASL 明文（用户名/密码认证）';

comment on column dbz_kafka_broker.sasl_mechanism is
'SASL 机制
@enum KafkaSaslMechanism default=None
  0=None         不使用（安全协议为明文时）
  1=Plain        SASL/PLAIN
  2=ScramSha256  SCRAM-SHA-256
  3=ScramSha512  SCRAM-SHA-512';

comment on column dbz_kafka_broker.sasl_username is
'认证用户名
@len 0..=100';

comment on column dbz_kafka_broker.sasl_password is
'认证密码(明文存储，读写窗口只对运维开放)
@len 0..=200
@secret';

comment on column dbz_kafka_broker.run_status is
'状态
@enum KafkaBrokerStatus default=None
  0=None           无状态（刚添加记录，或刚改过地址/认证/重新启用，等待下一轮检查）
  1=Normal         正常
  2=Disabled       已禁用
  3=ConnectFailed  连接失败';

comment on column dbz_kafka_broker.run_msg is
'检查结论（最近一次检查的失败原因，成功时为空）
@len 0..=500';

comment on column dbz_kafka_broker.remark is
'备注
@len 0..=50';

comment on column dbz_kafka_broker.enabled is
'启用';

comment on column dbz_kafka_broker.creater_id is
'创建者ID';

comment on column dbz_kafka_broker.create_ms is
'创建时间戳';

comment on column dbz_kafka_broker.updater_id is
'更新者ID';

comment on column dbz_kafka_broker.update_ms is
'更新时间戳';

/*==============================================================*/
/* Index: dbz_kafka_broker_PK                                   */
/*==============================================================*/
create unique index dbz_kafka_broker_PK on dbz_kafka_broker (
id
);

/*==============================================================*/
/* Table: dbz_kafka_connect                                     */
/*==============================================================*/
create table dbz_kafka_connect (
   id                   INT8                 not null,
   kafka_broker_id      INT8                 not null,
   name                 VARCHAR(50)          not null,
   url                  VARCHAR(100)         not null,
   run_status           INT2                 not null default 0,
   run_msg              VARCHAR(500)         null,
   remark               VARCHAR(50)          null,
   enabled              BOOL                 not null default true,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   constraint PK_DBZ_KAFKA_CONNECT primary key (id),
   constraint AK_NAME_DBZ_KAFKA_CONNECT unique (name),
   constraint AK_URL_DBZ_KAFKA_CONNECT unique (url)
);

comment on table dbz_kafka_connect is
'Kafka Connect';

comment on column dbz_kafka_connect.id is
'ID';

comment on column dbz_kafka_connect.kafka_broker_id is
'Kafka Broker ID';

comment on column dbz_kafka_connect.name is
'名称
@len 1..=50';

comment on column dbz_kafka_connect.url is
'地址
@len 1..=100';

comment on column dbz_kafka_connect.run_status is
'状态
@enum KafkaConnectStatus default=None
  0=None           无状态（刚添加记录，或刚改过地址/重新启用，等待下一轮检查）
  1=Normal         正常
  2=Disabled       已禁用
  3=ConnectFailed  连接失败';

comment on column dbz_kafka_connect.run_msg is
'检查结论（最近一次检查的失败原因，成功时为空）
@len 0..=500';

comment on column dbz_kafka_connect.remark is
'备注
@len 0..=50';

comment on column dbz_kafka_connect.enabled is
'启用';

comment on column dbz_kafka_connect.creater_id is
'创建者ID';

comment on column dbz_kafka_connect.create_ms is
'创建时间戳';

comment on column dbz_kafka_connect.updater_id is
'更新者ID';

comment on column dbz_kafka_connect.update_ms is
'更新时间戳';

/*==============================================================*/
/* Index: dbz_kafka_connect_PK                                  */
/*==============================================================*/
create unique index dbz_kafka_connect_PK on dbz_kafka_connect (
id
);

/*==============================================================*/
/* Index: Relationship_4_FK                                     */
/*==============================================================*/
create  index Relationship_4_FK on dbz_kafka_connect (
kafka_broker_id
);

/*==============================================================*/
/* Table: dbz_sink_connector                                    */
/*==============================================================*/
create table dbz_sink_connector (
   id                   INT8                 not null,
   kafka_connect_id     INT8                 not null,
   source_connector_id  INT8                 not null,
   name                 VARCHAR(50)          not null,
   connector_name       VARCHAR(50)          not null,
   connector_config     TEXT                 not null,
   run_status           INT2                 not null default 0,
   run_msg              VARCHAR(500)         null,
   remark               VARCHAR(50)          null,
   enabled              BOOL                 not null default true,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   inconsistent         BOOL                 not null default false,
   inconsistent_detail  TEXT                 null,
   constraint PK_DBZ_SINK_CONNECTOR primary key (id),
   constraint AK_NAME_DBZ_SINK_CONNECTOR unique (name),
   constraint AK_CONNECTOR_NAME_DBZ_SINK_CONNECTOR unique (connector_name)
);

comment on table dbz_sink_connector is
'下游连接器';

comment on column dbz_sink_connector.id is
'ID';

comment on column dbz_sink_connector.kafka_connect_id is
'Kafka Connect ID';

comment on column dbz_sink_connector.source_connector_id is
'上游连接器ID';

comment on column dbz_sink_connector.name is
'名称
@len 1..=50';

comment on column dbz_sink_connector.connector_name is
'连接器名称
@len 1..=50';

comment on column dbz_sink_connector.connector_config is
'连接器配置(JSON)
@len 1..';

comment on column dbz_sink_connector.run_status is
'连接器统一状态
@enum ConnectorRunStatus default=Unknown
  0=Unknown       未知
  1=Running       运行中
  2=Disabled      已停用
  3=Failed        失败
  4=NotDeployed   仅纳管未部署
  5=Unreachable   不可达（Connect 连不上，保留最后已知状态）
  6=Stopped       已停止（PAUSED / STOPPED）';

comment on column dbz_sink_connector.run_msg is
'检查结论（最近一次检查的失败原因，成功时为空）
@len 0..=500';

comment on column dbz_sink_connector.remark is
'备注
@len 0..=50';

comment on column dbz_sink_connector.enabled is
'启用';

comment on column dbz_sink_connector.creater_id is
'创建者ID';

comment on column dbz_sink_connector.create_ms is
'创建时间戳';

comment on column dbz_sink_connector.updater_id is
'更新者ID';

comment on column dbz_sink_connector.update_ms is
'更新时间戳';

comment on column dbz_sink_connector.inconsistent is
'检测不一致标记：库内配置与 Connect 实际配置不一致，或远端已不存在';

comment on column dbz_sink_connector.inconsistent_detail is
'检测不一致时的对比快照（脱敏 JSON）：库内/远端逐项配置、差异标记与检测时间；一致时为 NULL';

/*==============================================================*/
/* Index: dbz_sink_connector_PK                                 */
/*==============================================================*/
create unique index dbz_sink_connector_PK on dbz_sink_connector (
id
);

/*==============================================================*/
/* Index: Relationship_1_FK                                     */
/*==============================================================*/
create  index Relationship_1_FK on dbz_sink_connector (
source_connector_id
);

/*==============================================================*/
/* Index: Relationship_3_FK                                     */
/*==============================================================*/
create  index Relationship_3_FK on dbz_sink_connector (
kafka_connect_id
);

/*==============================================================*/
/* Table: dbz_source_connector                                  */
/*==============================================================*/
create table dbz_source_connector (
   id                   INT8                 not null,
   kafka_connect_id     INT8                 not null,
   name                 VARCHAR(50)          not null,
   connector_name       VARCHAR(50)          not null,
   connector_config     TEXT                 not null,
   run_status           INT2                 not null default 0,
   run_msg              VARCHAR(500)         null,
   remark               VARCHAR(50)          null,
   enabled              BOOL                 not null default true,
   creater_id           INT8                 not null,
   create_ms            INT8                 not null,
   updater_id           INT8                 not null,
   update_ms            INT8                 not null,
   inconsistent         BOOL                 not null default false,
   inconsistent_detail  TEXT                 null,
   constraint PK_DBZ_SOURCE_CONNECTOR primary key (id),
   constraint AK_NAME_DBZ_SOURCE_CONNECTOR unique (name),
   constraint AK_CONNECTOR_NAME_DBZ_SOURCE_CONNECTOR unique (connector_name)
);

comment on table dbz_source_connector is
'上游连接器';

comment on column dbz_source_connector.id is
'ID';

comment on column dbz_source_connector.kafka_connect_id is
'Kafka Connect ID';

comment on column dbz_source_connector.name is
'名称
@len 1..=50';

comment on column dbz_source_connector.connector_name is
'连接器名称
@len 1..=50';

comment on column dbz_source_connector.connector_config is
'连接器配置(JSON)
@len 1..';

comment on column dbz_source_connector.run_status is
'连接器统一状态
@enum ConnectorRunStatus default=Unknown
  0=Unknown       未知
  1=Running       运行中
  2=Disabled      已停用
  3=Failed        失败
  4=NotDeployed   仅纳管未部署
  5=Unreachable   不可达（Connect 连不上，保留最后已知状态）
  6=Stopped       已停止（PAUSED / STOPPED）';

comment on column dbz_source_connector.run_msg is
'检查结论（最近一次检查的失败原因，成功时为空）
@len 0..=500';

comment on column dbz_source_connector.remark is
'备注
@len 0..=50';

comment on column dbz_source_connector.enabled is
'启用';

comment on column dbz_source_connector.creater_id is
'创建者ID';

comment on column dbz_source_connector.create_ms is
'创建时间戳';

comment on column dbz_source_connector.updater_id is
'更新者ID';

comment on column dbz_source_connector.update_ms is
'更新时间戳';

comment on column dbz_source_connector.inconsistent is
'检测不一致标记：库内配置与 Connect 实际配置不一致，或远端已不存在';

comment on column dbz_source_connector.inconsistent_detail is
'检测不一致时的对比快照（脱敏 JSON）：库内/远端逐项配置、差异标记与检测时间；一致时为 NULL';

/*==============================================================*/
/* Index: dbz_source_connector_PK                               */
/*==============================================================*/
create unique index dbz_source_connector_PK on dbz_source_connector (
id
);

/*==============================================================*/
/* Index: Relationship_2_FK                                     */
/*==============================================================*/
create  index Relationship_2_FK on dbz_source_connector (
kafka_connect_id
);

alter table dbz_kafka_connect
   add constraint fk_kafka_broker_id__from__dbz_kafka_broker foreign key (kafka_broker_id)
      references dbz_kafka_broker (id)
      on delete restrict on update restrict;

alter table dbz_sink_connector
   add constraint fk_source_connector_id__from__dbz_source_connector foreign key (source_connector_id)
      references dbz_source_connector (id)
      on delete restrict on update restrict;

alter table dbz_sink_connector
   add constraint fk_kafka_connect_id__from__dbz_kafka_connect foreign key (kafka_connect_id)
      references dbz_kafka_connect (id)
      on delete restrict on update restrict;

alter table dbz_source_connector
   add constraint fk_kafka_connect_id__from__dbz_kafka_connect foreign key (kafka_connect_id)
      references dbz_kafka_connect (id)
      on delete restrict on update restrict;


/*==============================================================*/
/* dbz error analysis: groups and immutable retry attempts      */
/*==============================================================*/

CREATE TABLE IF NOT EXISTS dbz_dead_letter_group (
   id                   INT8                 NOT NULL,
   fingerprint          VARCHAR(32)          NOT NULL,
   connector_id         INT8                 NOT NULL DEFAULT 0,
   connector_name       VARCHAR(255)         NOT NULL DEFAULT '',
   topic                VARCHAR(255)         NOT NULL,
   stage                VARCHAR(32)          NOT NULL DEFAULT 'sink_write',
   error_code           VARCHAR(100)         NOT NULL DEFAULT 'unknown',
   error_family         VARCHAR(50)          NOT NULL DEFAULT 'unknown',
   normalized_reason    TEXT                 NOT NULL DEFAULT '',
   exception_class      TEXT                 NULL,
   exception_message    TEXT                 NULL,
   reason               TEXT                 NOT NULL DEFAULT '',
   first_seen_ms        INT8                 NOT NULL,
   last_seen_ms         INT8                 NOT NULL,
   event_count          INT8                 NOT NULL DEFAULT 1,
   record_count         INT8                 NOT NULL DEFAULT 1,
   retry_count          INT8                 NOT NULL DEFAULT 0,
   pending_count        INT8                 NOT NULL DEFAULT 0,
   retried_count        INT8                 NOT NULL DEFAULT 0,
   discarded_count      INT8                 NOT NULL DEFAULT 0,
   manual_handled_count INT8                 NOT NULL DEFAULT 0,
   last_retry_ms        INT8                 NULL,
   last_retry_success   BOOL                 NULL,
   last_retry_message   TEXT                 NULL,
   recovery_state       VARCHAR(32)          NOT NULL DEFAULT 'unverifiable',
   evidence_complete    BOOL                 NOT NULL DEFAULT false,
   creater_id           INT8                 NOT NULL DEFAULT 0,
   create_ms            INT8                 NOT NULL,
   updater_id           INT8                 NOT NULL DEFAULT 0,
   update_ms            INT8                 NOT NULL,
   CONSTRAINT PK_DBZ_DEAD_LETTER_GROUP PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS dbz_dead_letter_retry (
   id                   INT8                 NOT NULL,
   dead_letter_id       INT8                 NOT NULL,
   group_id             INT8                 NULL,
   attempt_no           INT4                 NOT NULL,
   operator_id          INT8                 NOT NULL,
   payload_mode         VARCHAR(16)          NOT NULL,
   payload              JSONB                NOT NULL,
   target_topic         VARCHAR(255)         NOT NULL DEFAULT '',
   target_partition     INT4                 NULL,
   success              BOOL                 NOT NULL,
   result_message       TEXT                 NOT NULL DEFAULT '',
   creater_id           INT8                 NOT NULL,
   create_ms            INT8                 NOT NULL,
   updater_id           INT8                 NOT NULL,
   update_ms            INT8                 NOT NULL,
   CONSTRAINT PK_DBZ_DEAD_LETTER_RETRY PRIMARY KEY (id)
);

COMMENT ON TABLE dbz_dead_letter_group IS '死信问题聚合；按连接器/topic/阶段/错误码/错误族/归一化原因稳定归并，弱引用不建外键';

COMMENT ON COLUMN dbz_dead_letter_group.id IS '问题组 ID';

COMMENT ON COLUMN dbz_dead_letter_group.fingerprint IS '稳定归并指纹：长度前缀 canonical 文本的 MD5（32 位小写十六进制）';

COMMENT ON COLUMN dbz_dead_letter_group.connector_id IS '下游连接器记录 ID；未归属为 0';

COMMENT ON COLUMN dbz_dead_letter_group.connector_name IS '产生死信的连接器名';

COMMENT ON COLUMN dbz_dead_letter_group.topic IS '原始源 topic';

COMMENT ON COLUMN dbz_dead_letter_group.stage IS '失败阶段；DLQ 新记录为 sink_write，历史无法确认时为 legacy';

COMMENT ON COLUMN dbz_dead_letter_group.error_code IS '稳定错误码；历史回填为 legacy';

COMMENT ON COLUMN dbz_dead_letter_group.error_family IS '错误族：transport_timeout/data_format/field_validation/constraint_violation/serialization/connection_config/downstream_business/unknown/legacy';

COMMENT ON COLUMN dbz_dead_letter_group.normalized_reason IS '去除独立数字、UUID、长 hex、SQL 字面量和坐标后的归并原因；原始消息独立保存';

COMMENT ON COLUMN dbz_dead_letter_group.exception_class IS '最近一条死信的异常类名；缺失为空';

COMMENT ON COLUMN dbz_dead_letter_group.exception_message IS '最近一条死信的异常消息原文；缺失为空';

COMMENT ON COLUMN dbz_dead_letter_group.reason IS '给人看的错误摘要/处置建议，不替代异常原文';

COMMENT ON COLUMN dbz_dead_letter_group.first_seen_ms IS '组内死信首次发生时间（毫秒）';

COMMENT ON COLUMN dbz_dead_letter_group.last_seen_ms IS '组内死信最近发生时间（毫秒）';

COMMENT ON COLUMN dbz_dead_letter_group.event_count IS 'DLQ 失败事件数；每条死信事实计一次，不等同不同数据实例数';

COMMENT ON COLUMN dbz_dead_letter_group.record_count IS '不同数据实例数：优先非空 record_key，否则使用连接器/源 topic/分区/offset';

COMMENT ON COLUMN dbz_dead_letter_group.retry_count IS '不可变人工重投尝试总数，包含成功与失败';

COMMENT ON COLUMN dbz_dead_letter_group.pending_count IS '待处理死信记录数';

COMMENT ON COLUMN dbz_dead_letter_group.retried_count IS '已写回源 topic、等待再次处理的记录数；不代表下游已恢复';

COMMENT ON COLUMN dbz_dead_letter_group.discarded_count IS '已废弃记录数';

COMMENT ON COLUMN dbz_dead_letter_group.manual_handled_count IS '已人工处理记录数';

COMMENT ON COLUMN dbz_dead_letter_group.last_retry_ms IS '最近一次重投尝试时间；无尝试为空';

COMMENT ON COLUMN dbz_dead_letter_group.last_retry_success IS '最近一次重投是否成功写回；不代表业务恢复';

COMMENT ON COLUMN dbz_dead_letter_group.last_retry_message IS '最近一次重投结果消息';

COMMENT ON COLUMN dbz_dead_letter_group.recovery_state IS '恢复判定：dbz 无下游成功回执，固定 unverifiable；不得由重投成功推断 recovered';

COMMENT ON COLUMN dbz_dead_letter_group.evidence_complete IS '组内全部死信证据完整时为 true；历史回填为 false';

COMMENT ON COLUMN dbz_dead_letter_group.creater_id IS '创建者 ID；迁移回填为 0';

COMMENT ON COLUMN dbz_dead_letter_group.create_ms IS '创建时间戳（毫秒）';

COMMENT ON COLUMN dbz_dead_letter_group.updater_id IS '更新者 ID；系统聚合为 0';

COMMENT ON COLUMN dbz_dead_letter_group.update_ms IS '更新时间戳（毫秒）';

COMMENT ON TABLE dbz_dead_letter_retry IS '不可变人工重投尝试历史；每次实际写回尝试一行，不覆盖旧记录，弱引用不建外键';

COMMENT ON COLUMN dbz_dead_letter_retry.id IS '尝试记录 ID';

COMMENT ON COLUMN dbz_dead_letter_retry.dead_letter_id IS '死信记录 ID；弱引用 dbz_dead_letter.id';

COMMENT ON COLUMN dbz_dead_letter_retry.group_id IS '尝试时的问题组 ID；无法归组时为空';

COMMENT ON COLUMN dbz_dead_letter_retry.attempt_no IS '同一死信内从 1 递增的尝试序号，与 dead_letter_id 组成唯一键';

COMMENT ON COLUMN dbz_dead_letter_retry.operator_id IS '重投操作人 ID';

COMMENT ON COLUMN dbz_dead_letter_retry.payload_mode IS '报文模式：original=原始报文，modified=修改后的报文';

COMMENT ON COLUMN dbz_dead_letter_retry.payload IS '本次实际发送的报文快照（JSONB；非 JSON 原文使用 __raw_utf8 包装）';

COMMENT ON COLUMN dbz_dead_letter_retry.target_topic IS '重投目标源 topic；无法确定时为空串并记录失败';

COMMENT ON COLUMN dbz_dead_letter_retry.target_partition IS '重投目标源分区；无法确定时为空，不伪造 0';

COMMENT ON COLUMN dbz_dead_letter_retry.success IS '是否成功写回源 topic；不代表下游处理或业务恢复成功';

COMMENT ON COLUMN dbz_dead_letter_retry.result_message IS '完整写回结果或错误消息';

COMMENT ON COLUMN dbz_dead_letter_retry.creater_id IS '创建者 ID，等于操作人';

COMMENT ON COLUMN dbz_dead_letter_retry.create_ms IS '尝试时间戳（毫秒）';

COMMENT ON COLUMN dbz_dead_letter_retry.updater_id IS '更新者 ID；历史不可变，等于操作人';

COMMENT ON COLUMN dbz_dead_letter_retry.update_ms IS '更新时间戳（毫秒），等于创建时间';

-- dbz error-analysis indexes and evidence comments

COMMENT ON COLUMN dbz_dead_letter.group_id IS '归因问题组 ID；分析写入降级时可为空，不影响死信主流程';

COMMENT ON COLUMN dbz_dead_letter.error_code IS '稳定错误码；无法识别为 unknown，历史回填为 legacy';

COMMENT ON COLUMN dbz_dead_letter.error_family IS '错误族；无法识别为 unknown，历史回填为 legacy';

COMMENT ON COLUMN dbz_dead_letter.stage IS '失败阶段；DLQ 新记录为 sink_write，历史无法确认时为 legacy';

COMMENT ON COLUMN dbz_dead_letter.normalized_reason IS '归一化异常原因，用于稳定指纹；原始异常消息保存在 exception_message/failure_detail';

COMMENT ON COLUMN dbz_dead_letter.exception_class IS 'DLQ 异常类名（__connect.errors.exception.class.name 原值）；历史无法解析时为空';

COMMENT ON COLUMN dbz_dead_letter.exception_message IS 'DLQ 异常消息（__connect.errors.exception.message 原值）；历史无法解析时为空';

COMMENT ON COLUMN dbz_dead_letter.dlq_topic IS '本条 DLQ 记录所在 topic，不是原始源 topic；历史无法解析时为空';

COMMENT ON COLUMN dbz_dead_letter.dlq_partition IS '本条 DLQ 记录分区；历史无法解析时为空，不伪造 0';

COMMENT ON COLUMN dbz_dead_letter.dlq_offset IS '本条 DLQ 记录 offset；历史无法解析时为空，不伪造 0';

COMMENT ON COLUMN dbz_dead_letter.evidence_complete IS '异常类/堆栈/源坐标等证据是否完整；历史回填显式置 false';

COMMENT ON COLUMN dbz_dead_letter.payload_truncated IS '原始报文是否超过 max_evidence_chars 被截断；历史未知为 NULL；true 时禁止直接重投不完整快照';

COMMENT ON COLUMN dbz_dead_letter.stacktrace_truncated IS '异常堆栈是否超过 max_evidence_chars 被截断；历史未知为 NULL';

CREATE UNIQUE INDEX IF NOT EXISTS ux_dbz_dead_letter_group_fingerprint
    ON dbz_dead_letter_group (fingerprint);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_dimensions
    ON dbz_dead_letter_group (connector_name, topic, stage, error_code, error_family);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_last_seen
    ON dbz_dead_letter_group (last_seen_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_status
    ON dbz_dead_letter_group (pending_count, retried_count, manual_handled_count, discarded_count);

CREATE UNIQUE INDEX IF NOT EXISTS ux_dbz_dead_letter_retry_attempt
    ON dbz_dead_letter_retry (dead_letter_id, attempt_no);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_retry_group_create
    ON dbz_dead_letter_retry (group_id, create_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_group_id
    ON dbz_dead_letter (group_id);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_analysis_filter
    ON dbz_dead_letter (connector_name, error_family, error_code, status, last_seen_ms DESC, id DESC);

CREATE INDEX IF NOT EXISTS ix_dbz_dead_letter_retry_dead_letter_create
    ON dbz_dead_letter_retry (dead_letter_id, create_ms DESC, id DESC);

-- 历史组回填专用正整数序列；运行时新组仍使用 ID worker，序列不随清理删除。
CREATE SEQUENCE IF NOT EXISTS dbz_dead_letter_group_migration_id_seq
    AS INT8
    INCREMENT BY 1
    MINVALUE 1
    NO MAXVALUE
    NO CYCLE;
COMMENT ON SEQUENCE dbz_dead_letter_group_migration_id_seq IS
    'dbz_dead_letter_group 历史回填专用正整数 ID 序列；不随清理 DROP';
