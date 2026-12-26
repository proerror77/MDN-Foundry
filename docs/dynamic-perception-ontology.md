# MDN Foundry 动态感知本体架构蓝图（P1–P5）

本文记录 MDN Foundry 在 `0.3.0` 基线（已完成查询内核 C1–C6、Wasm 函数宿主 F1–F5、Scenarios S1–S4、Machinery M1–M3 与 Funnel 05.4/05.5）之上，对标 Palantir Foundry + AIP 动态感知本体范式的 5 根平台演进支柱与分期发版计划。

所有演进遵守单权威约束：复用同一 PostgreSQL Schema、发布治理（分支→候选准备→审阅→原子激活）、`change_commits` 提交序号、RLS 与行/列权限策略、Action Engine、Query Kernel 与 Wasm Function Host，不新增平行引擎。

## Palantir 概念与平台落点

| 支柱 | Palantir 官方依据 | Foundry 通用引擎落点 | 目标版本 |
| --- | --- | --- | --- |
| **P2 感知与索引中枢统一** | [Automate 对象集条件](https://www.palantir.com/docs/foundry/automate/condition-objects) · [Object Backend](https://www.palantir.com/docs/foundry/object-backend/overview/) | `record_change_commit()` 发出 `pg_notify('eigos_changes')`；`ObservationInterests` 通过 `watch_commit` 接入提交日志增量唤醒；新增 `SemanticIndexer` 按 `change_commits` 自动维护 `semantic_vectors`；消费滞后指标与 09.3 事件合并 | `0.4.0`（Wave 1） |
| **P5A DataFusion 内核覆盖收尾** | [OSS Limitations](https://www.palantir.com/docs/foundry/ontologies/oss-limitations) · [Object Security Policies](https://www.palantir.com/docs/foundry/object-permissioning/object-security-policies/) | 查询内核 Protocol v3：行内 `$present_classified` 支持属性级分级标签、派生字段单元格策略/隐藏列下推、父对象半连接下推（`BusinessDocumentChunk` 与无行策略 `ProcessLog`） | `0.4.0`（Wave 1） |
| **P1 入站实时推送感知** | [Push-based Ingestion & Listeners](https://www.palantir.com/docs/foundry/data-connection/push-based-ingestion) · [Streaming Keys](https://www.palantir.com/docs/foundry/building-pipelines/streaming-keys) | `inbound_listeners` / `inbound_deliveries`、`hmac_sha256`（5 分钟防重放窗口）+ `bearer_token` 认证、强制有效期与令牌桶限流、独立 `ingest_listener` 权限、可选无网络 Wasm 归一化组件、事务内递增 offset 进入既有 `Indexing` | `0.5.0`（Wave 2） |
| **P3 决策闭环平台化** | [Action Log](https://www.palantir.com/docs/foundry/action-types/action-log/index.html) · [Submission Criteria](https://www.palantir.com/docs/foundry/action-types/submission-criteria) · [Ontology Scenario](https://www.palantir.com/docs/foundry/ontology/overview-ontology-scenario/) | 内置 `DecisionRecord` / `DecisionOutcomeObservation` Interface 与 `decisionPolicies` 发布定义；基于既有 `ScenarioDecisionSupport` 实现通用 `DecisionLoopEngine`，审批原子落录并挂载到期 `ObservationInterest` | `0.5.0`（Wave 2） |
| **P4 时空与双时态感知引擎** | [Time Series Sync](https://www.palantir.com/docs/foundry/time-series/overview) · [Geospatial Properties](https://www.palantir.com/docs/foundry/geospatial/overview) · [Geotemporal Series](https://www.palantir.com/docs/foundry/geospatial/geotemporal-series) · [Object Edit History](https://www.palantir.com/docs/foundry/object-edits/how-edits-applied) | 独立 `time_series_points` + `eigos-timeseries-ref` 与内核窗口算子；`geopoint` / `geoshape` / `GTSR`（在 Rust DataFusion `kernel/` 内置纯 Rust 空间引擎 `geo` + `rstar`，不强依赖 PostGIS）；按 Object Type 显式声明 `bitemporal: true` 支持 `valid_from`/`valid_to` 与全图 `asOf(validAt, knowledgeAt)` | `0.6.0`（Wave 3） |
| **P5B 多方网络协议扩展** | [Interface Action Constraints](https://www.palantir.com/docs/foundry/interfaces/interface-action-type-constraints) | A2A Agent Card 契约声明、规范化 `termsDigest`、JWS/Ed25519 回执验签、补齐 06.3 累计配额与 Action 外部写入预算 | `0.7.0`（Wave 4） |

## 已确认的架构决策（2026-11-28）

1. **空间查询引擎（P4B）**：优先在 Rust DataFusion `kernel/` 内置纯 Rust 空间索引与谓词引擎，PostgreSQL 参考实现提供精确回退，不强依赖客户 PostgreSQL 安装 PostGIS 扩展。
2. **双时态粒度（P4C）**：按 Object Type 显式声明 `bitemporal: true` 开启业务生效时间（`valid_from`/`valid_to`），其余类型维持轻量单时态历史。
3. **入站推送安全基线（P1）**：首批支持 `hmac_sha256`（5 分钟防重放窗口）与 `bearer_token`，强制配置 `expires_at`、单 Listener 限流与独立管理授权 `ingest_listener`。
   - 使用共享密钥包中的 `secretRef` 时，还须向创建者和投递时的监听器所有者授予精确的 `ingest_listener` 资源 `<ontology>/listener-secret/<binding>`。其中 `binding` 是运行时的 `digest([owner, datasource, authKind, secretRef])`，即对该字符串数组的紧凑 JSON 做 UTF-8 SHA-256，取小写十六进制。组织作用域使用 `org:<id>` 作为 owner。只为该租户入站用途专用的引用授予权限，勿复用计算或数据连接密钥。
   - 升级前为已有外部引用配置上述授权。创建和投递均先校验授权，再查找密钥。撤销授权后投递返回 403。托管凭据沿用原有权限。
4. **交付顺序**：Wave 1（P2 + P5A）→ Wave 2（P1 + P3）→ Wave 3（P4A–C）→ Wave 4（P5B）。

## Wave 1（0.4.0）实现边界与验收

### P2：统一 Funnel 05.4 感知神经中枢
- **变更通知**：`edit-history.ts` 的 `record_change_commit()` 在写入 `change_commits` 时发出 `pg_notify('eigos_changes', 'ready')`；`dispatchAutomation` 监听 `eigos_changes` 立即唤醒变更消费扫描（保留原有轮询兜底）。
- **持续关注收口**：`observation_interests` 新增 `watch_commit bigint`；`ObservationInterests.scanCommittedChanges()` 消费已提交窗口，仅在原对象、已交接目标对象或交接 Link 发生变更时立刻把 `next_scan` 提前到 `now()`，未命中时仅推进游标。`LogRetention.boundary()` 纳入活跃 `observation_interests.watch_commit`。
- **增量语义索引**：新增 `semantic_index_cursors` 表与 `SemanticIndexer`；用户通过 `enableAutoIndex` / `disableAutoIndex` 启用后，Indexer 按 owner 提交顺序消费目标类型变更，仅在字段 `text_digest` 变化时重新计算嵌入向量，对象删除或字段清空时自动删除陈旧向量。`LogRetention.boundary()` 纳入活跃 `semantic_index_cursors.position`。
- **消费滞后可观测性**：提供统一 `consumerLag()` 查询，返回订阅、持续关注、增量语义索引与对象规则相对于最新 `change_commits` 的滞后提交数与最老未消费时间。

### P5A：Rust DataFusion Query Kernel Protocol v3
- **属性级分级标签**：`LoadRequest` 携带 `classifiedFields`，对象行内维护 `$present_classified` 列（检查点格式升级至 `FORMAT = 2`）；`read_stats` 对读到的行按可见性及单元格策略汇总命中的分级字段，规划层解除带属性级分级类型及 Interface 视图的整体回退。
- **派生字段单元格策略与隐藏列**：`DerivedSpec` 支持 `hidden` 与 `policy`；隐藏列直接输出类型化 `NULL` 且不触发关联读取；带单元格策略的派生字段仅在策略成立的行上求值、校验错误并记录关联读取。
- **文档分块与过程日志下推**：`QueryRequest` 增加 `parentFilters` 半连接过滤，并将读到的父对象 ID 汇总回 `reads`（含强制行依赖追踪），覆盖 `BusinessDocumentChunk` 与无动态行/列策略的 `ProcessLog` 类型（`LoadRequest` 携带 `processLogs` 定义，`load()` 与 `catch_up()` 增量维护过程日志行与关系边）。
- **严格等价原则**：严格影子模式（`EIGOS_KERNEL=shadow EIGOS_KERNEL_SHADOW_STRICT=true`）零差异；有动态行/列策略的历史快照 ProcessLog 仍安全交回参考实现。

## Wave 2（0.5.0）实现边界与验收

### P1：入站实时推送感知与流式代理
- **入站 Listener 模型与安全基线**：新增 `inbound_listeners`、`inbound_listener_buckets`、`inbound_deliveries`（纳入 PostgreSQL 租户 RLS）与 `inbound_stream_batches`（纳入租户 RLS）；强制配置 `expiresAt`（最长 365 天）与单 Listener 令牌桶限流（超限返回 `429` + `Retry-After`）；支持 `hmac_sha256`（5 分钟防重放时间窗 + `timingSafeEqual`）与 `bearer_token` 认证；新增独立 `ingest_listener` 权限（`<ontology>/listener/<datasource>`），每次投递实时复核 `ingest_listener` 与 `ingest_source`，撤权立即生效。
- **零平行写路径与死信隔离**：`Indexing.submitNext()` 在 `index_streams FOR UPDATE` 行锁下原子分配递增 offset 并写入既有 `index_transactions` + `pg_notify('eigos_indexing', 'ready')`；可选无外部 Source、只读的 `normalizerFunction`（支持 Wasm 组件或只读 Function）若执行失败或字段映射非法，仅落盘 `inbound_deliveries(state='dead_letter')` 返回 `422`，不消耗流 offset 也不阻塞同流后续合法事件。
- **HTTP 与服务入口**：Gateway 新增 `POST /ingest/listeners/:listenerId`（原始字节验签，上限 2MB）与 `POST /ingest/streams/:ontology/:datasource/:stream`（认证 Stream Proxy，按 `batchId` 幂等）；Ontology Services 新增 `create_inbound_listener`、`list_inbound_listeners`、`revoke_inbound_listener`、`inbound_listener_deliveries`、`submit_stream_batch`。

### P3：通用决策闭环引擎与标准 Interface
- **标准 Interface 与声明式策略**：内置 `DecisionRecord` 与 `DecisionOutcomeObservation` Interface（`packages/ontology/decision-definition.ts`）；`ontologySchema` 支持声明 `decisionPolicies` 并在 `Ontology` 构造阶段严格校验接口实现、只读匹配/评估函数、观察 Link 与自动观察 `ProcessLog`。
- **通用 `DecisionLoopEngine`**：自动装配到 `assembleRuntime`（可与定制 `ScenarioDecisionSupport` 适配器无冲突组合），提供审批前自动召回（逐条实时复核行/列/Link/Source 权限与 `observationRevision`/`observationDigest` 防篡改）、审批事务内原子创建 `DecisionRecord` + 挂载 P2 `ObservationInterest`、合并前教训有效性复核，以及 `mark_decision_ready` / `confirm_decision_outcome` 平台服务。

## Wave 3（0.6.0）实现边界与验收

### P4A：独立时序同步存储与窗口聚合（Time Series Sync & GTSR）
- **独立分区友好表与 RLS**：新增 `time_series_points`（纳入 `owner-isolation.ts` PostgreSQL 租户 RLS），同时支撑数值/字符串时序引用（`eigos-timeseries-ref`）与时空轨迹引用（`eigos-geotemporal-series-ref`）；写入强制单序列 CRS 一致。
- **权限与 DataFusion 算子**：读取入口 `read_time_series` 与 `Objects.readTimeSeries` 先按调用者当前权限校验宿主对象与属性，再优先走 Rust DataFusion `POST /timeseries/query` 执行 `tumbling`/`sliding` 窗口聚合（`avg`/`min`/`max`/`sum`/`first`/`last`/`count`）、`none`/`previous`/`linear` 插值与轨迹空间过滤，PostgreSQL 参考路径保持精确等价回退。

### P4B：Rust DataFusion 纯 Rust 空间引擎与原生空间类型
- **显式 CRS 类型系统**：新增 `eigos-geopoint`、`eigos-geoshape`（RFC 7946 `Polygon`/`MultiPolygon`/`LineString`）与 `eigos-geotemporal-series-ref`，所有坐标强制显式声明 `crs: 'WGS84' | 'GCJ-02'`；跨 CRS 空间比较在 Rust 与参考实现中均显式抛出 `409 Conflict` 拒绝。
- **纯 Rust 空间内核（Protocol v4，Checkpoint `FORMAT = 3`）**：`kernel/src/spatial.rs` 零外部扩展依赖内置 STR R-tree 空间索引 + 精确球面 Haversine 距离 + 带内孔多边形射线判定 UDF（`withinBBox`、`withinDistanceMeters`、`withinPolygon`），无 PostGIS 依赖并在严格影子模式下零差异；`Automation` 对象规则与 `ChangeSubscriptions` 直接复用空间谓词实现实时地理围栏触发。

### P4C：按类型显式声明双时态与全图 `asOf(validAt, knowledgeAt)`
- **按类型 Opt-in**：`objectTypes` 支持显式声明 `bitemporal: true`；`edit_history` 与 `link_history` 新增可空列 `valid_from`、`valid_to`、`supersedes_sequence`。
- **迟到旧证据不覆写当前状态**：对 `bitemporal: true` 类型，`resolveSourceEdits` 收到早于当前基线的迟到来源观察时不覆写权威 `objects` 表，而是写入 `operation='bitemporal_backfill'` 的不可变历史行（同时内核 `read_commits` 过滤该操作，确保实时查询不被回填覆写）。
- **全图时间旅行与当前权限约束**：`Objects.read` / `Objects.query` / `Objects.follow` 与 `read_as_of` / `follow_as_of` 服务支持 `asOf({ knowledgeAt, commitSeq, validAt })`，无缝拼合 PostgreSQL 与 `eigos-archive` Parquet 归档，并强制用调用者**当前**行/列/Markings 策略遮罩结果。

## Wave 4（0.7.0）实现边界与验收

### P5B：A2A Ontology 契约扩展与 JWS/Ed25519 回执验签
- **Agent Card 契约声明扩展**：遵循 A2A v1.0 `capabilities.extensions`（`https://eigos.ai/extensions/ontology-contract/v1`），Gateway `GET /.well-known/agent-card.json` 自动从活跃本体的固定 `imports` 导出 `ontologyContracts`（`id`、`version`、`digest`、`namespace`、`interfaces`、可选 `jwksUri`）；SDK 与 Runtime 共享 `packages/ontology/network-federation.ts` 提供 `canonicalTermsDigest`、`readAgentCardContracts` 与结构化调用契约。
- **结构化 `InterfaceActionCall` 数据部件**：Gateway `A2A.sendMessage` 识别 `kind: 'ontology.interface_action_call'`，在提交至既有 `Tasks` / `Actions` 治理链路前强制核对 `contractDigest`（匹配已导入契约摘要或活跃本体摘要）、`approval.termsDigest` 与调用者 `ontology:write` 作用域，不新增平行执行通道。
- **JWS/Ed25519（及 ES256）回执验签与审计溯源**：`packages/runtime/network-federation.ts` 基于既有 `jose` 依赖实现 `signCommitmentReceipt`、`verifyCommitmentReceipt`（强制校验 JWKS 公钥源、算法白名单 `EdDSA`/`ES256`、`typ: eigos-commitment-receipt+jwt`、`exp` 有效期、可选 `iss` 及外层/载荷字段与批准 `termsDigest`/`contractDigest` 一致性），并通过 `recordReceiptVerificationTrace` 写入只追加的 `execution_trace`（`kind: 'commitment-receipt'`）。

## Phase 1 深化（0.8.0）实现边界与验收

### F2 Wasm 沙箱直读时序（Function Host Protocol v5）
- **WIT 兼容扩展**：在 `function-host/wit/handler.wit` 的 `eigos:function/ontology@0.2.0` 接口内增量加入 `read-time-series: func(request: string) -> result<string, failure>`，保持 `eigos:function/handler@0.2.0` World 不变以 100% 兼容既有已编译组件，Function Host 协议升级至 `PROTOCOL = 5`。
- **端到端权限与引擎路由**：`FunctionCallbacks.readTimeSeries` 经由调用自身的 `context.objects` 读取宿主对象与时序引用（完整继承行策略、单元格策略、属性分级、Scenario 叠加层与暂存写后读语义），优先路由至 Rust DataFusion Query Kernel（Protocol 4）并保留 PostgreSQL 精确回退；返回的点数/桶数计入 `OntologyLimits.objects` 上限与回调字节上限。
- **离线测试框架**：`@mdn-foundry/sdk/function-test` 的 `runFunction` 支持 `stubs.readTimeSeries`，缺省未提供 Stub 时返回稳定错误码 `test-stub-missing`。

### `ChangeSubscriptions` 地理围栏跃迁触发
- **声明式围栏订阅**：`subscribeSchema` 新增可选 `geofence: { type, property, trigger: 'enter' | 'exit' | 'enter_or_exit', region }`（`region` 强制显式声明 `crs: 'WGS84' | 'GCJ-02'`），并在 `ontologyServices` 注册 `subscribe_changes`、`list_change_subscriptions`、`cancel_change_subscription`。
- **窗口前后双时态精确跃迁**：`ChangeSubscriptions.scanOne` 基于提交窗口 `(after, windowEnd]` 的前后 `commitSeq` 快照（经当前调用者 `Access` 实时行/列策略遮罩）精确计算进入/离开跃迁；非跃迁编辑（圈内移动、圈外移动、跨 CRS 坐标、撤权对象）静默推进游标不误唤醒；唤醒消息仅携带对象引用与 `'enter' | 'exit'` 跃迁类型，零原始坐标泄露。

### 09.x 规模化基准校准
- 详见 [docs/scaling.md](scaling.md) 新增的 09.x 动态感知基准实测记录与 `tests/56-dynamic-perception-phase1.test.ts` 回归套件。

## Agents 增量读取已提交事件

两个既有只读 MCP 工具接受可选的 `eventPage`。省略该字段时，订阅列表和倒序投递诊断保持原行为。创建订阅和创建流程观察仍使用各自的写工具，每次轮询只调用以下读工具。

- 调用 `ontology_list_change_subscriptions` 时传入 `{"eventPage":{"version":1,"streamKind":"subscribe_changes","subscriptionId":"<订阅 UUID>","limit":50}}`。流程观察改用 `watch_machinery_process`，传入创建观察返回的订阅 UUID。访问需要 `tasks:read`、原有本体读取权限及当前资源可见性，且须匹配订阅的所有者、本体和 PA 客户端。
- 调用 `ontology_inbound_listener_deliveries` 时传入 `{"listenerId":"<监听器 UUID>","limit":50,"eventPage":{"version":1}}`。监听器须处于有效期内且未撤销。事件页同时包含已入队和死信记录，不接受 `state` 筛选，不返回原文、异常详情或凭据。
- 每页 1 至 100 条。响应包含 `schemaVersion`（`foundry_event_page.v1`）、`streamKind`、`streamKey`、`events`、`nextCursor` 和 `hasMore`。每条事件包含 `eventId`、`eventType`、`cursor` 和 `payload`。订阅事件沿用推送的 `foundry_change_wake.v1` 载荷和幂等键，按提交窗口起点升序排列。入站事件使用投递 ID 及独立的投递序号，入站流名为 `inbound_listeners`。
- 首次读取省略游标。整页处理持久化后，将非空 `nextCursor` 原样放入下一次请求的 `eventPage.cursor`。读取从该位置之后开始。空页保留原位置。流和游标不匹配、锚点已失效或权限不足时停止推进，核对来源和已处理事件后再恢复。轮询不会触发扫描、创建任务或确认消费。

### 从旧版本升级

启用事件轮询前，先排空并停止旧的投递写入进程，再通过维护模式升级存储（`upgradePublicationStorage(db, { mode: 'maintenance' })`）。初始化为历史 `inbound_deliveries` 增加 `delivery_seq` 身份列并构建索引，这一步可能重写投递表，需预留维护窗口。历史记录按迁移时分配的稳定序号分页，旧投递时间不保证严格有序。新投递在同一监听器的事务锁内分配序号，死信不消耗索引流的 offset。存储初始化还会为订阅事件窗口建立索引。仅执行在线升级可继续使用原来的诊断接口，在完成维护升级前，入站事件分页会明确返回需要升级的错误。
