# MDN Foundry 产品架构

## 一次服务请求

用户 PA 通过 MCP 或 A2A 委托任务。Gateway 验证 Principal，保存 owner、发起客户端、会话和本次发布。Worker 读取获准使用的对象、Functions 和 Actions。需要个人位置、供应商连接或业务确认时，Worker 交还执行槽，原 PA 将回执交回同一任务。Action 提交对象、关系、审计与已声明的外部操作。Indexer 按持久游标处理变化。用户通过原任务读回可披露的结果。

```mermaid
flowchart LR
    PA[用户 PA / 客户应用] --> G[Gateway · MCP / HTTP / A2A]
    SDK[TypeScript SDK + 业务类型包] --> G
    G --> T[持久任务 / Worker]
    G --> O[Ontology Runtime 与权限]
    T --> O
    B[业务 Ontology / 已验证实现] --> O
    O --> Q[Query Kernel]
    O --> F[Functions / WASM Host]
    O --> X[Actions / Sources]
    X --> D[(安装专属 PostgreSQL)]
    D --> I[Indexer / Automate / Machinery]
    I --> T
```

## 参考产品与本项目的实现范围

| Palantir 的参考能力 | 本产品的落点 | 所属制品与验收 |
| --- | --- | --- |
| Ontology 与 Object Backend | Object、Property、Link、Interface、Object Set，定义准备（键集分页流式拷贝）与激活，权限过滤（`security_epoch` 版本化快照缓存、策略绑定对象元数据/血缘鉴权 `Access.readMetadata`）、默认强一致跨进程新鲜度只读副本路由（可选 `causal` 因果水位模式）与投影查询 | Engine 和 [Query Kernel](query-frontiers.md)。模块化 Rust 内核（`kernel/src/`）按 owner 分区存储、直接读取 Arrow 列、内嵌 Apache DataFusion 56 隔离 SQL 引擎并维护有界 PG 连接池、SQL 并发信号量与双层内存预算。[Object Backend](https://www.palantir.com/docs/foundry/object-backend/overview/) |
| Ontology SQL、分析工作室与分布式 Staged 执行（`0.15.0+` / `0.20.2+`） | 基于 Apache DataFusion 56 的隔离只读 SQL 执行（`POST /sql/query`、禁用 DDL/DML/`information_schema`、预查询行列 Marking 脱敏）、Gateway/MCP/SDK `query_ontology_sql`、声明式 `ontology_sql` Functions、有界并发信号量 + 共享/单查询双层 `LayeredMemoryPool`、严格的 owner/org/shared 作用域编译与 Workbench SQL Studio；并内置无 JVM 的原生分布式 Staged SQL 执行栈（`StagedOntologySqlService`、`BallistaStagedAdapter`、`NativeBallistaStagedTransport` 与多节点 `eigos-ballista-worker`），经 MVCC `foundry-input-parquet-v1` 快照、`FairSpillPool` 落盘溢写与多分区 Parquet `QueryResultService` 承载跨节点异步跑批 | Engine（`packages/runtime/ontology-sql.ts`、`packages/runtime/query-execution/`）、Query Kernel（`kernel/src/sql.rs`、`eigos-input-snapshot`、`eigos-ballista-worker`）、SDK 与 Workbench（`SQL Studio`）。详见 [Query Kernel 与有界前沿](query-frontiers.md) |
| Functions 与 Action Types | 带版本和资源限制的异步 WASM 计算（计算槽与回调 I/O 解耦、Keep-Alive 回调池与 LRU/Singleflight 缓存）、Action 提交条件、原子业务编辑、外部操作身份、供应商韧性治理与回读 | Engine 和 Function Host（`function-host/src/`）。连接器及具体业务规则由业务包实现。[Action Types](https://www.palantir.com/docs/foundry/action-types/overview/) |
| Automate、Machinery、Scenario | 已提交变化唤醒、流程状态及转换、隔离拟议编辑与审阅；异步链路（`action_effects` / `object_rules` / `workflow_runs`）全量传播 `actor_owner` 与组织上下文；Workbench 提供零 SVG HiDPI Canvas 流程分析图（`machinery.js`：实际 vs 参考模型对比、SLA 滞留超时告警、1 跳聚光与下一步动作检视） | Engine 与 Workbench（`apps/ontology-workbench/machinery.js`）。规则和流程定义随客户 Ontology 发布。任务、观察游标、候选变更均在客户环境内，Worker 与 Indexer 独立循环受有界指数退避守护。[Automate](https://www.palantir.com/docs/foundry/automate/overview/) · [Machinery](https://www.palantir.com/docs/foundry/machinery/overview/) · [Scenario](https://www.palantir.com/docs/foundry/ontology/overview-ontology-scenario/) |
| AIP 的受治理工具访问与 AI FDE（`0.20.0`） | AgentDriver 与可靠变更订阅会话桥接（含安装级私网白名单）在同一 Principal 和数据可见范围内调用查询、SQL、Function 和 Action；Workbench 内置 Palantir 对齐 AI FDE（`data_integration`、`ontology_editing`、`governance_triage`、`exploration`、`functions_editing`、`workshop_builder` 与 `ontology_assistant` 模式并强制本体作用域隔离），搭配结构化 Diff 审阅视图、耐久应用 Outbox（`aifde-apply-outbox.ts`）与可信 `CandidateBundle` 四眼审批执行。确定性调用可跳过模型 | Foundry 提供 Gateway/MCP/A2A 工具契约、会话桥接与 `/workbench/aifde/*` 代理（`apps/gateway/workbench-aifde-proxy.ts`、`apps/ontology-workbench/ai-fde-drawer.js`、`packages/runtime/aifde-apply-outbox.ts`）；独立仓库 [MDN-Agents](https://github.com/proerror77/MDN-Agents) 承载 AIP 运行时与 Evolve 评测，模型供应商与业务提示由安装或业务 Solution 提供。[AIP](https://www.palantir.com/docs/foundry/aip/overview/) |
| Workshop 与 Operate 工作台（`0.20.0`） | Direction 1 V2 Precision Daylight 浅色 Operate 模式工作台：自动防挤压侧边栏与 3 组图标导航（13 个页面）、按发布版本隔离的 SWR 瞬切缓存（`perf-cache.js` + 悬停/空闲预取 + `AbortController`）、全局 `⌘P`/`Ctrl+P` 快速跳转命令面板（`command-palette.js`，保留 `⌘K` 专供 AI FDE）、60fps 虚拟滚动表格 + 100ms 防抖本地筛选 + 骨架屏、O(1) 空间哈希网格 + 视锥裁剪 + LOD 零 SVG Canvas 图谱（`graph-canvas.js`，零 `<svg>`、零 `innerHTML`）、360° 对象视图关键关联提升、治理门禁面板与声明式 `SolutionPackage.views` | Engine 内置浏览器工作台（`apps/ontology-workbench/`）。访问 Gateway `/workbench/` 即可使用，读写全程经当前作用域重新鉴权。[Workshop](https://www.palantir.com/docs/foundry/workshop/overview/) |
| OSDK 和 Developer Console | 公共 TypeScript 客户端、PA 任务生命周期、从定义生成业务类型。客户端选择安装地址和凭据 | SDK 单独发包。应用消费自己的类型包，服务端每次执行仍复核权限。应用资源选择和 SDK 发布当前通过代码与构建工具完成。[OSDK](https://www.palantir.com/docs/foundry/ontology-sdk/overview/) · [应用限制](https://www.palantir.com/docs/foundry/developer-console/application-restrictions) |
| Apollo 的按环境交付 | 固定 Engine、Solution、数据库、原生协议和内容摘要，记录安装身份、发布和验证回执 | Foundry 产出经验证的核心制品；独立控制面仓库 [MDN-Apollo](https://github.com/proerror77/MDN-Apollo) 承载多客户舰队编排、发布通道与召回治理。详见 [分发与 Apollo 控制面](deployment.md)。[Apollo](https://www.palantir.com/docs/apollo/core/overview/) |
| Organizations 与共享对象图谱（`0.9.0+` / `0.20.0`） | `organizations`、`organization_members`（`viewer`/`editor`/`admin`）、`org:<id>` 与 `shared:public` 作用域；租户受保护表统一启用 PostgreSQL 严格 `eigos_owner_isolation` RLS；`0.20.0` 在严格维持运维组织与 Marking 隔离的前提下，为 `memberAccess` 消费者令牌开放白名单协作组织（默认 `coord_` / `pair_` / `trip_`）读写与原生 PSP；支持原地增量发布与跨作用域单向链接 | Engine、Gateway（`_organization` 及 MCP 可选 `organization` 参数）、Query Kernel v4 与 Workbench（`组织与协作`）。详见 [数据集成与交付平台](delivery-platform.md) |
| Data Connection、Pipeline Builder 与原生流式批处理（`0.10.0+` / `0.20.2+`） | `file_csv` / `file_parquet` / `postgres_readonly` / `http_json`（SSRF 保护）只读连接、受 RBAC 保护的 `POST /ontology/pipeline-uploads` 暂存、声明式 `map_fields`（防原型链污染）与草稿态 `preview_pipeline`、SHA-256 流式不可变快照（零 V8 整包缓冲）、原生 Rust DataFusion 56 流式 Parquet 读取与核外（Out-of-Core `FairSpillPool` 落盘溢写）批处理 SQL 下推（`eigos-parquet-batch`，默认支持单文件 `1 GiB` / `500 万` 物理行）、千行批量化 `pipeline_row_outcomes` 持久化、Data Expectations、`wasm_row_transform` 超时熔断、行级隔离重放、字段血缘追溯、`_uploads/` TTL 清理与独立通道 `PipelineSyncScheduler`；工作台提供零 SVG Canvas DAG 可视化管道编排器与 4 步一键导入向导 | Engine（`data-connections.ts`、`parquet-input.ts`、`pipeline-datafusion.ts`、`pipelines.ts`、`pipeline-sync.ts`、`snapshot-retention.ts`）、`eigos-parquet-batch`、Worker、Gateway HTTP/MCP、SDK 与 Workbench（`pipeline-builder.js`、`import-wizard.js`）。详见 [数据集成与交付平台](delivery-platform.md) |
| Candidate Bundles、ML 生命周期注册表与 Solution 封装（`0.10.0+` / `0.20.0`） | 跨层 `analyzeImpact`、历史快照双跑 `compareSampleBuilds`、`CandidateBundle` 与 `Metadata.activate` 同步门禁、不可变 ML 模型生命周期注册表（`ml_training_runs` / `ml_model_artifacts` / `ml_endpoint_model_bindings` / `ml_prediction_outcomes`）、ML 四眼治理门禁 + 两阶段重载校验 + 漂移汇总、参数化 `SolutionPackage` / 客户 Overlay 与 `SolutionInstaller`、跨系统 `execution_trace` 关联、`DeliveryArtifactRetention` 留存清理与三层商业封装保护（`pack:commercial` / 离线 Ed25519 License Gate / 内存态 WASM 优先加载器） | Engine（`candidate-bundles.ts`、`compute-registry.ts`、`solution-packages.ts`、`log-retention.ts`、`license-gate.ts`、`sealed-bundle.ts`）、`scripts/pack-commercial.mjs`、Gateway HTTP/MCP、SDK 与 Workbench（`变更与门禁`）。详见 [数据集成与交付平台](delivery-platform.md) 与 [商业封装与离线授权](commercial-packaging.md) |

## 仓库定位与版本契约

MDN 平台采用三仓分层架构，各仓独立发版、按内容摘要协作：

1. **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)（本仓库）**：维护数据面 Ontology Engine、Operate 模式工作台、原生 Rust Query Kernel（`eigos-kernel`）、Wasmtime Function Host 与 `@mdn-foundry/sdk`。
2. **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)**：维护跨客户控制面部署控制器、Fleet Registry、发布通道、召回治理与签名遥测契约。
3. **[MDN-Agents](https://github.com/proerror77/MDN-Agents)**：维护受治理的 AIP / Agent 运行时与 Evolve 评测闭环，经 MCP / HTTP / A2A 与变更订阅会话桥接消费 Foundry Ontology。

独立业务 Solution 仓库（例如 `Forge`、[monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution) 与 [EIGOS](https://github.com/proerror77/eigos)）锁定经过验证的平台发行版本与内容摘要，在各自仓库内维护领域 Ontology、连接器、Workshop 视图与业务验收测试。自 `v0.17.1` 起，Foundry 在上游原生提供 `FOUNDRY_*` / `MDN_FOUNDRY_*` / `EIGOS_*` 环境变量兼容与 `foundry_*` / `eigos_*` PostgreSQL Schema 支持，下游 Solution 无需维护任何仓库外引擎补丁。

SDK 版本、业务定义摘要和安装的活动发布分别记录。同一业务类型包可连接两个兼容安装，不假设两者共享 release 或 projection ID。部署更新保留新旧定义兼容检查及独立的用户授权。跨 PA 通信只传递已授权请求和答复，接收方在自己的环境判断是否承接；真实第三方 PA 的跨环境往返属于单独的业务验收。

## 规模化、可观测性与动态感知演进

- [规模化设计](scaling.md) 给出按瓶颈选择在线分区、跨服务补偿、事件风暴处理、供应商治理和 Agent 分层的方法，以及每项的恢复与验收条件。隔离范围以安装、Ontology、owner 和发布版本为准。
- [动态感知本体架构蓝图（P1–P5）](dynamic-perception-ontology.md) 定义从 `0.4.0` 起对标 Palantir 动态感知本体的五根平台支柱（入站实时推送、Funnel 05.4 中枢统一与增量语义索引、通用决策闭环、Rust DataFusion 时空与双时态引擎、查询内核覆盖收尾与多方网络协议）。

核心运行时底座模块包括：

- **环境兼容与 Schema 命名（`packages/core/env-compat.ts`）**：统一提供 `foundryEnv`、`normalizeFoundryEnv` 与 `foundryHeader`，按 `FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*` 解析所有运行时环境变量（覆盖 Gateway、Worker、Indexer、Query Kernel、Function Host 与 `scripts/manage-installation.ts`），支持 `X-Foundry-MCP-Request-Id` / `X-EIGOS-MCP-Request-Id` 双前缀请求头，并在 `packages/runtime/database.ts` 原生校验 `/^(?:foundry|eigos)(?:_[a-z0-9]+)*$/` PostgreSQL Schema。
- **多租户异步安全与策略鉴权（Wave 1–2 加固）**：在线扩展迁移 `ASYNC_ACTOR_OWNER_MIGRATION` 为 `action_effects`、`object_rules`、`workflow_runs` 增加可空 `actor_owner` 列，`effects.ts`、`automation.ts`、`machinery-reviews.ts` 与 `pipeline-sync.ts` 均在 `db.withOwner(actorOwner, ...)` 内恢复租户上下文；`Access.readMetadata` 在保持 `Access.read` 行策略不变的前提下，统一收口策略绑定对象（含 `markingsProperty`）的元数据读取、模型出口校验及 `Lineage` / `published_workflows` / `machinery_*` / `process_status` / `bitemporal` / `EditHistory` 等只读服务鉴权。
- **后台循环守护与隔离调度**：`apps/worker/worker.ts`、`apps/indexer/start.ts`、`apps/indexer/dispatch.ts` 与 `packages/runtime/indexing.ts` 的各独立循环均配备有界指数退避守护，且 Worker 将 `pipelineSync.tickOne()` 隔离至独立通道，避免慢速数据同步阻塞 `scheduled_actions` 执行。
- **可观测性（`packages/core/metrics.ts` 与 `packages/core/operation-timing.ts`）**：零依赖 Prometheus `0.0.4` 指标注册表与 OTel 风格 `SpanRecorder` 钩子，严格白名单标签与基数上限（不暴露 `owner`、`objectKey` 或关联 ID）；`timeOperation` 与 `recordOperationEvent` 自动汇聚耗时、DB 剖面、`access_cache_hit/miss`、`read_replica_fallback`、`kernel_fallback`、`hot_edit_batch`、`commit_fallback`、`object_lock_wait` 与供应商韧性事件。
- **在线哈希分区（`packages/runtime/online-partition.ts`）**：提供影子分区建表、同事务变更捕获、一致性快照分页回填、增量重放、逐块指纹对账、有界 `lock_timeout` 切换与反向回滚的完整原语。
- **后端 200× 性能引擎、Query Kernel 升级与热点读缓存（`0.19.0`–`0.20.0`）**：`Objects.followBatch` 与 `Applications.graph` 配合 `links_type_from` / `links_type_to` 复合索引批量展开多跳邻域；`apps/gateway/http-compression.ts` 提供零依赖 `node:zlib` `br`/`gzip` 压缩与 Workbench 静态资源预压缩；`/ontology` 与 `raw_definition` 提供安全作用域绑定的预压缩 `ETag`/`304` 响应缓存，服务热点读采用提交水位标记 + 5 秒跨进程 TTL 缓存；`eigos-kernel` 拆分 `eigos-kernel-core` 并升级 R-tree 直接空间采样、计划驱动 SQL `read_stats`、单遍 `/query` 与 O(B) 时序聚合。
- **ML 模型生命周期、在线升级对等与成员协作组织（`0.20.0`）**：`ComputeRegistry` 与 `CandidateBundles` 新增不可变 ML 模型生命周期注册表、预测结果溯源、四眼治理门禁、两阶段重载校验与结果漂移汇总，配套 `online-migration.ts` / `upgrade.ts` 对等 Schema、RLS、GRANT 与 TRUNCATE 触发器回填；`Access` 与 `Organizations` 为 `memberAccess` 消费者令牌开放白名单协作组织（默认 `coord_` / `pair_` / `trip_`）并修复 `Access.cellSql` 策略缺省 `properties` 空安全问题，同时解耦共宿本体的按本体 `runtimeId`。
- **商业交付保护与认证加固（`0.19.0`–`0.20.0`）**：`scripts/pack-commercial.mjs`（单文件 / V8 字节码 / Node SEA + distroless `deploy/Dockerfile.commercial` + 去符号 thin-LTO 原生二进制）、可选 fail-closed 离线 Ed25519 License Gate（`apps/gateway/license-gate.ts`）与内存态 WASM 优先封装 Solution 加载器（`apps/gateway/sealed-bundle.ts`），配合会话隔离、工作台登录 DoS 限流、HSTS 与 `.well-known` 404 防护，详见 [商业封装、离线授权与制品保护](commercial-packaging.md)。
- **Gateway 与语义索引**：`apps/gateway/host.ts` 与 `packages/runtime/services.ts` 对多 Ontology 服务表及 MCP Schema 实施有界 LRU 缓存与静态 Schema 复用；`packages/runtime/semantic.ts` 以三阶段并发嵌入加单批 `jsonb_to_recordset` upsert 消除 N+1 索引写入。

### 关键运行时环境变量

所有以 `FOUNDRY_*` 为规范前缀的变量均自动兼容 `MDN_FOUNDRY_*` 与旧版 `EIGOS_*` 前缀（优先级：`FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*`）。

| 变量（兼容 `MDN_FOUNDRY_*` / `EIGOS_*`） | 默认值 | 用途 |
| --- | --- | --- |
| `FOUNDRY_SOLUTION_MANIFEST` | 无（必填） | 可信安装清单绝对路径 |
| `FOUNDRY_FUNCTION_HOST_SLOTS` | `available_parallelism()`（回退 `2`） | WASM Function Host 并发 CPU 计算槽位数 |
| `FOUNDRY_FUNCTION_HOST_MAX_CALLS` | `max(slots * 16, 64)` | Function Host 允许的总在途调用数（回调等待期间释放计算槽） |
| `FOUNDRY_FUNCTION_HOST_COMPONENTS` | `64` | Function Host 内存编译组件 LRU 缓存容量 |
| `FOUNDRY_KERNEL_MAX_BYTES` | 无上限 | Query Kernel 内存预算上限（字节）；超限时自动按 LRU 驱逐冷 owner 分区并在下次访问时透明按需重载，仅当当前查询固定的活跃作用域单独超出预算时按 `/load` `507`、`catch_up` `409`、`overlay` `422` 保护并在 `/health` 暴露 `overBudget`、`evictions` 与 `evictedOwners` |
| `FOUNDRY_KERNEL_LAZY_OWNERS` | `false` | 为 `1`/`true` 时启用 Query Kernel 启动期按需分页加载（`/load` 仅初始化元数据，热租户在 `/query` 与 `/sql/query` 时按需加载与 LRU 淘汰） |
| `FOUNDRY_KERNEL_PG_POOL_MAX` | `8` | Query Kernel 异步 PostgreSQL 连接池上限 |
| `FOUNDRY_KERNEL_SQL_MAX_CONCURRENCY` | `8`（上限 `64`） | DataFusion `/sql/query` 最大并发在途查询数（`tokio::sync::Semaphore` 限流） |
| `FOUNDRY_KERNEL_SQL_MAX_BYTES` | `134217728`（128 MiB） | DataFusion 单条 SQL 查询内存上限 |
| `FOUNDRY_KERNEL_SQL_GLOBAL_MAX_BYTES` | `536870912`（512 MiB） | DataFusion 进程级共享 SQL 内存预算上限（与单查询预算共同组成 `LayeredMemoryPool`） |
| `FOUNDRY_DB_LOCK_TIMEOUT_MS` | `2000` | PostgreSQL 会话级默认 `lock_timeout`（毫秒），省去事务内 `SET LOCAL` RTT |
| `FOUNDRY_READ_REPLICA_CONSISTENCY` | `strong` | 只读副本一致性级别：默认 `strong`（查主库 `pg_current_wal_lsn()` 保证跨进程新鲜度并缓存 `storage_identity`）；设为 `causal` 时显式启用免主库探测的进程内按 owner 因果写水位路由 |
| `FOUNDRY_TASK_REAP_INTERVAL_MS` | `5000` | Worker 后台独立回收 dead-letter 任务的轮询间隔（毫秒） |
| `FOUNDRY_SEMANTIC_INDEX_CONCURRENCY` | `6` | `SemanticSearch` 并发嵌入上限（最大 `16`） |
| `FOUNDRY_PROVIDER_RESILIENCE` | 空（不限流/不熔断） | JSON 配置按供应商/租户隔离的 Bulkhead 并发上限、断路器、`Retry-After` 与只读对账豁免 |
| `FOUNDRY_METRICS_ENABLED` | `false` | 为 `true` 时在 Gateway 挂载 Prometheus `/metrics` 端点（默认关闭） |
| `FOUNDRY_METRICS_REQUIRE_AUTH` | `false` | 为 `true` 时将 `/metrics` 置于 Bearer 鉴权中间件之后 |
| `FOUNDRY_METRICS_PATH` | `/metrics` | Gateway 挂载指标端点的自定义路径（须以 `/` 开头） |
| `FOUNDRY_AIFDE_URL` | 空（未启用） | 工作台同源 AI FDE 代理（`/workbench/aifde/*`）指向的上游 MDN-Agents 服务基地址 |
| `FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID` | 沿用 `FOUNDRY_AIFDE_DEFAULT_MCP_SERVER_ID` | 可选的 AIP Evolve 专用 MCP 服务 UUID。固定演进运行的目标，聊天与提案仍使用原默认服务。显式空值或格式错误将阻止演进请求。 |
| `FOUNDRY_AIFDE_EVOLVE_TOKEN` | 空 | 可选的独立 Bearer 令牌原值，仅用于演进运行和专用目录。必须与普通操作令牌及审批令牌不同。 |
| `FOUNDRY_AIFDE_EVOLVE_CLIENT_ID` | 空 | 仅允许服务端已验证的对应客户端使用独立演进令牌。同一 owner 的其他客户端无权使用。两项须同时设置且指定有效的专用 MCP，否则演进不可用。设置任一配对项即禁止通过工作台的 `/eval/datasets` 和 `/packs` 读取原始列表。配对模式通过 `GET /api/evolve/catalog` 加载评估数据集与技能包摘要，无需向用户授予管理员权限。 |
| `FOUNDRY_AIFDE_TOKEN` | 空 | 同源 AI FDE 代理调用上游操作端点的 Bearer 令牌（服务端注入，不暴露给浏览器） |
| `FOUNDRY_AIFDE_REVIEWER_TOKEN` | 空 | 可选独立审阅人 Bearer 令牌，用于双身份审批闭环 |
| `FOUNDRY_LICENSE_REQUIRED` | `false` | 为 `1`/`true` 时启用 fail-closed 离线 Ed25519 商业许可证门禁（可配合 `FOUNDRY_LICENSE_FILE` / `FOUNDRY_LICENSE_JSON`、`FOUNDRY_LICENSE_PUBLIC_KEY` / `FOUNDRY_LICENSE_KEYRING` 与 `FOUNDRY_LICENSE_STRICT_ENTITLEMENTS`） |
| `FOUNDRY_MEMBER_COLLAB_ORG_PREFIXES` | `coord_,pair_,trip_` | 消费者 `memberAccess` 令牌允许保留的协作组织 ID 命名空间白名单前缀（逗号分隔，须以 `_` 结尾；设为空串则全部禁用） |
| `FOUNDRY_PARQUET_BATCH_BIN` | 自动探测 `eigos-parquet-batch` | 原生 Rust DataFusion 流式 Parquet 探测/扫描与核外批处理 SQL 执行器二进制路径 |
| `FOUNDRY_PARQUET_MAX_FILE_BYTES` | `1073741824`（1 GiB，上限 16 GiB） | 原生流式模式下允许采集/读取的单个 Parquet 文件字节上限（无原生二进制回退 JS 时为 64 MiB） |
| `FOUNDRY_PARQUET_MAX_ROWS` | `5000000`（上限 5000 万） | 原生流式模式下允许扫描的单个 Parquet 物理行数上限 |
| `FOUNDRY_BATCH_MEMORY_LIMIT_BYTES` | `536870912`（512 MiB） | `eigos-parquet-batch` 单次核外 DataFusion 批处理 SQL 内存池上限（超出自动经 `FairSpillPool` 溢写临时磁盘） |
| `FOUNDRY_PIPELINE_DATAFUSION_MIN_ROWS` | `5000` | `executionEngine: 'auto'` 时自动将兼容声明式线性管道与多节点 DAG 管道（含 `Dataset` 列式 Parquet 输入）下推至原生 DataFusion 执行的输入行数阈值 |
| `FOUNDRY_BALLISTA_ENDPOINTS` | 空（未启用） | 分布式 Staged SQL 工作节点地址列表（逗号分隔，支持私有作用域、`org:<id>` 组织共享图谱与 `shared:public` 目录及 `FBW1` 零 Base64 二进制帧传输） |
| `FOUNDRY_BALLISTA_AUTH_TOKEN` | 空 | Foundry 与 `eigos-ballista-worker` 节点间通信的常量时间校验 Bearer 令牌 |
| `FOUNDRY_BALLISTA_STORAGE_DIR` | 回退 `FOUNDRY_PIPELINE_SNAPSHOT_DIR` | 分布式 Staged SQL 的本地 MVCC Parquet 输入目录与多分区结果暂存根目录 |
| `FOUNDRY_BALLISTA_JOB_TTL_SECONDS` | `3600` | `eigos-ballista-worker` 终态作业临时目录自动后台回收 TTL（秒） |
| `FOUNDRY_STAGED_SQL_REAP_INTERVAL_MS` | `60000` | Worker 后台自动回收过期 Staged SQL 结果、快照与终态作业的巡检间隔（毫秒） |
| `FOUNDRY_BLOB_STORE_DRIVER` | `local` | 统一对象存储驱动：`local`（本地文件系统）或 `s3` / `oss` / `minio`（零 SDK 原生 AWS SigV4 HTTP 客户端，配合 `FOUNDRY_BLOB_S3_ENDPOINT`、`FOUNDRY_BLOB_S3_BUCKET`、`FOUNDRY_BLOB_S3_REGION`、`FOUNDRY_BLOB_S3_ACCESS_KEY_ID`、`FOUNDRY_BLOB_S3_SECRET_ACCESS_KEY`） |
| `FOUNDRY_DATASET_STORAGE_BACKEND` | `auto` | 版本化 `Datasets` 行存储后端：`auto`（默认将 `SNAPSHOT`/`APPEND`/分支合并存储为列式 Zstd Parquet Blob）、`parquet` 或 `postgres_rows` |
| `FOUNDRY_INDEX_BATCH_COALESCE_MAX` | `32` | `Indexing` 单次事务自动合并同一流连续 `mode='batch'` 待应用批次的最大事务数（单次上限 50,000 行） |
