# MDN Man Do Nothing Foundry 产品架构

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
| Ontology 与 Object Backend | Object、Property、Link、Interface、Object Set，定义准备（键集分页流式拷贝）与激活，权限过滤（`security_epoch` 版本化快照缓存）、默认强一致跨进程新鲜度只读副本路由（可选 `causal` 因果水位模式）与投影查询 | Engine 和 [Query Kernel](query-frontiers.md)。模块化 Rust 内核（`kernel/src/`）按 owner 分区存储、直接读取 Arrow 列并维护有界 PG 连接池与内存预算。[Object Backend](https://www.palantir.com/docs/foundry/object-backend/overview/) |
| Functions 与 Action Types | 带版本和资源限制的异步 WASM 计算（计算槽与回调 I/O 解耦、Keep-Alive 回调池与 LRU/Singleflight 缓存）、Action 提交条件、原子业务编辑、外部操作身份、供应商韧性治理与回读 | Engine 和 Function Host（`function-host/src/`）。连接器及具体业务规则由业务包实现。[Action Types](https://www.palantir.com/docs/foundry/action-types/overview/) |
| Automate、Machinery、Scenario | 已提交变化唤醒、流程状态及转换、隔离拟议编辑和审阅 | Engine。规则和流程定义随客户 Ontology 发布。任务、观察游标、候选变更均在客户环境内。[Automate](https://www.palantir.com/docs/foundry/automate/overview/) · [Machinery](https://www.palantir.com/docs/foundry/machinery/overview/) · [Scenario](https://www.palantir.com/docs/foundry/ontology/overview-ontology-scenario/) |
| AIP 的受治理工具访问 | AgentDriver 在同一 Principal 和数据可见范围内调用查询、Function 和 Action。确定性调用可跳过模型 | Agent、Worker 与 Gateway 属于 Engine。模型供应商、账号和业务提示由安装或业务包提供。[AIP](https://www.palantir.com/docs/foundry/aip/overview/) |
| OSDK 和 Developer Console | 公共 TypeScript 客户端、PA 任务生命周期、从定义生成业务类型。客户端选择安装地址和凭据 | SDK 单独发包。应用消费自己的类型包，服务端每次执行仍复核权限。应用资源选择和 SDK 发布当前通过代码与构建工具完成。[OSDK](https://www.palantir.com/docs/foundry/ontology-sdk/overview/) · [应用限制](https://www.palantir.com/docs/foundry/developer-console/application-restrictions) |
| Apollo 的按环境交付 | 固定 Engine、Solution、数据库、原生协议和内容摘要，记录安装身份、发布和验证回执 | Foundry 产出核心制品，EIGOS 组装自己的 VM 配置。每个客户独立升级。集中式发布控制台属于后续产品范围。[Apollo](https://www.palantir.com/docs/apollo/core/overview/) |
| Organizations 与共享对象图谱（`0.9.0+`） | `organizations`、`organization_members`（`viewer`/`editor`/`admin`）、`org:<id>` 与 `shared:public` 作用域；38 张租户受保护表统一启用 PostgreSQL 严格 `eigos_owner_isolation` RLS；原地增量发布与跨作用域链接 | Engine、Gateway（`_organization`）、Query Kernel v4 与 Workbench（`组织与协作`）。详见 [数据集成与交付平台](delivery-platform.md) |
| Data Connection、Pipeline Builder 与 Lineage（`0.10.0+`） | `file_csv` / `file_parquet` / `postgres_readonly` / `http_json`（SSRF 保护）只读连接、SHA-256 不可变快照、声明式管道与 Data Expectations、行级隔离重放、字段血缘追溯、`PipelineSyncScheduler` 周期增量同步 | Engine（`data-connections.ts`、`pipelines.ts`、`pipeline-sync.ts`）、Worker、Gateway HTTP/MCP、SDK 与 Workbench（`数据管道`）。详见 [数据集成与交付平台](delivery-platform.md) |
| Candidate Bundles、跨层影响分析与 Solution 封装（`0.10.0+`） | 跨层 `analyzeImpact`、历史快照双跑 `compareSampleBuilds`、`CandidateBundle` 与 `Metadata.activate` 同步门禁、参数化 `SolutionPackage` / 客户 Overlay 与 `SolutionInstaller`、跨系统 `execution_trace` 关联、`DeliveryArtifactRetention` 留存清理 | Engine（`candidate-bundles.ts`、`solution-packages.ts`、`log-retention.ts`）、Gateway HTTP/MCP、SDK 与 Workbench（`变更与门禁`）。详见 [数据集成与交付平台](delivery-platform.md) |

## 仓库与版本

本仓库维护公共引擎、原生执行器和 SDK。业务项目锁定发行版本与摘要，维护自己的定义、连接器、UI 和适配。EIGOS 负责食衣住行、个人 PA、朋友 PA 协作规则和生活服务验收。其他客户的连接器或数据由各自的项目维护。

SDK 版本、业务定义摘要和安装的活动发布分别记录。同一业务类型包可连接两个兼容安装，不假设两者共享 release 或 projection ID。部署更新保留新旧定义兼容检查及独立的用户授权。跨 PA 通信只传递已授权请求和答复，接收方在自己的环境判断是否承接；真实第三方 PA 的跨环境往返属于单独的业务验收。

## 规模化、可观测性与动态感知演进

- [规模化设计](scaling.md) 给出按瓶颈选择在线分区、跨服务补偿、事件风暴处理、供应商治理和 Agent 分层的方法，以及每项的恢复与验收条件。隔离范围以安装、Ontology、owner 和发布版本为准。
- [动态感知本体架构蓝图（P1–P5）](dynamic-perception-ontology.md) 定义从 `0.4.0` 起对标 Palantir 动态感知本体的五根平台支柱（入站实时推送、Funnel 05.4 中枢统一与增量语义索引、通用决策闭环、Rust DataFusion 时空与双时态引擎、查询内核覆盖收尾与多方网络协议）。

核心运行时底座模块包括：

- **可观测性（`packages/core/metrics.ts` 与 `packages/core/operation-timing.ts`）**：零依赖 Prometheus `0.0.4` 指标注册表与 OTel 风格 `SpanRecorder` 钩子，严格白名单标签与基数上限（不暴露 `owner`、`objectKey` 或关联 ID）；`timeOperation` 与 `recordOperationEvent` 自动汇聚耗时、DB 剖面、`access_cache_hit/miss`、`read_replica_fallback`、`kernel_fallback`、`hot_edit_batch`、`commit_fallback`、`object_lock_wait` 与供应商韧性事件。
- **在线哈希分区（`packages/runtime/online-partition.ts`）**：提供影子分区建表、同事务变更捕获、一致性快照分页回填、增量重放、逐块指纹对账、有界 `lock_timeout` 切换与反向回滚的完整原语。
- **Gateway 与语义索引**：`apps/gateway/host.ts` 与 `packages/runtime/services.ts` 对多 Ontology 服务表及 MCP Schema 实施有界 LRU 缓存与静态 Schema 复用；`packages/runtime/semantic.ts` 以三阶段并发嵌入加单批 `jsonb_to_recordset` upsert 消除 N+1 索引写入。

### 关键运行时环境变量

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `EIGOS_FUNCTION_HOST_SLOTS` | `available_parallelism()`（回退 `2`） | WASM Function Host 并发 CPU 计算槽位数 |
| `EIGOS_FUNCTION_HOST_MAX_CALLS` | `max(slots * 16, 64)` | Function Host 允许的总在途调用数（回调等待期间释放计算槽） |
| `EIGOS_FUNCTION_HOST_COMPONENTS` | `64` | Function Host 内存编译组件 LRU 缓存容量 |
| `EIGOS_KERNEL_MAX_BYTES` | 无上限 | Query Kernel 内存预算上限（字节），超限按 `/load` `507`、`catch_up` `409`、`overlay` `422` 保护并在 `/health` 暴露 `overBudget` |
| `EIGOS_KERNEL_PG_POOL_MAX` | `8` | Query Kernel 异步 PostgreSQL 连接池上限 |
| `EIGOS_DB_LOCK_TIMEOUT_MS` | `2000` | PostgreSQL 会话级默认 `lock_timeout`（毫秒），省去事务内 `SET LOCAL` RTT |
| `EIGOS_READ_REPLICA_CONSISTENCY` | `strong` | 只读副本一致性级别：默认 `strong`（查主库 `pg_current_wal_lsn()` 保证跨进程新鲜度并缓存 `storage_identity`）；设为 `causal` 时显式启用免主库探测的进程内按 owner 因果写水位路由 |
| `EIGOS_TASK_REAP_INTERVAL_MS` | `5000` | Worker 后台独立回收 dead-letter 任务的轮询间隔（毫秒） |
| `EIGOS_SEMANTIC_INDEX_CONCURRENCY` | `6` | `SemanticSearch` 并发嵌入上限（最大 `16`） |
| `EIGOS_PROVIDER_RESILIENCE` | 空（不限流/不熔断） | JSON 配置按供应商/租户隔离的 Bulkhead 并发上限、断路器、`Retry-After` 与只读对账豁免 |
| `EIGOS_METRICS_ENABLED` | `false` | 为 `true` 时在 Gateway 挂载 Prometheus `/metrics` 端点（默认关闭） |
| `EIGOS_METRICS_REQUIRE_AUTH` | `false` | 为 `true` 时将 `/metrics` 置于 Bearer 鉴权中间件之后 |
| `EIGOS_METRICS_PATH` | `/metrics` | Gateway 挂载指标端点的自定义路径（须以 `/` 开头） |
