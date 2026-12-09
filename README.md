# MDN Foundry

MDN Foundry（当前稳定版本 **`v0.20.0`**）是 **MDN 平台**的数据面 Ontology 引擎、Operate 模式浏览器工作台、原生 Rust 执行器与 TypeScript SDK（`@mdn-foundry/engine` / `@mdn-foundry/sdk`）。每个客户安装独立管理身份、PostgreSQL Schema、队列、投影、模型与权限边界，无需维护仓库外引擎补丁即可直接承接业务 Solution。

## MDN 平台三仓定位与 Solution 生态

| 层次 | 仓库 / 形态 | 职责边界 |
| --- | --- | --- |
| **数据面引擎与工作台** | **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)**（本仓库） | Ontology 运行时、Operate 模式工作台、Rust Query Kernel（Apache DataFusion 56）、Wasmtime Function Host、D1 数据集成管道、D2 变更治理门禁、D4a Solution 封装与 `@mdn-foundry/sdk` |
| **控制面与舰队交付** | **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)** | 跨客户 Fleet Registry、部署控制器、发布通道、召回治理与签名遥测上报 |
| **AIP 与受治理智能体** | **[MDN-Agents](https://github.com/proerror77/MDN-Agents)** | 受权限与数据密级约束的 Agent 运行时、变更订阅会话桥接与 Evolve 评测闭环，经 MCP / HTTP / A2A 调用 Foundry |
| **独立业务 Solution 仓库** | `Forge` · [monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution) · [EIGOS](https://github.com/proerror77/eigos) | 锁定已验证的 Foundry / Apollo / Agents 发行版与内容摘要，独立维护各自领域 Ontology、连接器、Workshop 业务视图与验收测试 |

## 核心能力（`v0.20.0` 现网基线）

- **Operate 模式 Ontology 工作台、Precision Daylight V2 与零 SVG Canvas 套件（`/workbench/`）**：
  - 高精度 Precision Daylight V2 浅色运营界面，配备自动防挤压侧边栏、3 组图标导航（**业务工作区** / **分析与推演** / **建模与治理**，共 13 个功能视图）、52px 紧凑顶栏与 `/workbench/` HTML `Cache-Control: no-store` + 版本化静态资源 `immutable` 预压缩（`br`/`gzip` + `<link rel="modulepreload">`）；内置声明式 Workshop「业务应用」（`SolutionPackage.views`）与 360° 对象视图关键关联提升，提供应用卡片首页、并行可点击顶部 KPI 条、主从分栏对象检视器、`修订 N` 展示与 `expectedRevision` 自动预填。
  - **200× 前端性能与导航重构（`perf-cache.js`、`command-palette.js`、`core.js`）**：按发布版本隔离的 SWR（Stale-While-Revalidate）瞬切缓存 + 悬停/空闲预取 + 切换竞态 `AbortController`；全局 `⌘P` / `Ctrl+P` 跨视图/类型/对象快速跳转命令面板（保留 `⌘K` 专供 AI FDE）；60fps 虚拟滚动表格、100ms 防抖本地即时筛选与骨架屏占位，全程零 `<svg>`、零 `innerHTML`。
  - **零 SVG 60fps 空间索引 Canvas 图谱与可视化套件（`graph-canvas.js`、`pipeline-builder.js`、`machinery.js`）**：`graph-canvas.js` 升级 O(1) 空间哈希网格命中测试、视口视锥裁剪与多级细节（LOD），驱动「本体建模」Schema 网络图与「关系与模拟」对象关系图（配合服务端有界 `explore_graph`）；「数据管道」内置 `管道总览` / `可视化编排器 (Pipeline Builder)` Canvas DAG（7 类变换、7 类 Data Expectations、实时预览行数、隔离行抽屉与字段血缘高亮）；「流程运行 / 规则与监测」采用零 SVG Canvas Machinery 流程分析图（SLA 滞留超时告警与下一步动作检视）。
  - **Palantir 对齐 AI FDE、耐久应用 Outbox 与四眼治理闭环（`ai-fde-drawer.js` / `workbench-aifde-proxy.ts` / `aifde-apply-outbox.ts`）**：支持 `data_integration`、`ontology_editing`、`governance_triage`、`exploration`、`functions_editing`、`workshop_builder` 与 `ontology_assistant` 模式并强制本体作用域隔离；内置结构化 Diff 审阅视图、耐久应用 Outbox 与可信 `CandidateBundle` 四眼审批执行，服务端通过同源 `/workbench/aifde/*` 代理注入令牌，零客户端凭据泄露。
- **不可变 ML 模型生命周期注册表、预测结果溯源与闭环治理（`compute-registry.ts`、`candidate-bundles.ts`）**：
  - 原生提供训练运行（`ml_training_runs`）、不可变模型制品（`ml_model_artifacts`）、端点模型绑定与原子回滚（`ml_endpoint_model_bindings`）及预测结果溯源（`ml_prediction_outcomes`），支持可调用函数绑定与 ML 计算桥接；
  - 集成 `CandidateBundle` ML 四眼治理门禁、两阶段重载校验、结果漂移汇总（outcome drift summary）及在线升级 Schema / RLS / GRANT / TRUNCATE 触发器对等补齐。
- **成员协作组织作用域、认证加固与策略空安全（`access.ts`、`organizations.ts`、`security.ts`）**：
  - 在严格保持 `memberAccess` 消费者令牌与运维组织（`acme`/`monday`/`ops` 等）、安全组及 Marking 隔离的前提下，开放白名单命名空间（默认 `coord_`、`pair_`、`trip_`，可通过 `FOUNDRY_MEMBER_COLLAB_ORG_PREFIXES` 配置）的协作组织读写、原生 PSP 属性隐藏与 PostgreSQL `FORCE ROW LEVEL SECURITY` 隔离；
  - 修复 `Access.cellSql` 及邻近属性策略查询在 `object_policies` 缺省 `properties` / `all` / `any` 时的空值异常，并支持多本体共宿时的按本体 `runtimeId` 解耦。
- **后端 200× 性能引擎、DataFusion Rust Query Kernel 与商业交付保护**：
  - 批量图遍历 `Objects.followBatch` / `Applications.graph`（`links_type_from` / `links_type_to` 复合索引）、零依赖原生 `br`/`gzip` 压缩、安全绑定 `ETag`/`304` 与 5 秒 TTL 热点读缓存；
  - 消除 `object_rules` 空闲轮询 `UPDATE` 抖动并拆分两阶段发布锁（零阻塞 `Metadata.activate({ online: true })`），同时加固在线 `createIndexConcurrently` 的 `55P03` 重试与无效索引（`indisvalid = false`）自动重建校验；
  - `eigos-kernel`（Apache DataFusion 56，已拆分 `eigos-kernel-core`）升级 R-tree 直接空间采样、计划驱动 SQL `read_stats`、单遍 `/query` 与 O(B) 时序聚合，保持每请求隔离、预查询行列 Marking 脱敏与双层内存池（`LayeredMemoryPool`）；
  - `npm run pack:commercial` 三层商业交付保护（单文件 / V8 字节码 / Node SEA、distroless `deploy/Dockerfile.commercial`、离线 Ed25519 License Gate 与内存态 WASM 优先 Solution 加载器，详见 [商业封装、离线授权与制品保护](docs/commercial-packaging.md)）；一等支持 `FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*` 环境变量与 `foundry*` / `eigos*` PostgreSQL Schema。

## 构建与本地验证

使用 Node `22.22.3`（`>=22.13.0`）。在本仓库执行：

```sh
npm ci
npm run check
npm run build
npm test
```

测试使用私有的临时 PostgreSQL 17。执行 `npm run pack:release` 可在 `dist/packs/` 生成 Engine、SDK、原生源码包及 `manifest.json` 内容摘要。原生查询内核与 WASM 执行器分别从 `kernel/`、`function-host/` 按 `Cargo.lock` 构建。

宿主入口为 `node dist/engine/apps/engine.js`。通过 `FOUNDRY_SOLUTION_MANIFEST`（兼容旧名 `EIGOS_SOLUTION_MANIFEST`）指定可信安装清单，可执行 `check`、`initialize`、`upgrade`、`publish`、`gateway`、`worker`、`indexer`、`prune-delivery-artifacts`、`grant-modeler`、`grant-reviewer` 等子命令。客户端通过 SDK、HTTP、MCP 或 A2A 统一走同一 Principal 与权限校验路径。

## 文档索引

- [产品架构、Palantir 对照与运行时配置](docs/architecture.md)
- [数据集成（D1）、变更门禁（D2）、Solution 交付（D4a）与自助导入](docs/delivery-platform.md)
- [Query Kernel、DataFusion SQL 与有界前沿](docs/query-frontiers.md)
- [Foundry 制品分发与 MDN Apollo 控制面](docs/deployment.md)
- [商业封装、离线授权与制品保护](docs/commercial-packaging.md)
- [并发编辑、资源预留与压测预算](docs/platform-concurrency.md)
- [模型出口与流式组件验收](docs/component-functions.md)
- [已发布 Scenarios 与推演](docs/scenarios.md)
- [动态感知本体架构蓝图（P1–P5）](docs/dynamic-perception-ontology.md)
- [规模化设计](docs/scaling.md)

## 安装 Ontology 工作台

`@mdn-foundry/engine` npm 包内置 Operate 模式浏览器工作台。为客户提供安装清单与初始定义，设置 `DATABASE_URL` 和绝对路径 `FOUNDRY_SOLUTION_MANIFEST`（兼容 `EIGOS_SOLUTION_MANIFEST`）。使用安装包内的 `node node_modules/@mdn-foundry/engine/apps/engine.js` 依次执行 `initialize`、`publish`，然后运行 `gateway`，访问同一 Gateway 的 `/workbench/`。工作台复用清单中的 Ontology，并通过 Gateway 原有权限、定义分支、数据管道与发布接口工作；`@mdn-foundry/sdk` 连接同一地址。

配置客户 JWT issuer、audience 和 JWKS。若身份服务支持设备登录流程，可设置 `OAUTH_WORKBENCH_CLIENT_ID`，也可使用已有访问令牌登录。两个独立账号均需 `ontology:read ontology:write` scopes。部署管理员根据 `/identity` 返回的 owner 分别执行 `grant-modeler <owner>` 和 `grant-reviewer <owner>`：前者可编辑和准备提案，后者可审阅并激活。

需要在工作台持续维护定义的安装，可在清单中设置 `"allowReviewedDefinitions": true`。重启时引擎核对活动发布是否源自清单中固定的定义，沿途每次变更均须具备独立审阅、合并记录且实现绑定匹配；省略此选项时，每次启动要求精确匹配清单定义摘要。

## 商业授权

本项目采用专有授权。未经仓库所有者（proerror77）事先书面同意，禁止将本项目的自有软件用于任何商业用途，包括企业商业运营、收费产品、托管服务和客户交付。[许可声明](LICENSE) · [联系仓库所有者](https://github.com/proerror77)
