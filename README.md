# MDN Foundry

MDN Foundry（当前稳定版本 **`v0.19.0`**）是 **MDN 平台**的数据面 Ontology 引擎、Operate 模式浏览器工作台、原生 Rust 执行器与 TypeScript SDK（`@mdn-foundry/engine` / `@mdn-foundry/sdk`）。每个客户安装独立管理身份、PostgreSQL Schema、队列、投影、模型与权限边界，无需维护仓库外引擎补丁即可直接承接业务 Solution。

## MDN 平台三仓定位与 Solution 生态

| 层次 | 仓库 / 形态 | 职责边界 |
| --- | --- | --- |
| **数据面引擎与工作台** | **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)**（本仓库） | Ontology 运行时、Operate 模式工作台、Rust Query Kernel（Apache DataFusion 56）、Wasmtime Function Host、D1 数据集成管道、D2 变更治理门禁、D4a Solution 封装与 `@mdn-foundry/sdk` |
| **控制面与舰队交付** | **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)** | 跨客户 Fleet Registry、部署控制器、发布通道、召回治理与签名遥测上报 |
| **AIP 与受治理智能体** | **[MDN-Agents](https://github.com/proerror77/MDN-Agents)** | 受权限与数据密级约束的 Agent 运行时、变更订阅会话桥接与 Evolve 评测闭环，经 MCP / HTTP / A2A 调用 Foundry |
| **独立业务 Solution 仓库** | `Forge` · [monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution) · [EIGOS](https://github.com/proerror77/eigos) | 锁定已验证的 Foundry / Apollo / Agents 发行版与内容摘要，独立维护各自领域 Ontology、连接器、Workshop 业务视图与验收测试 |

## 核心能力（`v0.19.0` 现网基线）

- **Operate 模式 Ontology 工作台、200× 前端交互体验与零 SVG Canvas 套件（`/workbench/`）**：
  - 高精度浅色运营界面，配备 3 组图标侧边栏（**业务工作区** / **分析与推演** / **建模与治理**，共 13 个功能视图）、52px 紧凑顶栏与 `/workbench/` HTML `Cache-Control: no-store` + 版本化静态资源 `immutable` 预压缩（`br`/`gzip` + `<link rel="modulepreload">`）；内置声明式 Workshop「业务应用」（`SolutionPackage.views`），提供应用卡片首页、并行可点击顶部 KPI 条、主从分栏对象检视器、`修订 N` 展示与 `expectedRevision` 自动预填。
  - **200× 前端性能与导航重构（`perf-cache.js`、`command-palette.js`、`core.js`）**：按发布版本隔离的 SWR（Stale-While-Revalidate）瞬切缓存 + 悬停/空闲预取 + 切换竞态 `AbortController`；全局 `⌘P` / `Ctrl+P` 跨视图/类型/对象快速跳转命令面板（保留 `⌘K` 专供 AI FDE）；60fps 虚拟滚动表格、100ms 防抖本地即时筛选与骨架屏占位，全程零 `<svg>`、零 `innerHTML`。
  - **零 SVG 60fps 空间索引 Canvas 图谱与可视化套件（`graph-canvas.js`、`pipeline-builder.js`、`machinery.js`）**：`graph-canvas.js` 升级 O(1) 空间哈希网格命中测试、视口视锥裁剪与多级细节（LOD），驱动「本体建模」Schema 网络图与「关系与模拟」对象关系图（配合服务端有界 `explore_graph`）；「数据管道」内置 `管道总览` / `可视化编排器 (Pipeline Builder)` Canvas DAG（7 类变换、7 类 Data Expectations、实时预览行数、隔离行抽屉与字段血缘高亮）；「流程运行 / 规则与监测」采用零 SVG Canvas Machinery 流程分析图（SLA 滞留超时告警与下一步动作检视）。
  - **Palantir 对齐 6 模式 AI FDE 与四眼受治理执行闭环（`ai-fde-drawer.js` / `workbench-aifde-proxy.ts`）**：内置 6 大专业模式——`data_integration`（自动纠错循环 + 一键移交 Pipeline Builder）、`ontology_editing`（隔离分支提案循环）、`governance_triage`、`exploration`、`functions_editing`（隔离 `node:vm` 沙盒实测闭环）、`workshop_builder`（实时视图预览与契约校验）——配合结构化 Diff 审阅视图与 6 点 fail-closed 防 TOCTOU 双身份四眼审批执行，服务端通过同源 `/workbench/aifde/*` 代理注入令牌，零客户端凭据泄露。
- **后端 200× 性能引擎（`objects.ts`、`applications.ts`、`http-compression.ts`、`services.ts`）**：
  - 批量图遍历 `Objects.followBatch` 与 `Applications.graph` 搭配 `links_type_from` / `links_type_to` 复合索引消除 N+1 逐跳往返；
  - 零依赖原生 `node:zlib` `br` / `gzip` HTTP 响应压缩与 Workbench 构建时静态资产预压缩；
  - 权限与上下文绑定的 `/ontology` 与 `raw_definition` 预压缩 `ETag` / `304` 响应缓存、提交水位标记 + 5 秒跨进程 TTL 热点读缓存，以及非阻塞 `eigos-kernel` 启动预热。
- **商业封装、离线授权与三层制品保护（Layers 1–3）**：
  - `npm run pack:commercial` 支持单文件打包、V8 字节码与 Node SEA 单可执行体交付、Workbench 资源压缩、distroless `deploy/Dockerfile.commercial` 与去符号 / thin-LTO 原生 Rust 二进制；
  - 可选 fail-closed 离线 Ed25519 商业许可证门禁（`apps/gateway/license-gate.ts`，由 `FOUNDRY_LICENSE_*` 控制）与内存态 WASM 优先封装 Solution 加载器（`apps/gateway/sealed-bundle.ts`），详见 [商业封装、离线授权与制品保护](docs/commercial-packaging.md)。
- **认证、会话与运行时安全加固**：强化会话隔离、组织 `memberAccess` 权限边界、工作台登录防 DoS 限流、提交监听器 `ref/unref` 生命周期收口、HSTS 响应头与规范 `.well-known` 404 处理；延续全链路异步 `actor_owner` 传播与 44 张租户受保护表的 PostgreSQL 严格 RLS、策略绑定对象元数据/血缘鉴权加固、`_uploads/` 24h TTL 自动清理、`wasm_row_transform` 超时熔断及 Worker / Indexer 独立通道退避守护。
- **DataFusion Rust Query Kernel（`eigos-kernel`）与 FDE 自助数据集成**：基于 Apache DataFusion 56 为 Ontology SQL 提供每请求隔离执行、预查询行列 Marking 脱敏、并发信号量与双层内存池（`LayeredMemoryPool`）；「数据管道」提供 4 步一键导入向导与受 RBAC 保护的 `POST /ontology/pipeline-uploads` 暂存接口；一等支持 `FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*` 环境变量与 `foundry*` / `eigos*` PostgreSQL Schema，消除下游 Solution 仓库外补丁。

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
