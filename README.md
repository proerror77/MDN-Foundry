# MDN Foundry

MDN Foundry（当前稳定版本 **`v0.18.0`**）是 **MDN 平台**的数据面 Ontology 引擎、Operate 模式浏览器工作台、原生 Rust 执行器与 TypeScript SDK（`@mdn-foundry/engine` / `@mdn-foundry/sdk`）。每个客户安装独立管理身份、PostgreSQL Schema、队列、投影、模型与权限边界，无需维护仓库外引擎补丁即可直接承接业务 Solution。

## MDN 平台三仓定位与 Solution 生态

| 层次 | 仓库 / 形态 | 职责边界 |
| --- | --- | --- |
| **数据面引擎与工作台** | **[MDN-Foundry](https://github.com/proerror77/MDN-Foundry)**（本仓库） | Ontology 运行时、Operate 模式工作台、Rust Query Kernel（Apache DataFusion 56）、Wasmtime Function Host、D1 数据集成管道、D2 变更治理门禁、D4a Solution 封装与 `@mdn-foundry/sdk` |
| **控制面与舰队交付** | **[MDN-Apollo](https://github.com/proerror77/MDN-Apollo)** | 跨客户 Fleet Registry、部署控制器、发布通道、召回治理与签名遥测上报 |
| **AIP 与受治理智能体** | **[MDN-Agents](https://github.com/proerror77/MDN-Agents)** | 受权限与数据密级约束的 Agent 运行时、变更订阅会话桥接与 Evolve 评测闭环，经 MCP / HTTP / A2A 调用 Foundry |
| **独立业务 Solution 仓库** | `Forge` · [monday-foundry-solution](https://github.com/proerror77/monday-foundry-solution) · [EIGOS](https://github.com/proerror77/eigos) | 锁定已验证的 Foundry / Apollo / Agents 发行版与内容摘要，独立维护各自领域 Ontology、连接器、Workshop 业务视图与验收测试 |

## 核心能力（`v0.18.0` 现网基线）

- **Operate 模式 Ontology 工作台与零 SVG Canvas 可视化套件（`/workbench/`）**：
  - 高精度浅色运营界面，配备 3 组图标侧边栏（**业务工作区** / **分析与推演** / **建模与治理**，共 13 个功能视图）、52px 紧凑顶栏与 `/workbench/` HTML `Cache-Control: no-store` + 版本化静态资源 `immutable` 缓存；内置声明式 Workshop「业务应用」（`SolutionPackage.views`），提供应用卡片首页、并行可点击顶部 KPI 条、主从分栏对象检视器、`修订 N` 展示与 `expectedRevision` 自动预填。
  - **零 SVG 60fps HiDPI Canvas 本体关系图谱（`graph-canvas.js`）**：全面驱动「本体建模」Schema 网络图与「关系与模拟」对象关系图（力导向 / 环形 / 分层布局、缩放拖拽、1 跳聚光高亮、搜索飞入），配合服务端有界 `explore_graph`（`truncate=true`）优雅处理大规模邻域。
  - **可视化管道编排器（Visual Pipeline Builder，`pipeline-builder.js`）**：在「数据管道」提供 `管道总览` 与 `可视化编排器` 双模式，以左至右零 SVG Canvas DAG 可视化多源输入（含 `join` 多入边）、全部 7 类原生变换（`map_fields` / `normalize` / `filter` / `join` / `deduplicate` / `split` / `wasm_row_transform`）、全部 7 类 Data Expectations 质量门禁与目标输出；支持右侧节点结构化配置、连接 Schema 探测、字段血缘高亮（`trace_property_lineage`），以及无副作用 `preview_pipeline` 实时行数叠加与底部「输出预览行 / 被隔离行 / 期望校验汇总」可折叠抽屉。
  - **零 SVG Canvas Machinery 流程分析图（`machinery.js`）**：以 HiDPI Canvas 替代静态 SVG 渲染实际运行态 vs 参考流程模型对比，直观标注 SLA 滞留超时告警、1 跳路径聚光与右侧下一步动作（Next-Action）检视器。
  - **受治理右侧 AI FDE 协同抽屉与同源代理（`ai-fde-drawer.js` / `/workbench/aifde/*`）**：内置可折叠 AI FDE 协同抽屉与同源 Gateway 代理（`apps/gateway/workbench-aifde-proxy.ts`，支持 `FOUNDRY_AIFDE_URL` / `FOUNDRY_AIFDE_TOKEN` / `FOUNDRY_AIFDE_REVIEWER_TOKEN`），支持受双身份审批治理的提案起草/审阅、会话协作以及 CSV / JSON / 文档拖拽导入与上下文附加。
- **FDE 自助数据导入向导**：在「数据管道」提供 4 步「一键导入数据」向导与结构化「新建数据连接」表单，配合受 RBAC 与字节上限（默认 10 MiB）保护的 `POST /ontology/pipeline-uploads` 暂存接口、声明式 `map_fields` 字段映射（防原型链污染、自动去重、类型转换与列级血缘）以及无副作用草稿态 `preview_pipeline`，一键完成 CSV / JSON / NDJSON 上传或外部连接探测、预览、隔离行排查与受治理入湖。
- **DataFusion Rust Query Kernel（`eigos-kernel`）**：基于 Apache DataFusion 56 为 Ontology SQL（`POST /sql/query`、Gateway/MCP/SDK、声明式 `ontology_sql` Functions 与 Workbench SQL Studio）提供每请求隔离执行、预查询行列 Marking 脱敏、有界 SQL 并发信号量（`FOUNDRY_KERNEL_SQL_MAX_CONCURRENCY`，默认 `8`）、全局与单查询双层内存池（`LayeredMemoryPool`）及严格的 owner / Organization / shared 作用域隔离。
- **零补丁 `env-compat` 与原生 Schema 支持**：一等支持 `FOUNDRY_*` / `MDN_FOUNDRY_*` / `EIGOS_*` 环境变量（严格优先级 `FOUNDRY_* > MDN_FOUNDRY_* > EIGOS_*`）及双前缀 HTTP/MCP 请求头（`X-Foundry-MCP-Request-Id` / `X-EIGOS-MCP-Request-Id`），并在数据库层原生放行 `foundry*` 与 `eigos*` 命名规范的 PostgreSQL Schema，消除下游 Solution 的仓库外补丁。
- **多租户安全与运行时韧性（Wave 1–2 加固）**：
  - 全链路异步 `actor_owner` 传播（在线扩展迁移 `ASYNC_ACTOR_OWNER_MIGRATION` 覆盖 `action_effects`、`object_rules`、`workflow_runs`）与 44 张租户受保护表的 PostgreSQL 严格 RLS（含 `object_views` / `object_sets`）；
  - 策略绑定对象（`object_policies` / `markingsProperty`）的元数据与血缘鉴权加固（`Access.readMetadata`、`trace_object_lineage`、`trace_property_lineage` 及只读服务族）；
  - `_uploads/` 孤儿暂存文件 TTL 自动清理（默认 24 小时）、`wasm_row_transform` 超时熔断（默认 30 秒）、以及 Worker / Indexer 独立循环指数退避与 `pipelineSync` 专用调度通道。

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
