# 数据集成、跨层发布治理与多客户 Solution 交付（`0.9.0`–`0.20.0`）

本文档记录 MDN Foundry 自 `0.9.0` 至 `0.20.0` 持续演进的共享组织图谱与多租户 RLS（含 `memberAccess` 协作组织作用域）、D1 数据集成、可视化 Pipeline Builder DAG 与 FDE 自助导入、D2 跨层变更治理门禁与不可变 ML 模型生命周期注册表、D4a 参数化 Solution 封装与商业交付保护（Layers 1–3），以及 Precision Daylight V2 Operate 模式零 SVG Canvas 工作台与 AI FDE 耐久四眼治理契约。

---

## 1. Organizations 与共享对象图谱（`0.9.0` / `0.17.1` 加固）

- **数据模型**：`organizations`（`id`, `display_name`, `status: active | suspended`）与 `organization_members`（`viewer | editor | admin`），对象与业务表通过 `owner = 'org:<id>'` 共享分区，公共目录使用 `owner = 'shared:public'`。
- **PostgreSQL 严格 RLS（`packages/runtime/owner-isolation.ts`）**：
  - 44 张租户数据表（42 张核心租户表含 `object_views`、`object_sets`，外加 `materialized_objects`、`materialized_links`）启用 `ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` + 严格（`AS RESTRICTIVE`）策略 `eigos_owner_isolation`（其中 `object_sets` 额外结合 `readers` 实施私有读授权）。
  - 辅助函数 `rls_can_read_scope` / `rls_can_write_scope` 在数据库层校验 `current_setting('eigos.owner')` 及其活跃组织成员角色，阻断跨租户读取与越权写入。
  - 在线扩展迁移 `ASYNC_ACTOR_OWNER_MIGRATION` 为 `action_effects`、`object_rules`、`workflow_runs` 增加可空 `actor_owner` 列，异步执行器（`effects.ts`、`automation.ts`、`machinery-reviews.ts`、`pipeline-sync.ts`）均在 `db.withOwner(actorOwner, ...)` 内恢复调用方身份与组织上下文。
- **Gateway 与 SDK 作用域切换**：
  - 所有 `/ontology/services/:operation` 与 MCP `ontology_*` 工具支持可选参数 `_organization`；MCP `query_ontology`、`apply_ontology_action`、`evaluate_ontology`、`stream_ontology_function` 同步支持可选 `organization` 参数并在模型解析前切换作用域。
  - `@mdn-foundry/sdk` 提供 `new OntologyClient({ ..., organization })` 与 `client.withOrganization(orgId)`。
  - 工作台 `apps/ontology-workbench/organizations.js` 提供侧边栏作用域切换器与成员管理面板。

---

## 2. D1 数据连接、不可变快照、管道与自动增量同步

### 2.1 只读数据连接（`packages/runtime/data-connections.ts`）
支持四类只读外部连接，均受数据源 `ingest_source` 权限、密级标记（`classification`）及 `eigos_owner_isolation` RLS 保护：
- `file_csv` / `file_parquet`：受限于运维配置的 `allowedInputRoots` 根目录（防路径穿越与符号链接逃逸）。Parquet 文件支持预览、构建及按水位流式增量同步：原生 Rust DataFusion 批处理引擎（`eigos-parquet-batch`）启用时全程按 256 KiB 文件块流式校验 SHA-256 与 8,192 行 Arrow Batch 流式扫描（零 V8 整包 Buffer 驻留），默认单文件上限提升至 **1 GiB**（`FOUNDRY_PARQUET_MAX_FILE_BYTES`，最高可配 16 GiB）、**500 万物理行**（`FOUNDRY_PARQUET_MAX_ROWS`），`capture_input_snapshot` 默认单次 `maxRows` 为 50 万行（最高可配 500 万行）；未编译原生二进制时平滑回退至内置 JS 行解码器（64 MiB / 10 万行上限）。支持未压缩、Snappy、Gzip、Brotli、Zstd 和 LZ4；血缘使用从 1 起算的物理行号（如 `parquet:row=2`）；DECIMAL 与超出 JavaScript 安全整数范围的 INT64 使用精确十进制字符串，二进制值使用 Base64。
- **原生 DataFusion 核外批处理下推与批量结果落库（`packages/runtime/pipeline-datafusion.ts`）**：`run_pipeline`、`preview_pipeline` 与管道定义支持 `executionEngine: 'auto' | 'datafusion' | 'in_memory'`（默认 `'auto'` 在输入达 `FOUNDRY_PIPELINE_DATAFUSION_MIN_ROWS=5000` 行且步骤为纯集合变换 `filter` / `map_fields` / `join` / `deduplicate(drop)` / `aggregate` / `window` / `union` 时自动激活），直接由 `eigos-parquet-batch batch-sql` 在有界 `FairSpillPool`（默认 512 MiB + 磁盘 Spill）中核外执行，同时 `quarantined_rows` 与 `pipeline_row_outcomes` 采用 1,000 行多值批量写入消除海量批次 N+1 往返。
- `postgres_readonly`：强制单条只读 `SELECT` / `WITH` 语句（拒绝写关键字与多语句），凭据仅通过 `secretRef` 解析。
- `http_json`：默认强制 HTTPS、禁止内嵌凭据、禁止重定向（`redirect: 'error'`）、DNS 解析校验阻断环回与私网/元数据 IP（SSRF 防护）、支持 `itemsPath` 嵌套数组路径、NDJSON、字节上限与超时控制，并支持 `watermarkParam` / `watermarkToParam` 增量水位查询。

### 2.2 不可变快照与管道执行（`packages/runtime/pipelines.ts`）
- `InputSnapshots.capture` 将抓取结果内容寻址落盘（SHA-256 摘要，不可变），记录 schema 探测与水位区间（`watermark_from` / `watermark_to`）。
- `Pipelines` 支持版本化不可变管道定义（`pipeline_definitions`）、声明式变换步骤（含 `map_fields` 与受 `AbortSignal.timeout` 保护的 `wasm_row_transform`，默认单步超时 `30s`，可配范围 `10ms`–`300s`）、实体解析（`EntityResolution`）与数据质量期望（`Data Expectations`）。
- 每条输入行在 `pipeline_row_outcomes` 中可守恒追踪（`emitted` / `merged` / `dropped` / `quarantined`）；失败行进入 `quarantined_rows`，支持按行 JSON 修补后选择性重放（`replay_quarantined_rows`），同时在 `lineage_edges` 写入完整属性与对象血缘。
- **策略绑定对象的血缘鉴权**：`trace_object_lineage` 通过 `Objects.readStored(ref)` 执行行级 `object_policies` / `markingsProperty` 鉴权（避免无关派生属性触发误报 `403`），并对 `processLogTarget` 与 `hasObjectPolicy` 缺失对象坚持 fail-closed；`trace_property_lineage` 同步校验 `property_security`（`view_property`）与模型数据出口密级。

**全量覆盖。** 管道定义可选 `"fullSyncBehavior": "replace_datasource"`。该管道的完整快照代表当前 owner 下整个目标 datasource 的对象集合。共用一个 datasource 的多个独立供数方应各自使用独立 datasource；同一对象由多个 datasource 提供时，仅撤回本次来源的贡献。省略此配置或使用 `"upsert"` 会保留旧记录，适用于历史管道和追加源。

覆盖使用主输入的采集时间排序。相同采集时间与相同输出可以重试，较早的索引输入不能覆盖后来生效的权威快照。所有输入均须是无水位范围、按 `snapshot` 模式采集的完整快照。旧版快照缺少完整性记录时需要重新采集。存在部分输入、隔离行或失败质量检查时，本次全量构建中止。新建空快照可以撤回该来源的全部贡献。增量和隔离行重放只更新给出的行。覆盖构建提交一笔索引事务，等索引回执为 `applied` 后，可在对象查询中看到结果。

HTTP JSON 来源须另行声明响应中的完整导出标记和全集总行数，例如 `itemsPath: "items", completeExport: { completePath: "export.complete", totalRowsPath: "export.totalRows" }`。只有 HTTP 200、无分段或下一页响应头、导出标记严格为 `true` 且总行数等于实际记录数时，采集回执才可用于权威覆盖。字段含义由上游数据接口约定，末页标记和单页大小不能作为全集证明。普通 HTTP 列表仍可作为追加更新输入。

### 2.3 Worker 周期增量同步（`packages/runtime/pipeline-sync.ts`）
- `pipeline_sync_schedules`（调度表，与 `scheduled_actions`/`tasks` 同属调度域）记录管道周期同步配置、按调度独立持久化的增量水位 `checkpoints`、`claim_token` 租约围栏与退避状态（对 `intervalSeconds > 3600` 的长周期排程同样应用正确指数退避）。
- 通过现有 SDK 的 `service('delete_pipeline_sync_schedule', { pipelineId })` 删除当前作用域的排程。调用者需要 `ontology:write`、作用域写权限和目标数据源的 `ingest_source`。删除成功返回 `{ id, deleted: true }`，同一事务写入 `pipeline_sync_schedule_deletions`，保留管道定义与已有构建。有效租约期间返回 409，租约过期后允许删除。外部读取不持有排程锁。快照在写入时锁定原排程。构建持久化期间允许独立续租，在提交水位前锁定原排程。两者均在获得锁后复核令牌与数据库时钟。构建、索引提交和水位在同一事务内完成，租约失效则回滚。删除不会撤销此前已提交的快照或构建。并发删除只有一次成功，重复删除返回 404。重新配置会创建新排程并重置水位。
- `PipelineSyncScheduler.tickOne(metadata)` 经 `FOR UPDATE SKIP LOCKED` 认领到期排程并周期续租，支持 `SHARED_PUBLIC_SCOPE`（经 `baseAccess.forSharedCatalog()`），实时复核配置者在当前组织中的成员资格与 `ingest_source` 权限，在 `db.withOwner(claimed.createdBy, ...)` 下严格遵循 RLS 执行；仅当本次构建 `succeeded` 时推进 `checkpoints`，失败或被新租约围栏拦截时绝不跳过未写出数据。在 `apps/worker/worker.ts` 中运行于独立调度通道，避免慢速同步阻塞 `scheduled_actions`。

### 2.4 FDE 自助数据导入向导与安全上传暂存（`0.17.1`）
- **受 RBAC 保护的上传暂存接口（`POST /ontology/pipeline-uploads` / `DataConnections.stageUpload`）**：
  - 强制校验 Bearer 身份、`ontology:write` scope、`edit_definition` 权限、组织写作用域及可选目标数据源 `ingest_source` 权限（fail-closed）。
  - 严格限制单文件字节上限（默认 10 MiB，可通过 `maxUploadBytes` 配置），拒绝 NUL 字节 / 非法 UTF-8 / 控制字符、空表头、重复表头、空数据集与畸形 CSV / JSON / NDJSON，自动剥离 UTF-8 BOM 并拦截文件名与 `upload:` 引用的路径穿越。
  - 服务端使用随机 UUID 将文件落盘至 `<snapshotStorageRoot>/_uploads/<ownerHash>/<ontologyHash>/`（绝不信任或回显服务端路径，即使 `allowedInputRoots` 包含 `snapshotStorageRoot` 也阻断跨租户访问），并将 `.json` 数组与 `.ndjson` 流规范化为 UTF-8 CSV，复用标准 `file_csv` 连接 → 不可变 `InputSnapshot` → `Pipeline` → `Indexing` → `Lineage` 链路。
- **样本探测与声明式 `map_fields`**：
  - `probe_data_connection` 对全部 4 类连接返回最多 10 行 `sampleRows`、推断 Schema 与总行数。
  - 新增向后兼容的 `map_fields` 变换步骤，支持 `dropUnmapped`、步骤前同步读取（避免字段交换冲突）、`trim`、`unicodeNfc`、`lowercase`、`uppercase`、`defaultValue`、`omitEmpty`、`cast`（`string|number|integer|boolean|json`）、嵌套目标路径及列级血缘；在 `fieldNameSchema`、`validatePipelineDefinition`、`setNestedSourcePath`、`getNestedField` 与 `resolveSourcePath` 中全面拒绝 `__proto__`、`constructor`、`prototype` 路径段，彻底阻断原型链污染。
  - `preview_pipeline` 扩展支持对 `staged_upload` 或 `connection` 输入进行无副作用草稿预览，无需在最终确认前创建临时数据库记录。
- **工作台 4 步向导（`apps/ontology-workbench/import-wizard.js`）**：在「数据管道」提供「一键导入数据」4 步向导（上传/选连接并探测 Schema → 选择目标 `DataSource` 并智能自动匹配字段、设置默认值与主键去重 → 实时 `preview_pipeline` 预览产出/去重/隔离行 → 一键注册连接、采集快照、注册版本化管道、运行构建并可选配置周期同步，实时查看索引回执与隔离行入口）及结构化「新建数据连接」弹窗。

---

### 构建完成与业务可查时间

工作台「数据管道」分别显示构建结果和原始索引事务的状态。构建成功时可以推进排程的采集水位；所有原始事务应用成功后才确认该批输出可查。运营人员可以从构建记录重试失败的原事务，再刷新查看索引完成时间。没有产生索引变更的批次不会推进已确认可查批次的来源时间。

「业务应用」按当前组织、方案安装和对象类型显示来源观测时间。多条已安装管道共同供数时，已确认可查批次取各管道最近一次完整应用的非重放批次中最早的来源时间。缺少任一管道的证明时，页面不显示该时间。用户可以主动刷新；等待索引时，页面会自动更新列表或指标，保留正在填写的表单。

## 3. D2 跨层影响分析、样本 Diff 与 CandidateBundle 激活门禁

- **跨层影响分析（`analyze_change_impact`）**：支持从上游源字段、管道、`changedProperties`、`changedInterfaces`、`changedFunctions`、`changedActions` 任意入口出发，沿派生属性、接口、函数、操作（Actions）、Agent Profiles、Machinery ProcessLogs、决策策略与自动化规则计算完整影响半径，并输出规范的跨平台资源标识符 `affectedRids`（`rid.mdn.foundry.main.<type>.<locator>`）与确定性 `impactDigest`，供 MDN Agents 自动路由受影响的 Evolve 评测套件。
- **统一资源目录与血缘图（`list_resources` / `resource_lineage`）**：在当前 owner/Organization 权限与数据密级边界内，将本体定义、D1 数据连接/管道、外部计算/模型端点（`compute-endpoint`）、自动化规则、CandidateBundle 与 Solution 安装统一投影为规范 MDN RID 节点与 `depends_on` 依赖边，支持上下游多跳血缘遍历。
- **外部计算与模型注册中心（`packages/runtime/compute-registry.ts`）**：将外部 ML 模型（如 FWA 风控）、路径/排程优化器、LLM/GPU 推理与向量服务注册为受 RLS 与密级保护的 `compute-endpoint` 资源，支持 `sync` 与 `async_callback` 模式、DNS 固定防 SSRF（禁重定向）、`secretRef` 鉴权与不可变调用回执（`compute_invocations`），并自动接入资源血缘与 `analyze_change_impact`（`changedComputeEndpoints`）。
- **跨仓统一变更清单与对比（`externalArtifacts` / `diff_candidate_bundles`）**：`CandidateBundle` 支持在 `externalArtifacts` 中按规范 RID 绑定 MDN Agents `agent_version`/`policy_revision` 及外部 `compute_endpoint` 摘要，任一层变化都会生成新的 `bundleDigest` 并自动作废旧评估；`diff_candidate_bundles` 提供跨层结构化差异对比。
- **样本构建对比（`compare_sample_builds`）**：在固定历史快照上双跑基线与候选管道（无副作用 dry-run），返回新增/删除/变更对象与隔离行差值及 `diffDigest`。
- **同步激活门禁（`packages/runtime/candidate-bundles.ts`）**：
  - `bundle_evaluation_policy` 按 Ontology 配置必需策略与可信 `evaluatorKind`（`pipeline_diff` / `agent_eval` / `static_check` / `human_signoff`）。
  - `Metadata.activate(...)` 在激活前同步校验最新非作废 `CandidateBundle`（或显式 `expectedBundleDigest`）是否满足全部策略，并写入不可篡改的 `bundle_activation_receipts`。
  - `bundle_activation_receipts` 对低权限 VM 运行时角色保持**只读（仅 `SELECT`）**，与 `releases` / `ontology` 同级保护。

---

## 4. D4a 参数化 Solution 封装与多客户隔离安装

- `packageSolution` 封装不可变 `mdn-solution-package-v1`（含 Ontology 包摘要、参数声明、连接/管道模板、必需门禁策略与视图定义）。
- `resolveSolutionForCustomer` 验证包摘要并将客户 `mdn-solution-overlay-v1` 确定性解析为客户专属定义与 `solutionConfigDigest`。
- `SolutionInstaller`（`solution_installations`，受严格 RLS 保护）支持多客户独立 schema 或独立 Organization 作用域的安装、升级准备（`prepare_solution_upgrade`）与 D2 门禁激活（`activate_solution_upgrade`）。

首装先按客户作用域、目标 Ontology 和配置摘要登记任务。可用 `list_solution_install_jobs`（SDK 的 `listSolutionInstallJobs`）查询 `pending`、`failed` 或 `installed` 状态及最终回执。活动版本、连接、管道、发布包与安装回执在一个事务中提交。遇到缺文件、操作中断或应答丢失时，修正输入后重新提交原包和原 overlay。已提交的请求返回同一份回执。

升级准备保留当前安装的配置和必需策略，候选包评估会同时检查新增策略。使用 `activate_solution_upgrade` 激活候选版本。连接切换、必需策略、活动版本、旧新安装回执同时提交，重复激活返回原结果。若安装使用独立的管理数据库连接，两条连接须指向同一存储，管理连接须能以租户数据库角色执行受 RLS 保护的操作。

旧版本首装如果已经发布 Ontology 却未写入回执，部署管理员先核对 owner、现网 release、原包和原 overlay，再在客户安装环境执行下列命令。命令核对定义、实现绑定、已有连接及跨作用域安装记录，然后为原活动 release 补齐配置和回执。

```sh
node node_modules/@mdn-foundry/engine/apps/engine.js reconcile-solution-install <verified-owner> <absolute-solution-package-path> <absolute-overlay-path> <live-release-digest>
```

---

## 5. Gateway HTTP / MCP 服务与 `@mdn-foundry/sdk`

| 领域 | Gateway / MCP 服务名（MCP 前缀 `ontology_`） | SDK 方法（`OntologyClient`） |
| --- | --- | --- |
| Organizations | `create_organization`, `get_organization`, `list_organizations`, `list_organization_members`, `set_organization_member`, `remove_organization_member`, `set_organization_status` | `createOrganization`, `getOrganization`, `listOrganizations`, `listOrganizationMembers`, `setOrganizationMember`, `removeOrganizationMember`, `setOrganizationStatus`, `withOrganization` |
| D1 数据与管道 | `register_data_connection`, `list_data_connections`, `probe_data_connection`, `capture_input_snapshot`, `list_input_snapshots`, `preview_input_snapshot`, `register_pipeline`, `get_pipeline`, `list_pipelines`, `preview_pipeline`, `run_pipeline`, `get_pipeline_build`, `list_pipeline_builds`, `list_quarantined_rows`, `replay_quarantined_rows`, `trace_object_lineage`, `trace_property_lineage`, `configure_pipeline_sync_schedule`, `list_pipeline_sync_schedules`, `set_pipeline_sync_schedule_enabled` | 同名驼峰方法（如 `registerDataConnection`, `runPipeline`, `replayQuarantinedRows`, `configurePipelineSyncSchedule`） |
| D2 变更与门禁 | `get_bundle_policy`, `set_bundle_policy`, `create_candidate_bundle`, `get_candidate_bundle`, `list_candidate_bundles`, `supersede_candidate_bundle`, `record_bundle_evaluation`, `evaluate_bundle_gate`, `diff_candidate_bundles`, `analyze_change_impact`, `compare_sample_builds`, `list_resources`, `resource_lineage` | 同名驼峰方法（如 `analyzeChangeImpact`, `compareSampleBuilds`, `createCandidateBundle`, `diffCandidateBundles`, `recordBundleEvaluation`, `listResources`, `resourceLineage`） |
| 外部计算与模型 | `register_compute_endpoint`, `list_compute_endpoints`, `set_compute_endpoint_status`, `invoke_compute_endpoint`, `get_compute_invocation` | `registerComputeEndpoint`, `listComputeEndpoints`, `setComputeEndpointStatus`, `invokeComputeEndpoint`, `getComputeInvocation` |
| D4a Solution | `resolve_solution_for_customer`, `install_solution_package`, `list_solution_install_jobs`, `prepare_solution_upgrade`, `activate_solution_upgrade`, `get_solution_installation`, `list_solution_installations`, `align_solution_installation`, `get_solution_installation_alignment`, `prepare_solution_rollback` | `resolveSolutionForCustomer`, `installSolutionPackage`, `listSolutionInstallJobs`, `prepareSolutionUpgrade`, `activateSolutionUpgrade`, `getSolutionInstallation`, `listSolutionInstallations`, `alignSolutionInstallation`, `getSolutionInstallationAlignment`, `prepareSolutionRollback` |
| 跨系统追踪 | `record_trace_correlation`, `execution_trace`（支持 `externalRunId` / `pipelineBuildId`） | `recordTraceCorrelation`, `executionTrace` |

### Typed SDK 对象分页

`TypedOntologyClient.objectSet(type)` 提供以下读取方法。查询条件、排序、投影、起始游标和请求选项会用于分页；`.limit(n)` 设置每页大小。

- `fetch(options?)` 只请求一页，返回 `{ items, cursor? }`。
- `pages(options?)` 按需逐页返回相同结构。短页或空页仍可带有后续游标。SDK 在游标结束时停止，检测到游标停滞或循环时抛出错误。
- `iterate(options?)` 按页顺序逐个返回对象。对任一异步迭代使用 `break`，SDK 就不会请求下一页。可通过 `options.signal` 取消。
- `all(options?)` 返回完整数组，默认最多 **1,000 个对象**和 **4 MiB**。调用方可通过 `maxObjects`（非负安全整数）和 `maxBytes`（至少为 2 的安全整数）覆盖相应默认值。任一预算超出时抛出 `TypedObjectSetBudgetError`，包含 `budget`、`limit` 和 `attempted`，且不会返回部分数组。字节预算估算结果数组序列化为 JSON 后的 UTF-8 大小，含括号和逗号。实际堆占用和单页 HTTP 响应大小各自独立。较大的读取可使用 `pages()` 或 `iterate()` 逐步处理。

```ts
const items = typed.objectSet('Item').select(['name']).limit(50);
for await (const item of items.iterate({ signal })) {
  await processItem(item);
}
```

---

## 6. 维护留存清理（`DeliveryArtifactRetention`）

`packages/runtime/log-retention.ts` 中的 `DeliveryArtifactRetention` 面向运维/schema 所有者角色，在单个 `REPEATABLE READ` 事务内清理超过保留期的 D1/D2 高频表，并强制保护：
1. 所有未解决（`state = 'open'`）的 `quarantined_rows` 及其关联构建；
2. 每条管道最新 `preserveLatestBuildsPerPipeline`（默认 `1`）次构建，以及所有保留构建沿 `parent_build_id` 与 `quarantined_rows.replayed_build_id` 的传递闭包；
3. 被保留期内 `execution_trace` 引用的构建；
4. 非作废或已被 `bundle_activation_receipts` 引用的候选包在每个 `(bundle_digest, policy)` 下的最新评估记录；
5. 永不删除 `bundle_activation_receipts`、`pipeline_definitions`、`data_connections` 与 `solution_installations`。

### 6.1 对象最新血缘、快照载荷与日常清理命令

`prune({ preserveLatestObjectOutcomes: true })` 另外保留每个对象最近一次行结果所在的过期构建：保留其构建记录、`lineage_edges` 和它最后产出的对象行结果，删除其余行结果。`trace_object_lineage` 因此总能追到对象最近一次来自哪个构建、快照和行位置。

`packages/runtime/snapshot-retention.ts` 中的 `SnapshotPayloadRetention` 清理快照载荷文件，保留 `input_snapshots` 记录：
1. 同一内容的快照共用一个载荷文件。共用该文件的快照全部早于保留期且都不再需要时，才删除文件；
2. 每个数据连接的最新快照、运行中构建的输入、含未解决隔离行的构建输入，以及隔离行的来源快照，始终保留；
3. 采集复用已有载荷时刷新文件修改时间。清理先把文件改为暂存名；修改时间仍在保留期内则恢复。采集发现文件已移走时重新写入；
4. 删除后在快照记录上写入 `payload_expired_at`。读取已过期载荷或以同一连接、摘要和观测时间重采时返回冲突错误。使用新的 `observedAt` 可重新采集相同内容，旧快照仍仅保留元数据；
5. 只处理快照根目录内的文件，并删除一天前遗留的 `.tmp` / `.expiring` 临时文件；同时按 `uploadTtlMs`（默认 24 小时）自动清理 `_uploads/` 下未被任何活跃 `data_connections` 引用的孤儿暂存上传文件。快照根目录只能由一个安装使用。

快照目录所在文件系统需支持同目录硬链接。采集和清理按载荷路径共用数据库事务锁。新文件先写入 `.pending`，再链接为摘要文件。采集自行提交后移除临时名，回滚后立即尝试清理。进程中断或由调用方控制事务时，下次维护会核对文件身份和快照引用，只删除可确认未被引用的同一文件。无法确认引用时保留文件，维护不会扫描删除旧版本遗留的无标记摘要文件。

日常维护命令，建议每天运行一次：

```bash
node node_modules/@mdn-foundry/engine/apps/engine.js prune-delivery-artifacts [--dry-run] [--days=30] [--payload-days=7] [--owner=OWNER]
```

默认构建、行结果和字段血缘保留 30 天，每个对象的最新血缘长期保留；快照载荷保留 7 天；孤儿暂存上传保留 24 小时。输出中 `artifacts` 为构建清理计数，`payloads` 为载荷清理计数（含 `orphanedUploads`）；未配置 `FOUNDRY_PIPELINE_SNAPSHOT_DIR`（兼容 `EIGOS_PIPELINE_SNAPSHOT_DIR`）时 `payloads` 为 `null`。命令读取所有 owner 的数据：启用 owner 隔离时，经 `ADMIN_DATABASE_URL` 使用 schema 所有者连接。升级到此版本后，先运行 `upgrade` 或在线升级以添加最新迁移列（含 `payload_expired_at`、`skip_unchanged` 及 `ASYNC_ACTOR_OWNER_MIGRATION` 的 `actor_owner`）；所有进程都运行新版本后再启用此命令。可先加 `--dry-run` 查看计数。

### 6.2 输入未变时跳过构建

`configure_pipeline_sync_schedule` 可设置 `skipUnchanged: true`。排程到期时照常采集快照。满足以下条件时不运行构建，只推进下次运行时间，`last_build_id` 仍指向上次构建：上次构建成功，使用当前发布版本和同一管道定义，没有失败或取消的索引事务，且各输入的内容摘要、解析选项、完整性和数据分级都与上次相同。重新配置时省略该字段会保留原设置。此选项默认关闭，因为跳过的全量构建不会再用同一快照覆盖其他写入方在此期间对对象的修改。

## 7. Operate 模式工作台、Precision Daylight V2、ML 生命周期治理与协作组织（`0.19.0`–`0.20.0`）

工作台采用高精度浅色 **Operate** 模式壳层（`apps/ontology-workbench/`），`/workbench/` HTML 响应固定 `Cache-Control: no-store` 并内联关键脚本 `<link rel="modulepreload">`，版本化构建目录 `/workbench/build/<digest>/*` 固定 `public, max-age=31536000, immutable` 且在构建期完成 `br` / `gzip` 预压缩：
- 左侧 3 组图标侧边栏将 13 个页面归类为 **业务工作区**（业务应用 / 已发布流程 / 对象探索）、**分析与推演**（SQL Studio / 关系与模拟 / 方案比较 / 函数调用）与 **建模与治理**（数据管道 / 本体建模 / 规则与监测 / 流程运行 / 变更与门禁 / 组织与协作）；
- **200× 前端交互体验与后端支撑（`perf-cache.js`、`command-palette.js`、`http-compression.ts`）**：
  - 按发布版本隔离的 SWR 视图缓存、悬停/空闲预取与切换竞态 `AbortController` 消除标签页切换白屏；全局 `⌘P` / `Ctrl+P` 快速跳转命令面板直达任意视图、类型或对象（保留 `⌘K` 专供 AI FDE）；大列表启用 60fps 虚拟滚动表格、100ms 防抖本地筛选与骨架屏占位，全程零 `<svg>`、零 `innerHTML`；
  - 服务端通过批量 `Objects.followBatch` / `Applications.graph`（搭配 `links_type_from` / `links_type_to` 复合索引）、零依赖 `node:zlib` `br`/`gzip` 压缩、安全绑定 `/ontology` 与 `raw_definition` `ETag`/`304` 预压缩缓存、提交水位标记 + 5 秒跨进程 TTL 热点读缓存及非阻塞 `eigos-kernel` 预热提供端到端毫秒级响应；
- 顶部 52px 紧凑状态栏动态显示当前本体/作用域上下文徽标（`#topbar-context`）、AI FDE 抽屉开关与实时连接状态；共享 `format.js` 统一提供人类可读主标题、等宽对象 ID、语义状态胶囊与 `YYYY-MM-DD HH:mm` 时间格式化；
- **零 SVG 60fps 空间索引 HiDPI Canvas 图谱与编排套件（`graph-canvas.js`、`pipeline-builder.js`、`machinery.js`）**：
  - 「本体建模」与「关系与模拟」采用升级 O(1) 空间哈希网格、视口视锥裁剪与 LOD 的零 SVG Canvas 交互网络图（力导向 / 环形 / 分层布局、拖拽缩放、1 跳聚光），搭配服务端批量有界 `explore_graph`（`truncate=true`）；
  - 「数据管道」内置 `管道总览` / `可视化编排器 (Pipeline Builder)` 模式切换，以左至右分层 Canvas DAG 可视化多源输入（含 `join` 多入边）、全部 7 类原生变换步骤、全部 7 类 Data Expectations 门禁与目标输出，提供节点配置抽屉、`preview_pipeline` 实时行数叠加、底部「输出预览行 / 被隔离行 / 期望校验汇总」面板与 `trace_property_lineage` 上游血缘高亮；
  - 「流程运行 / 规则与监测」采用零 SVG Canvas Machinery 流程分析图，支持实际运行态与参考模型对比、SLA 滞留超时告警高亮、1 跳聚光及下一步动作检视；
- **Palantir 对齐 6 模式 AI FDE 与四眼治理闭环（`ai-fde-drawer.js` + `apps/gateway/workbench-aifde-proxy.ts`）**：通过同源 `/workbench/aifde/*` 代理衔接上游 MDN-Agents，支持 `data_integration`（自主纠错与 Pipeline Builder 移交）、`ontology_editing`（隔离分支提案循环）、`governance_triage`、`exploration`、`functions_editing`（隔离 `node:vm` 沙盒测试）与 `workshop_builder`（实时视图预览与校验）6 大模式，内置结构化 Diff 审阅视图与 6 点 fail-closed 防 TOCTOU 双身份四眼审批执行，严格遵守 CSP 且零客户端凭据泄露；
- **商业交付保护（Layers 1–3）、ML 生命周期注册表与成员协作组织（`0.19.0`–`0.20.0`）**：通过 `npm run pack:commercial`、可选 fail-closed 离线 Ed25519 License Gate 与内存态 WASM 优先封装 Solution 加载器保护客户侧交付制品；`0.20.0` 补充 Direction 1 V2 Precision Daylight 工作台视觉系统与 360° 对象视图关键关联提升、耐久 AI FDE 应用 Outbox、不可变 ML 模型生命周期注册表（训练/制品/绑定/回滚/预测结果溯源/漂移汇总/四眼治理门禁与在线升级对等回填），以及面向消费者 `memberAccess` 令牌的白名单协作组织（默认 `coord_`、`pair_`、`trip_`）与 `Access.cellSql` 策略空安全修复（详见 [商业封装、离线授权与制品保护](commercial-packaging.md)）。

在 Workbench 切换至安装所在的个人或组织作用域，打开「业务应用」，选择对应的方案（以结构化应用卡片展示方案版本、视图分布与主工作列表入口）；服务团队也可以从「变更与门禁」的已安装记录进入。业务人员使用自己的账户即可操作已获授权的对象，无需定义编辑权限。

`SolutionPackage.views`（`apps/ontology-workbench/solution-views.js`）声明式支持列表（`list`）、详情（`detail`）、动作表单（`action_form`）、审批队列（`approval_queue`）与对象数量指标（`metric`）：
- **顶部 KPI 指标条与工作列表优先落地**：自动并行拉取全部 `metric` 视图并在页面顶部聚合成可点击横向 KPI 网格，点击指标可直接跳转到对应 `list` / `approval_queue` 工作列表；存在工作列表时不会停留在单一指标页。
- **主从分栏检视器与 `expectedRevision` 自动预填**：宽屏（`>= 1100px`）自动以左右分栏呈现行内筛选工作列表与右侧固定 **对象检视面板**，展示主标题、等宽 ID、实时 `修订 N` 徽标与紧凑两列属性卡片；面向对象 Action 表单在参数 Schema（含 `oneOf` / `anyOf`）声明了 `expectedRevision` 时自动预填当前 `object.revision`（未声明时不注入，完整兼容 `additionalProperties: false`），并全面支持键盘无障碍导航（`tabindex="0"`、Enter/Space、`aria-selected`）。
- 可选的 `where` 按属性值筛选，例如待跟进队列可声明 `{"status":"open"}`。模型定义、客户连接参数和安装凭据不属于业务视图响应；每次读写均通过当前作用域内的 Gateway 对象与 Action 接口重新鉴权。

### 既有 Solution 安装对齐与回退

先执行 Foundry 存储升级，再从受限维护宿主调用对齐或准备。正式 resident 启动要求当前发布
已匹配安装定义与运行时。维护宿主需要对应的已验绑定及 Foundry 发布使用的 catalog 权限。
请求仍执行当前 owner 的授权。指针提交后，再从正式 resident
和调用端核验健康和业务路径。

对齐用于同一 owner、customer、Solution 和 Ontology 的已有安装。对 Ontology 服务执行
POST `align_solution_installation`（SDK `alignSolutionInstallation`），传入原
`installationId`、`expectedInstallationRelease`、当前发布 `expectedLiveRelease`、
该发布记录的 `expectedLiveRuntimeId`、密封 `package` 和原 `overlay`。操作者须具有当前
owner 写权限和目标 Ontology 的定义编辑、管理权限。包仅提供 resident 定义与客户参数证明。
网关验算包内摘要并核对已存发布的定义、版本、运行时、原客户 overlay 和发布家谱。
对齐回执里的 `packageDigest` 标识这份证明制品。历史 Workshop 包摘要、视图、数据源与策略
仍由原安装记录负责。证明包包含视图、管道或门禁时返回 409。

返回带原安装 ID、历史和实际发布、历史和有效 bundle 摘要、定义和运行时摘要的对齐回执。
`get_solution_installation_alignment` 可独立读回该回执。只要原安装仍是当前安装且 live
指针一致，相同请求可重试。历史 `get_solution_installation` 保留原 `ontologyRelease`。
后续按正常 prepare、gate、activate 推进，准备回执的 `details.baseInstallationId`
指向原安装，`details.alignmentBundleDigest` 记录实际采用的基线。指针漂移、制品不符、
已存在不同证明或他人已占用发布时，停止并重新核对。无收据场景仍由受信部署者使用
`reconcileLegacyInstall`。

遇到激活后进程或目录故障，若已提交发布、安装和 bundle 均是本次候选，优先修复所用运行时。
确需回补旧定义时，先用提供旧定义绑定的 Foundry 宿主调用 `prepare_solution_rollback`
（SDK `prepareSolutionRollback`）。传入候选 `installationId`、候选
`expectedRelease` 与 `expectedBundleDigest`、原有效基线 `targetRelease` 和
回补宿主当前引擎计算的 `expectedRuntimeId`。从旧引擎升级时，回补宿主与旧历史记录的
运行时 ID 可能不同。按返回的 `bundleDigest` 完成现有门禁，再以新的
`installation.id` 调用 `activate_solution_upgrade`。

回补在发布互斥锁内，从当前业务投影生成待评估投影。准备及切换均比对对象、关系及边属性、
来源值和覆盖。并发写入、退回后会不可见的数据以及受管连接、管道或策略需要恢复的情形会阻断。
遇 409 保留当前发布和业务数据，走人工迁移或修复运行时；原准备收据按相同请求读取，操作方
须避免反复激活已漂移的准备。回补成功产生后继安装、发布和 bundle。回补回执
`details.rollback` 可追溯实际恢复基线、当时运行时、源候选与前后摘要，原安装和失败候选
均保留为 superseded。当前仍是同一回补发布时，用同一激活 ID 重试可读取原成功回执并保住之后的写入。

#### 绑定试验到受控激活

维护宿主可只读调用 `workbench_access`，参数为 `{ "solutionEvaluation": true }`。要求当前
owner 的写权限以及定义编辑、管理权限和能获取发布锁的 catalog 角色。成功时既有响应包含
`solutionEvaluation: { contract: "solution-activation-evidence-v1", owner, actor, runtimeId }`。
调用方应校验给定宿主预期的 owner 和 runtime ID。普通 `{}` 请求保留原响应。

选择受控路径时，准备升级或回补传入以下字段。

- `evaluationPlanDigest` 为外部批准计划的 SHA-256。
- `evaluationPolicyDigest` 为同作用域 `get_bundle_policy` 完整响应的规范化 SHA-256。
- `evaluationSuites` 固定一到八个互异套件，每项有 `id`、`revision`、`trialDigest`，以及套件存在
  Object Set 时的 `set: { id, revision, digest }`。套件和 Set 摘要使用 Foundry 的规范化 JSON。
  既有准备收据的审批计划固定，不能通过重试替换。回补收据在 `details.evaluationGuard` 保存
  审批信息，`details.rollback.request` 保持原有五字段。

对每个 suite 调用 `trial_candidate_scenarios`，传入 `release`、`installationId` 和
`suite: { id, revision }`。Foundry 在原生试验的同一事务快照中加载数据库存储的套件和 Set，
并从实际对象、边、历史、权限和策略生成证据。成功时保持试验报告原形状并附
`evidenceId`。调用原有 bundle 记录和门禁，再把每个套件的一个证据 ID 传到
`activate_solution_upgrade` 的 `evaluationEvidenceIds`。相同身份重放已激活的安装可读取既有成功收据。重放如附证据 ID，需匹配成功激活使用的同组证据。

激活在发布事务内围护相关表写入，比较原生投影指纹、审计输入和 Set 成员后才写入。
`409` 的顶层 `reason` 为 `SOLUTION_EVALUATION_STALE` 时，须重新核对并运行已固定试验。
证据有效期为 10 分钟。已批准的套件、策略或案例修订变更时须重新批准和准备。
`SOLUTION_ROLLBACK_DATA_CONFLICT` 表示旧投影会改变或隐藏当前数据，应保持当前发布并处理兼容性。

受控试验支持当前投影和事务内的 Object Set 表达式。Machinery 分析节点会打开独立快照，
因此受控路径拒绝此类节点。试验使用受信任的离线函数绑定，函数须以当前试验 graph 为业务数据入口。
受控执行关闭 Compute bridge。维护窗口应能容纳投影校验和提交期间的短时写入锁。
证据保存在现有评估收据的 JSON 中。普通发布、内联试验和未选择受控路径的安装继续使用原有合同。

#### 在原签名 Engine 上恢复唯一准备收据

`scripts/prepared-solution-recovery.mjs` 是部署者单独固定 SHA-256 的维护宿主模块。
它通过既有 `InstalledRuntime.registerServices` 注册三个仅供 HTTP 调用的服务。使用已验的
`92deae1` Engine 和原签名 Solution 制品，从原 manifest 组装候选绑定，再在创建维护宿主前调用：

```js
const recoveryBindings = await withPreparedSolutionRecovery(candidateBindings, {
  engineRoot, engineCoreDigest,
  scope: { ontology, owner, customerId, solutionId },
  dataConnections,
});
```

`engineRoot` 指向原 Engine 安装的绝对路径，`engineCoreDigest` 取已验 Engine 制品的实现摘要。
维护宿主沿用原 token 验证、catalog 权限和数据连接配置。模块独立交付，原 Engine、业务实现、
签名归档、runtime ID 和准备回执都可继续使用。部署者须单独校验模块哈希和原 Engine 制品。

- 只读 `POST prepared_solution_recovery_capability` 接收 `{}`。响应中
  `contract` 必须是 `prepared-solution-recovery-v1`，并返回 `ontology`、`owner`、`customerId`、
  `solutionId`、`actor`、当前活跃 `release`、候选宿主 `runtimeId`、`engineCoreDigest`，以及兼容增量字段
  `supportsSupersedePrepared: true` 与 `operations`。
  双宿主各自核对预期身份。恢复 lane 必须拒绝缺能力标记的宿主。
  两个维护宿主的恢复激活与受控作废事务都须使用 `READ COMMITTED`。能力探针在只读事务中核对隔离级别，
  不符时返回 409，并报告当前级别。应检查 `default_transaction_isolation` 和连接选项。
- `POST activate_prepared_solution_recovery` 接收批准的
  `{ installationId, release, bundleDigest, evaluationEvidenceIds }`。不要回退普通激活入口。
  启动前仍按原路径取得各套件的原生证据。校验使用和原生 prepare 共用的发布互斥锁及原生激活事务。
  激活在取得发布锁后核对实际事务的隔离级别。隔离级别不符，或同 owner、Ontology、customer、
  Solution 下存在多条或不匹配的 `upgrade_prepared` 时，
  在任何发布写入前返回 409，顶层 `reason` 为 `SOLUTION_PREPARED_RECOVERY_CONFLICT`。
  同一作用域内仍为 prepared 的条目都会计入，原生门禁继续验证选中条目。
- 成功返回原生 `{ installation, ontologyRelease }`。激活保留原安装 ID，仍校验原生绑定、审批评估
  证据和 bundle 门禁。同一成功请求可原生重放。其他租户、未启用扩展的部署和普通激活接口沿用原行为。
- 当已准备升级固定的评估套件因正常业务写入推进对象修订而过期（`SOLUTION_EVALUATION_STALE` / 案例证据修订变更）时，
  可在同一维护宿主调用 `POST supersede_prepared_solution_upgrade`，传入严格校验的
  `{ installationId, release, bundleDigest, expectedEvaluationPlanDigest, reason, approvedBy? }`。
  操作在原生发布互斥锁（`metadata.publicationTransaction`）与 `READ COMMITTED` 下执行，复用同一操作者鉴权与
  catalog 权限检查；在任何写入前核对目标安装归属当前作用域、非回补、非当前活跃发布、`evaluationGuard.evaluationPlanDigest`
  匹配、同作用域 `upgrade_prepared` 计数严格为 1 且关联 `releases` 记录处于 `prepared` 并绑定到该安装。
  校验通过后在同一事务内将对应 `releases`、匹配 `candidate_bundles` 与该 `solution_installations` 原子置为 `superseded`，
  原样保留原安装记录的 `id`、`ontology_release`、`bundle_digest` 与 `evaluationGuard`，并在 `details.supersededPrepared`
  记录 `supersededAt`、`reason`、`approvedBy`、`actor`、`expectedEvaluationPlanDigest` 与 `previousState`。
  已按同一受控路径作废且元数据一致的重复请求返回幂等成功回执（`idempotent: true`）且不重复写入；
  作废后的旧准备发布无法被激活，随后可用同一原签名 Solution 制品搭配更新后的评估套件执行原生 `prepare_solution_upgrade`
  生成新的准备发布与唯一 `upgrade_prepared` 槽位，再经原生试验证据与门禁完成激活。
