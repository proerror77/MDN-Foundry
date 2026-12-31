# Object Set 遍历与有界前沿

在 `traverse` 节点上指定 `frontierLimit`（1–10,000），可以限制每一步在当前身份可见范围内到达的不同对象数。例：从一个 `TestRecord` 沿 `children` 再沿 `parents` 遍历时，若第一跳已超过上限，即使第二跳仅剩原对象，请求仍会报告超限。未指定该参数时沿用正常的完整集合契约；最终页的 `limit` 独立控制返回页大小。

内核逐批消费已经过权限过滤的目标，在发现第一个额外的不同身份时停止消费该前沿。输入连接与筛选可能先读取其输入。旧协议或无法证明一致的读取交由参考实现，用同一权限和上限返回结果或错误。

交集根据快照的对象数、引用数和 Link 平均出度安排操作数。差集保留原左侧减右侧的语义：排除项预计更少时先构造排除侧，原左侧较小时沿用已有差集计划。两侧照常产生权限依赖。带分级字段的具体类型仅在满足完整有序首页回读条件时走新增的查询路径，部分页、派生字段和不支持的字段条件走参考实现。

Foundry 的原生回归使用两个安装无关的合成类型比较成员、差集方向、中途超限、分级和部分页回退。EIGOS Nightly 继续用其业务数据分布评估 1、100 和 10,000 个起点的遍历及回退频率。[Object Set 与 Search Around](https://www.palantir.com/docs/foundry/functions/api-object-sets/)

## Link 遍历服务分页

`POST /ontology/services/follow_links`、`POST /ontology/services/follow_as_of` 及其 MCP 工具 `ontology_follow_links`、`ontology_follow_as_of` 沿用原有请求的数组响应。实时遍历最多完整读取 100 个可见对象，超过上限时返回 `LIMIT_EXCEEDED`。历史遍历沿用原有的历史扫描上限。

传入 `limit`、`cursor`、`orderBy`、`truncate` 或 `complete` 中任一字段会返回分页对象 `{ items, cursor?, truncated, limit, totalHint? }`。首次可用 `truncate: true` 启用默认 50 条的分页，`limit` 可设为 1–500。续页沿用相同查询与排序，并传回 `cursor`。如需一次完整读取，可用 `complete: true` 或 `truncate: false`。这两种方式默认上限为 100 条，超出时返回 `LIMIT_EXCEEDED`。

游标校验格式、排序键类型和查询绑定，其中包括当前身份与可见范围、关系、排序和历史坐标。游标未签名。每次读取仍执行当前权限检查。游标最多为 2048 字节，排序值使续页游标超出上限时返回 `INVALID_INPUT`，可调整排序或页大小后重试。

历史遍历读取 PostgreSQL 中的关系事件。分页模式最多扫描 250,000 条，数组模式和要求完整结果的模式最多扫描 50,000 条。显式排序最多处理 10,000 个可见目标。超过这些上限时返回 `LIMIT_EXCEEDED`。批量重建保留每个目标 50,000 条 PostgreSQL 对象历史记录的上限。

## 抽样核对内核查询

在 `FOUNDRY_KERNEL=route` 下，`FOUNDRY_KERNEL_ROUTE_SAMPLE` 控制抽样比例，兼容 `EIGOS_KERNEL_ROUTE_SAMPLE`。默认值为 `0`，例如设为 `0.01` 可抽取约 1% 的候选请求。配置必须是 0 到 1 之间的数，含两端。无效值会使内核配置检查失败。

只抽取内核已返回结果、没有携带游标的 `query`、`follow`、`evaluate` 和 `aggregate` 请求。每个进程同时最多核对一次，忙时跳过，不排队。请求不等核对完成。后台以独立的权限上下文重跑 PostgreSQL 和内核查询，比较结果与读取依赖。两次读取之间若检测到数据变更，本次记为 `skipped`。重跑无法检出只在原请求中出现一次的偏差。

抽样和 `shadow` 核对都沿用原请求的所有者、客户端访问上限和当前模型的读取限制。核对时的读取单独计量，不会改变原请求返回的 `_meta["mdn.foundry/classification"]`。

`kernel_route_sample` 事件记录操作、结果、差异类别、发布版本及输入摘要，不记录筛选值、行内容或异常正文。发现差异时只报告，不自动重载正在服务的投影。严格核对和重载行为仍由 `shadow` 模式提供。

## 内核架构、Ontology SQL 与资源治理

Rust Query Kernel（`eigos-kernel`，位于 `kernel/src/`，按职责拆分为 `types`、`arrow_util`、`pg`、`store`、`funnel`、`checkpoint`、`overlay`、`predicate`、`derived`、`query`、`sql`、`server`、`tests` 模块，并保留 `eigos-archive`）采用按 owner 分区的 Arrow 内存表结构：

- **租户隔离与增量追赶**：`TypeStore` / `LinkStore` 按 `owner` 分桶，`base()`、`edges()`、`catch_up()` 与压缩仅触达目标 owner，实现零跨租户扫描与干扰隔离；Parquet 检查点升级为按 owner 分组的 `FORMAT = 2`（遇到旧 `FORMAT = 1` 自动回退 PG 全量加载）。
- **直接列读取与单次物化**：移除 `ArrayWriter` + `serde_json` 双重编解码，直接读取 Arrow `RecordBatch` 列；`Output::Page` / `Output::Query` 单次物化并一遍完成总数、去重类型、FNV-1a 成员摘要与部分排序，`read_stats()` 单次流式扫描。
- **Apache DataFusion 56 Ontology SQL 引擎（`kernel/src/sql.rs` + `packages/runtime/ontology-sql.ts`）**：
  - 每次 `POST /sql/query` 请求构造隔离的 `SessionContext`，禁用 DDL / DML / `information_schema` 与本地文件系统对象存储，支持行级安全谓词、Scenario 叠层、派生列以及预查询属性/单元格 Marking 脱敏（`CAST(NULL AS <type>)` / `CASE WHEN`），防止隐藏字段经 `WHERE` 或行数侧信道泄露。
  - **严格租户作用域隔离（`v0.17.1` 加固）**：`SqlSecurityCompiler.registerTypeScopes` 与 `Access.readScopesForType()` 对齐，当 `scope: "owner"` 过滤结果为空时不再回退至 `[actorOwner]`，确保 owner / Organization / shared 作用域零越权泄露。
  - **并发与双层内存护栏（`v0.17.1` 加固）**：通过进程级 `tokio::sync::Semaphore`（`FOUNDRY_KERNEL_SQL_MAX_CONCURRENCY` / `EIGOS_KERNEL_SQL_MAX_CONCURRENCY`，默认 `8`，上限 `64`）限制在途 SQL 并发，并通过 `LayeredMemoryPool` 同时强制单查询上限（`FOUNDRY_KERNEL_SQL_MAX_BYTES`，默认 `128 MiB`）与进程级共享 SQL 内存上限（`FOUNDRY_KERNEL_SQL_GLOBAL_MAX_BYTES`，默认 `512 MiB`），辅以查询超时（默认 `5s`，范围 `100ms`–`30s`）与硬行数上限（默认 `1,000`，硬上限 `10,000`）。
- **连接池、内存预算与往返压缩**：内置有界异步 PostgreSQL 连接池（`FOUNDRY_KERNEL_PG_POOL_MAX` / `EIGOS_KERNEL_PG_POOL_MAX`，默认 `8`）支持断线透明重连；支持 `FOUNDRY_KERNEL_MAX_BYTES` / `EIGOS_KERNEL_MAX_BYTES` 内存预算保护（`/load` 与恢复超限返回 `507`、`catch_up` 超限压缩后仍超返回 `409 stale`、`overlay` 超限淘汰后仍超返回 `422 fallback`），并在 `/health` 暴露 `owners`、`bytes`、`overlayBytes`、`maxBytes`、`overBudget`、`queries`、`fallbacks`、`stale`、`overlays`、`poolIdle`。TS 侧在 Scenario 路径合并版本检查 SQL，并在 `packages/runtime/kernel/routing.ts` 中通过 `recordOperationEvent('kernel_fallback', ...)` 将内核回退汇聚到 `packages/core/metrics.ts`。
