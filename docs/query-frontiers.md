# Object Set 遍历与有界前沿

在 `traverse` 节点上指定 `frontierLimit`（1–10,000），可以限制每一步在当前身份可见范围内到达的不同对象数。例：从一个 `TestRecord` 沿 `children` 再沿 `parents` 遍历时，若第一跳已超过上限，即使第二跳仅剩原对象，请求仍会报告超限。未指定该参数时沿用正常的完整集合契约；最终页的 `limit` 独立控制返回页大小。

内核逐批消费已经过权限过滤的目标，在发现第一个额外的不同身份时停止消费该前沿。输入连接与筛选可能先读取其输入。旧协议或无法证明一致的读取交由参考实现，用同一权限和上限返回结果或错误。

交集根据快照的对象数、引用数和 Link 平均出度安排操作数。差集保留原左侧减右侧的语义：排除项预计更少时先构造排除侧，原左侧较小时沿用已有差集计划。两侧照常产生权限依赖。带分级字段的具体类型仅在满足完整有序首页回读条件时走新增的查询路径，部分页、派生字段和不支持的字段条件走参考实现。

Foundry 的原生回归使用两个安装无关的合成类型比较成员、差集方向、中途超限、分级和部分页回退。EIGOS Nightly 继续用其业务数据分布评估 1、100 和 10,000 个起点的遍历及回退频率。[Object Set 与 Search Around](https://www.palantir.com/docs/foundry/functions/api-object-sets/)

## 内核架构与资源治理

Rust Query Kernel（`kernel/src/`，按职责拆分为 `types`、`arrow_util`、`pg`、`store`、`funnel`、`checkpoint`、`overlay`、`predicate`、`derived`、`query`、`server`、`tests` 模块，并保留 `eigos-archive`）采用按 owner 分区的 Arrow 内存表结构：

- **租户隔离与增量追赶**：`TypeStore` / `LinkStore` 按 `owner` 分桶，`base()`、`edges()`、`catch_up()` 与压缩仅触达目标 owner，实现零跨租户扫描与干扰隔离；Parquet 检查点升级为按 owner 分组的 `FORMAT = 2`（遇到旧 `FORMAT = 1` 自动回退 PG 全量加载）。
- **直接列读取与单次物化**：移除 `ArrayWriter` + `serde_json` 双重编解码，直接读取 Arrow `RecordBatch` 列；`Output::Page` / `Output::Query` 单次物化并一遍完成总数、去重类型、FNV-1a 成员摘要与部分排序，`read_stats()` 单次流式扫描。
- **连接池、内存预算与往返压缩**：内置有界异步 PostgreSQL 连接池（`EIGOS_KERNEL_PG_POOL_MAX`，默认 `8`）支持断线透明重连；支持 `EIGOS_KERNEL_MAX_BYTES` 内存预算保护（`/load` 与恢复超限返回 `507`、`catch_up` 超限压缩后仍超返回 `409 stale`、`overlay` 超限淘汰后仍超返回 `422 fallback`），并在 `/health` 暴露 `owners`、`bytes`、`overlayBytes`、`maxBytes`、`overBudget`、`queries`、`fallbacks`、`stale`、`overlays`、`poolIdle`。TS 侧在 Scenario 路径合并版本检查 SQL，并在 `packages/runtime/kernel/routing.ts` 中通过 `recordOperationEvent('kernel_fallback', ...)` 将内核回退汇聚到 `packages/core/metrics.ts`。
