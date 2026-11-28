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
| Ontology 与 Object Backend | Object、Property、Link、Interface、Object Set，定义准备与激活，权限过滤及投影查询 | Engine 和 [Query Kernel](query-frontiers.md)。以已发布定义查询，对象及字段受当前权限控制。[Object Backend](https://www.palantir.com/docs/foundry/object-backend/overview/) |
| Functions 与 Action Types | 带版本和资源限制的计算，Action 提交条件、原子业务编辑、外部操作身份及回读 | Engine 和 Function Host。连接器及具体业务规则由业务包实现。[Action Types](https://www.palantir.com/docs/foundry/action-types/overview/) |
| Automate、Machinery、Scenario | 已提交变化唤醒、流程状态及转换、隔离拟议编辑和审阅 | Engine。规则和流程定义随客户 Ontology 发布。任务、观察游标、候选变更均在客户环境内。[Automate](https://www.palantir.com/docs/foundry/automate/overview/) · [Machinery](https://www.palantir.com/docs/foundry/machinery/overview/) · [Scenario](https://www.palantir.com/docs/foundry/ontology/overview-ontology-scenario/) |
| AIP 的受治理工具访问 | AgentDriver 在同一 Principal 和数据可见范围内调用查询、Function 和 Action。确定性调用可跳过模型 | Agent、Worker 与 Gateway 属于 Engine。模型供应商、账号和业务提示由安装或业务包提供。[AIP](https://www.palantir.com/docs/foundry/aip/overview/) |
| OSDK 和 Developer Console | 公共 TypeScript 客户端、PA 任务生命周期、从定义生成业务类型。客户端选择安装地址和凭据 | SDK 单独发包。应用消费自己的类型包，服务端每次执行仍复核权限。应用资源选择和 SDK 发布当前通过代码与构建工具完成。[OSDK](https://www.palantir.com/docs/foundry/ontology-sdk/overview/) · [应用限制](https://www.palantir.com/docs/foundry/developer-console/application-restrictions) |
| Apollo 的按环境交付 | 固定 Engine、Solution、数据库、原生协议和内容摘要，记录安装身份、发布和验证回执 | Foundry 产出核心制品，EIGOS 组装自己的 VM 配置。每个客户独立升级。集中式发布控制台属于后续产品范围。[Apollo](https://www.palantir.com/docs/apollo/core/overview/) |

## 仓库与版本

本仓库维护公共引擎、原生执行器和 SDK。业务项目锁定发行版本与摘要，维护自己的定义、连接器、UI 和适配。EIGOS 负责食衣住行、个人 PA、朋友 PA 协作规则和生活服务验收。其他客户的连接器或数据由各自的项目维护。

SDK 版本、业务定义摘要和安装的活动发布分别记录。同一业务类型包可连接两个兼容安装，不假设两者共享 release 或 projection ID。部署更新保留新旧定义兼容检查及独立的用户授权。跨 PA 通信只传递已授权请求和答复，接收方在自己的环境判断是否承接；真实第三方 PA 的跨环境往返属于单独的业务验收。

## 规模化与动态感知演进

- [规模化设计](scaling.md) 给出按瓶颈选择在线分区、跨服务补偿、事件风暴处理、供应商治理和 Agent 分层的方法，以及每项的恢复与验收条件。隔离范围以安装、Ontology、owner 和发布版本为准。
- [动态感知本体架构蓝图（P1–P5）](dynamic-perception-ontology.md) 定义从 `0.4.0` 起对标 Palantir 动态感知本体的五根平台支柱（入站实时推送、Funnel 05.4 中枢统一与增量语义索引、通用决策闭环、Rust DataFusion 时空与双时态引擎、查询内核覆盖收尾与多方网络协议）。
