# MDN Man Do Nothing Foundry

MDN Man Do Nothing Foundry 为客户提供可安装的 Ontology 引擎和 TypeScript SDK。EIGOS 是它的生活服务应用。每个安装独立管理身份、数据库、队列、投影、模型和 PA 授权。

## 构建

使用 Node 22.22.3。在本仓库执行 `npm ci`、`npm run check`、`npm run build` 和 `npm test`。测试使用私有的临时 PostgreSQL 17。执行 `npm run pack:release` 可得到 `dist/packs/` 中的 Engine 与 SDK npm 包和内容摘要。原生查询和 WASM 执行器分别从 `kernel/`、`function-host/` 按 Cargo.lock 构建。

宿主入口是 `node dist/engine/apps/engine.js`。通过 `EIGOS_SOLUTION_MANIFEST` 选择可信安装清单，可执行 `check`、`initialize`、`publish`、`gateway`、`worker`、`indexer`。任务保存准入时的发布，客户端通过 SDK、HTTP、MCP 或 A2A 使用同一授权路径。

[产品架构与 Palantir 对照](docs/architecture.md) · [EIGOS 消费项目](https://github.com/proerror77/eigos)

## 商业授权

本项目采用专有授权。将本项目的自有软件用于企业商业运营、收费产品、托管服务或客户交付，须事先与相应权利人达成书面协议。[许可声明](LICENSE) · [联系仓库所有者](https://github.com/proerror77)
