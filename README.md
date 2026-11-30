# MDN Man Do Nothing Foundry

MDN Man Do Nothing Foundry 为客户提供可安装的 Ontology 引擎和 TypeScript SDK。EIGOS 是它的生活服务应用。每个安装独立管理身份、数据库、队列、投影、模型和 PA 授权。

## 构建

使用 Node 22.22.3。在本仓库执行 `npm ci`、`npm run check`、`npm run build` 和 `npm test`。测试使用私有的临时 PostgreSQL 17。执行 `npm run pack:release` 可得到 `dist/packs/` 中的 Engine 与 SDK npm 包和内容摘要。原生查询和 WASM 执行器分别从 `kernel/`、`function-host/` 按 Cargo.lock 构建。

宿主入口是 `node dist/engine/apps/engine.js`。通过 `EIGOS_SOLUTION_MANIFEST` 选择可信安装清单，可执行 `check`、`initialize`、`publish`、`gateway`、`worker`、`indexer`。任务保存准入时的发布，客户端通过 SDK、HTTP、MCP 或 A2A 使用同一授权路径。

[产品架构与 Palantir 对照](docs/architecture.md) · [EIGOS 消费项目](https://github.com/proerror77/eigos) · [MDN Apollo 控制面](https://github.com/proerror77/MDN-Apollo)

[模型出口与流式组件验收](docs/component-functions.md)

## 商业授权

本项目采用专有授权。未经仓库所有者（proerror77）事先书面同意，禁止将本项目的自有软件用于任何商业用途，包括企业商业运营、收费产品、托管服务和客户交付。[许可声明](LICENSE) · [联系仓库所有者](https://github.com/proerror77)

[Foundry distribution and MDN Apollo control plane](docs/deployment.md)

## 安装 Ontology 工作台

Engine npm 包包含浏览器工作台。为客户提供安装清单与初始定义，设置 `DATABASE_URL` 和绝对路径 `EIGOS_SOLUTION_MANIFEST`。用安装包内的 `node node_modules/@mdn-foundry/engine/apps/engine.js` 依次执行 `initialize`、`publish`，然后运行 `gateway`。访问同一 Gateway 的 `/workbench/`。工作台使用清单里的 Ontology，并通过 Gateway 的原有权限、定义分支和发布接口操作。SDK 连接同一地址。

配置客户 JWT issuer、audience 和 JWKS。若身份服务支持当前设备登录流程，可再设置 `OAUTH_WORKBENCH_CLIENT_ID`。也可以用已有访问令牌登录。两个独立账号均需 `ontology:read ontology:write` scopes。部署管理员根据 `/identity` 返回的 owner 分别执行 `grant-modeler <owner>` 和 `grant-reviewer <owner>`。前者只能编辑和准备提案，后者可以审阅并激活；这两个命令会添加对应的定义权限。

需要在工作台持续维护定义的安装，可在清单中设置 `"allowReviewedDefinitions": true`。重新启动时引擎核对活动发布是否来自清单中固定的定义，沿途每次变更均须有独立审阅、合并记录，且当前实现绑定匹配。省略此选项时，每次启动仍要求精确匹配清单定义摘要。
