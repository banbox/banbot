# web 包与子包

web 是 HTTP 装配入口，不拥有另一套策略引擎或账户模型。开发回测和实时监控使用不同 typed dependencies 与生命周期。

## 开发界面

web.NewDevCommandWithFactory(factory) 将 entry 提供的 server factory 注入命令。web/dev 的 RuntimeFactory 接受 context、exchangeName、market，返回 data.RuntimeDeps、cleanup 和 error；临时数据工具任务使用自己的状态，外部依赖按借用合同释放。

开发 API 调用同一 entry 回测预检和执行工厂，统一配置、字段来源和 TS/CS/mixed 路由不在 Web 重建。配置加载只读，显式编辑保存使用冲突检查和原子写；读取旧 YAML 不自动迁移生产数据。

开发端导航的 **任务中心** 汇集本工作区的下载、归档导入、构建、回测与优化。按类型和状态筛选，打开任务可查看输入、进度、失败说明、日志及可用产物，也可复制任务链接，稍后在同一工作区重开。只有支持取消的任务显示取消按钮。下载和导入显示阶段及可用的写入行数，已写入的数据可能在取消后保留。

在数据区段上可新建回测草稿，在优化试验上可用该试验的策略参数和训练区间新建回测草稿。时序回测报告可用已有配置和研究区间创建优化草稿。检查草稿后再提交运行。

## 实时监控

web.StartApiWithRuntimeDeps(lifecycle, deps biz.RuntimeDeps) 与 web/live.StartApiWithRuntimeDeps 绑定当前任务。HTTP、认证、WebSocket、订单/钱包查询都使用实例状态；生命周期 owner 在取消时 Stop，然后 Join 等待 handler/writer。

监控发送对慢 WebSocket 客户端有界，不阻塞交易 callback；停止时不再接纳新 handler，等待已接纳工作后清理。web.StartApi() 是兼容 facade，新多任务流程使用显式版本。

OrderArgs、ForceExitArgs、CloseArgs、JobItem、LoginRequest 等 API 请求/响应类型属于 web/live，不是 live 包公共策略 API。具体路由和验证以该服务器实际注册为准。

见[entry](entry.md)、[runtime](runtime.md)、[实盘](../guide/live_trading.md)。

## 只读 OpenAPI

- `GET /api/dev/openapi.json` 描述策略目录和时序覆盖查询。开发端配置 `--password` 时，使用用户名 `banbot` 的 Basic Auth。无密码访问要求回环监听，并使用 `localhost` 或 `127.0.0.1` 等回环地址访问。
- `GET /api/bot/openapi.json` 描述版本和账户风险摘要。获取文档需提供 `X-Authorization: Bearer <JWT>` 和获授权的 `X-Account`，并满足用户 IP 规则和机器人的账户绑定。风险摘要同样校验账户，版本只校验 JWT 和 IP。

两个文档均为 OpenAPI 3.0.3。`info.version` 从 `1.0.0` 起独立演进，破坏性变更更新主版本，兼容增加更新次版本，描述更正更新补丁版本。

## 访问与认证

- 开发 WebUI：`bot web --host 127.0.0.1 --port 8000`；绑定 `0.0.0.0` 或 `::` 必须传 `--password`，Basic Auth 用户名为 `banbot`。界面包含策略文件编辑与构建能力。
- 实盘 Dashboard：由 `api_server` 启用，登录和账户角色通过 `users` 配置；`enable: true` 时必须设置非空 `api_server.jwt_secret_key`（JWT 签名密钥，请勿泄露），否则拒绝启动。它与开发 WebUI 的 Basic Auth 相互独立。
- 实盘 `/api/kline`、`/api/kline/csv/upload`、`/api/ws` 不在 JWT 分组内；远程部署应限制监听或通过反向代理认证，不能仅凭 Dashboard 登录认为所有路由已受保护。

普通用户通过[快速开始](../guide/quick_local.md)和[实时交易](../guide/live_trading.md)配置服务。开发 API 的回测任务启动子进程，当前任务参数按空格拆分，相关输入/输出路径应避免空格。
