# WP15 UI 与 Agent 收尾

## 完成项

- 浏览器助手默认仅在本地显示订单、余额、持仓及相关工具结果。选中的模型需显式配置 `agent_share_trading_data: true` 才能接收这些结果。面板显示服务端当前状态，对话按外发设定分开存储。浏览器工具结果和人工确认流程继续可用。
- 流水与工具页先查当前账户的凭据归属。Hub 机器人显示凭据由 Hub 持有的说明，页面不再发起该账户的私有交易所请求。
- 总览四个状态项跳转到预选的日志主题。连接和对账主题保留执行面板入口，日志继续支持实时更新及加载历史。
- 开发助手的 K 线下载任务引用进入 `/data/download?id=`。详情显示任务 ID、品种、周期、请求窗口和状态，运行中每三秒刷新。
- MCP 冒烟命令启动真实 `web --mcp`，验证工具发现、提交、状态查询、取消及终态。用本地市场快照和临时静态占位页启动，缺少本地条件时输出 `SKIP`。
- stdio 的成功任务工具响应包含 `notice`，提示宿主退出后运行中的任务停止。

## 改动文件

- 外发策略及测试在 `llm/config.go`、`web/agent/{agent,http,privacy,agent_test,privacy_test}.go`、`web/ui/src/lib/agent/{api.ts,AgentPanel.svelte}`。
- Hub 能力接口、注册和测试在 `web/live/{private_exchange_data,private_exchange_data_test,biz}.go`。页面涉及 `web/ui/src/lib/dash/PrivateExchangeData.svelte`、`routes/dash/{rebate,tool}/+page.svelte`。
- 状态跳转和筛选涉及 `web/ui/src/routes/dash/{board,log}/+page.svelte`、`src/lib/dash/{log-topic.ts,log-topic.test.mjs}`。
- 下载详情涉及 `web/dev/{download_task,download_task_test,api_dev}.go`、`web/ui/src/routes/(dev)/data/download/+page.svelte` 和助手引用。前端文案追加到两份 `web/ui/messages/` JSON。
- stdio 提示及测试在 `web/mcp/{registry,transport,stateless,transport_test}.go`，冒烟命令、测试和使用说明在 `scripts/mcp-smoke/`。
- 配置和页面行为同步到 `doc/config.yml`、`doc/help_ui.md`、`doc/project/{01_foundation,08_entry_opt_web_rpc}.md` 和 `bandoc` 中英文 MCP 指南。

## 测试

- `go build ./...` 通过。使用 `TMPDIR=/private/tmp` 时，`web/dev` 的下载详情、下载任务和提交幂等专项通过，`web/agent`、`web/mcp`、`web/live`、`scripts/...`、`config`、`llm`、`entry` 测试通过。
- `web/dev` 整包复跑仍有并行包的 `TestWP12WebBasicAuth` 失败，断言的挑战头与实际 `basic realm=BanBot WebUI` 不一致。
- `web/ui` 在独立构建目录执行 `npm run build` 通过。可用相同目录复核的 `npm run check` 仍有 12 个范围外错误，涉及回测详情变量初始化及回测新建、数据详情的只读 URL 参数类型。相关 Node 测试 5 项通过。
- Chrome 本地模拟确认助手两种外发状态、下载引用及任务从运行中刷新到完成。Hub 流水和工具页显示凭据说明，私有接口请求数为 0。总览四项均带主题参数，点击行情项后仅显示匹配日志。
- 真实 `web --mcp` 使用本地 TimescaleDB、市场快照与临时策略启动。在禁止 Go 模块下载并将外网 HTTP 代理指向不可用地址时，工具发现、提交、状态查询、取消及取消后复查通过。缺参数时 `SKIP` 并退出 0。实际回测在启动后取消。

## 实现边界

- 状态跳转使用已加载日志的关键词主题筛选。连接和对账通过日志页进入原执行面板，以保持与并行执行页改动隔离。日志事件关联和可持久化时间轴需另行提供事件数据。
- 下载详情读取现有 `data_download` 任务记录，提供当前保存的状态与进度。细分阶段、记录计数与独立失败明细需任务执行层另行输出。旧网页发起的无任务 ID 数据操作保持原流程。
- 交易数据保护控制浏览器助手自动发给模型的工具结果与实盘上下文。聊天输入仍发送给模型。旧对话保留在启用外发后可见的历史中。验证使用模拟模型和账户，未连接真实供应商或交易所。
- 共用路由文件仅追加注册。策略、撮合、回测和优化算法，以及存储和任意时序字段语义维持原实现。
