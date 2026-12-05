# WP8 浏览器助手与 skills

## 完成项

- 开发页与实盘仪表盘新增助手抽屉，支持 SSE 文本和工具事件、停止请求、浏览器本地对话、账户与页面上下文，以及回测、优化和订单引用。
- 助手使用现有 GLM 或 OpenAI 兼容模型和 MCP 注册表。开发端沿用 Web 鉴权与 `--mcp-write`。实盘沿用 JWT、账户范围和 MCP 权限上限。实盘写工具先返回影响预览，模型提供的确认字段会被移除。独立确认请求使用绑定用户、账户、动作和参数的一次性凭证。
- 嵌入研究、优化、实盘巡检三个工作流，通过开发端 `list_skills` 和 `get_skill` 读取。中英文接入文档包含客户端示例、助手配置与策略项目 AGENTS.md 片段。

## 改动文件

- Go：`web/agent/`、`web/dev/agent_api.go`、`web/live/agent_api.go`，以及开发端和实盘端的注册接线。GLM 流适配和测试在 `llm/`，工作流嵌入和测试在 `kb/`。
- 前端：`web/ui/src/lib/agent/`、两个布局、回测详情、优化页、实盘 K 线与订单页，以及双语消息。
- 文档：`doc/project/08_entry_opt_web_rpc.md`、`doc/project/README.md`、`bandoc/{zh-CN,en-US}/advanced/mcp.md`。

## 验证

- `go build ./...` 和 `TMPDIR=/private/tmp go test ./web/agent ./kb ./llm ./web/live ./web/dev ./web/mcp ./entry -count=1 -timeout=120s` 均通过。专项覆盖 SSE 工具循环、步数上限、超时、无模型配置、跨账户确认、参数篡改、重放和 GLM 增量工具调用。
- `npm run build`、`npm run check` 和 `node --test src/lib/agent/stream.test.mjs` 均通过。类型检查为 0 错误、15 条既有警告，SSE 客户端测试 2 项通过。
- Chrome 本地模拟验证了开发端回复流、任务链接、窄屏布局及实盘预览和确认。确认前请求数为 0，点击后为 1。

## 未完成与验证边界

- 下载结果包含任务 ID。下载任务目前没有独立的详情页。
- 模型工具协议、实盘确认和浏览器交互使用本地测试数据验证，未调用真实模型供应商或交易所账户。
