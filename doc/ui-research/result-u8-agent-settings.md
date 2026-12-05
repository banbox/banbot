# u8-agent-settings 交付结果

## 完成项

- 开发端 `/agent` 和仪表盘 `/dash/agent` 提供双语 Agent 设置。页面显示模型配置、所选账户或研究工作区、交易数据外发状态、可见工具与权限上限，并从两端导航和助手面板提供入口。
- 连通性测试复用助手选中的服务端模型和并发配额。仅在用户点击时发送固定消息，最长等待 10 秒。结果使用脱敏原因码，区分未配置、凭据拒绝、限频、繁忙、超时、服务不可用和其他模型错误。开发端检查同源访问，实盘沿用 JWT、账户归属及权限检查。
- 页面按传输方式生成 Claude Code、Codex、Cursor 片段。开发端显示已启用的 HTTP 回环端点，并支持本机 stdio。实盘端点按选中的机器人地址解析，认证头使用客户端环境变量。实盘交易操作仍由既有助手权限和确认流程处理。
- 未配置模型、HTTP MCP 关闭、未选择账户、加载中和请求失败均有对应状态。两端链接到同语言接入指南。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 共享设置和模型探测 | `web/agent/{http,settings,settings_test}.go` |
| 开发端 API、监听地址与测试 | `web/dev/{agent_api,agent_api_test,main,mcp_runtime,runtime}.go` |
| 实盘 API 与测试 | `web/live/{agent_api,agent_api_test}.go` |
| 共享设置页、片段生成与测试 | `web/ui/src/lib/agent/{AgentPanel.svelte,AgentSettings.svelte,settings.ts,settings.test.mjs}` |
| 路由、导航和窄屏顶栏 | `web/ui/src/routes/(dev)/{+layout.svelte,agent/+page.svelte}`、`web/ui/src/routes/dash/{+layout.svelte,agent/+page.svelte}` |
| 翻译 | `web/ui/messages/{en-US,zh-CN}.json` |
| 文档 | `doc/project/08_entry_opt_web_rpc.md`、`bandoc/{en-US,zh-CN}/advanced/mcp.md` |

## 验证结果

- `TMPDIR=/private/tmp go build ./...` 通过。
- `TMPDIR=/private/tmp go test ./web/agent ./web/dev ./web/live ./web/mcp` 和同包 `go vet` 通过。回归覆盖默认权限、工具过滤、跨账户请求、缺失或无效授权、跨源请求、路径穿越和命令注入参数、模型超时与上游错误脱敏。
- `npm run build`、`npm run check` 通过。最终类型检查为 0 错误、28 条既有警告。新组件与消息使用工作树内的相对导入，以适配共享 `node_modules` 下的类型解析。
- `node --test src/lib/agent/*.test.mjs` 共 6 项通过，覆盖三种客户端片段、危险端点输入、环境变量认证占位和既有流解析。
- Chrome 使用生产构建和模拟 API 验证中英文页面、390 px 与 1440 px 视口。390 px 下两端无横向溢出，仪表盘在侧栏展开及账户菜单打开时仍保持视口宽度。验证了剪贴板、模型成功与认证失败提示、权限错误后重试、无模型引导和未选账户的空状态。
- `git diff --check` 通过。

## 性能说明

- 设置 GET 在 Web 控制面读取模型配置状态、账户与已注册的工具元数据。工具目录查询不调用工具，也不访问行情、订单或回测产物。
- 模型探测由表单按钮单次触发，使用固定消息、现有并发配额和有界超时。调用发生在 Web 请求中。
- 端点展示、片段生成和复制在浏览器内完成。导航、翻译及文档变更也不进入服务端计算路径。
- 变更限于 Web 和文档，涉及的请求均位于逐 bar/tick、撮合、下单、回测和优化循环之外。按任务规则免跑 `scripts/perf/compare.py`，本任务无实测性能百分比。

## 验证缺口与集成事项

- 当前分支在页面内生成片段。统一 `a2-mcp-install` 的生成入口由集成会话处理。
- 模型网络测试使用模拟 OpenAI 兼容和 GLM 服务。三种客户端验证到配置格式，尚未使用实际客户端凭据连接生产服务。
- 开发设置 API 要求与 Web 服务同源。使用独立 Vite 服务器连接开发 API 时需要同源代理，正常部署由 Banbot 同源提供静态页面与 API。
