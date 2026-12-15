# BanBot UI

banbot 的前端：SvelteKit（Svelte 5 runes、`adapter-static` 静态输出）+ TypeScript，样式为 TailwindCSS + daisyUI，K 线用 KlineCharts，代码编辑用 CodeMirror，请求用 ofetch，国际化用 inlang/paraglide（中英文）。后端接口与 WebSocket 契约见 [doc/project/08_entry_opt_web_rpc.md](../../doc/project/08_entry_opt_web_rpc.md)；`src/lib/api.gen.ts` 与 `ws.gen.ts` 由 `go generate ./web/opgen` 生成，不要手改。

## 开发与构建

要求 Node.js 22.17 或更高。

```bash
npm ci
npx @inlang/paraglide-js compile --project ./project.inlang --outdir ./src/lib/paraglide   # 生成 src/lib/paraglide
npm run dev        # 开发服务器
npm run check      # svelte-check
npm run lint       # prettier + eslint
npm run build      # 静态资源输出到 dist/
npm run preview
```

单元测试是 `src/**/*.test.mjs`、`scripts/*.test.{mjs,ts}`，基于 `node:test`，用 `node --test <文件>` 运行。

发布：后端 `web/ui/run.go` 在 `uidist/version.txt` 与 `core.UIVersion`（`core/data.go`）不一致时从发布页下载 `dist.zip`。修改前端并重新编译打包后，需把 `core.UIVersion` 更新为新版本号；`.github/workflows/node.js.yml` 在前端文件变更后自动编译并上传 `dist` 构建物。

## 界面约定

- 主题令牌与全局规则在 `src/style.css`（明暗两套 daisyUI 自定义主题），页面不写死色值。主色只用于主操作、当前选中和链接，涨跌色只用于会涨跌的数值。主题（light / dark / system）存于 localStorage `banbot-theme`，写入 `<html data-theme>`，`app.html` 首屏内联脚本与之一致。
- 页面由 `PageHeader`、`Kpi` 与带边线的 `Panel` 组成；代码编辑器、K 线和日志是铺满主区的工作区。外壳 `AppShell`（左侧分组导航加顶栏）与命令面板（Cmd/Ctrl+K，`src/lib/palette/`）由 `(dev)` 与 `dash` 两个布局共用。
- 导航入口在 `src/routes/(dev)/+layout.svelte` 与 `src/routes/dash/+layout.svelte` 的 `navGroups` 中登记。
- 复杂交互用模态框和抽屉，操作反馈走全局 `Alert`（`stores/alerts.ts`），确认框走 `stores/modals.ts`。
- API 请求集中在 `src/lib/netio.ts`（`getApi`、`postApi`、`getAccApi`、`postAccApi`，分别对应开发端与实盘账户接口）。
- 所有面向用户的文案走 paraglide：`import * as m from '$lib/paraglide/messages.js'; m.hello()`。新增文案用 `node scripts/add-msg.mjs <key> "<中文>" "<English>"`，同时写入 `messages/zh-CN.json` 与 `messages/en-US.json`；新增语言需在 `project.inlang/settings.json` 登记并在 `messages/` 添加文件。
- 云端指标：后端提供 `/kline/all_inds` 与 `/kline/calc_ind`，参数见 `src/lib/kline/indicators/cloudInds.ts`。

## 源码结构

| 路径                                                                            | 内容                                                                                                                                                                                  |
| ------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/app.html`、`src/hooks.ts`、`src/hooks.server.ts`                           | HTML 模板；国际化路由钩子                                                                                                                                                             |
| `src/routes/+layout.svelte`                                                     | 全局布局：消息提醒与模态框                                                                                                                                                            |
| `src/lib/ui/`                                                                   | 外壳与页面骨架：`AppShell`、`PageHeader`、`Panel`、`Kpi`、`EmptyState`、`ThemeSwitch`、`DateTimeInput`、`PnlCurve`，以及验证码组件 `PowCaptcha`、`Turnstile`                          |
| `src/lib/stores/`                                                               | 全站状态（`site`、`alerts`、`modals`、`theme`、`timezone`）                                                                                                                           |
| `src/lib/kline/`                                                                | K 线图：`Chart.svelte`、菜单与绘图工具栏、`mydatafeed.ts` 数据源、`indicators/`、`overlays/`、`figures/`、各设置模态框                                                                |
| `src/lib/dev/`                                                                  | 开发端：`CodeMirror.svelte`（Go/YAML 高亮；`.js`/`.mjs` 无高亮）、配置抽屉、数据工具抽屉、首次配置向导（`Setup*`、`onboarding.ts`）、`websocket.ts` 实时消息、`ban_hints.ts` 代码提示 |
| `src/lib/dash/`                                                                 | 实盘监控：机器人列表与接入（`ConnectBot`、`connect*.ts`）、部署包导出（`ExportPackage`）、审批（`approvals.ts`）、诊断跳转、日志、账户快照、生命周期、PoW 验证码求解（`pow.ts`）      |
| `src/lib/agent/`、`src/lib/ai/`                                                 | 内置助手面板、结果渲染与页面命令总线；外部 AI 客户端连接与安全说明                                                                                                                    |
| `src/lib/backtest/`、`src/lib/optimize/`、`src/lib/factor/`、`src/lib/results/` | 回测对比与出处、超参数优化报告、因子工作台与研究结果、统一报告与收益分析                                                                                                              |
| `src/lib/series/`、`src/lib/order/`、`src/lib/script/`                          | 任意时序数据查看器、订单与持仓详情及生命周期、脚本管理（版本、差异、试跑、启用/回滚/停用）                                                                                            |
| `src/lib/treeview/`                                                             | 文件树（改自 svelte-treeview-dnd）                                                                                                                                                    |
| `src/lib/netio.ts`、`common.ts`、`dateutil.ts`、`cursor.ts`                     | 请求封装与通用函数                                                                                                                                                                    |
| `messages/`、`project.inlang/`                                                  | 语言文件与 inlang 项目                                                                                                                                                                |
| `scripts/`                                                                      | `add-msg.mjs` 与导航、分页、审批对账等 node 测试                                                                                                                                      |

## 路由

- `(dev)`（研究与开发）：`/` 主页（检测到实盘模式时跳转）、`strategy`、`backtest`（`new` 新建含参数网格、列表、`item` 报告、`compare` 对比 2 至 8 个任务）、`optimize`、`data`（`item`、`download`、`series`、`diagnostics`、`diagnostics/audit`）、`factor`、`script`、`tasks`、`bots`（已接入机器人与部署包导出）、`agent`、`ai`、`setting`、`trade`。
- `dash`（实盘机器人，经 `/dash` 列表选择并登录机器人）：`board`、`strat_job`、`order`、`kline`、`series`、`factor`、`exec`、`risk`、`audit`、`inspect`、`perf`、`rebate`、`script`、`approvals`、`setting`、`tool`、`log`、`agent`、`ai`、`ai/safety`。
- `/kline`：可外部嵌入的独立 K 线页。

## 行为约定

- **新建回测的参数网格**：输入参数名到数值数组的 JSON 对象，如 `{"lookback":[10,20]}`，最多提交 64 个组合；多个策略用 `run_policy.0.params.lookback` 这类零起始索引。
- **助手与页面命令**：`AgentPanel` 发送对话时带 `ui:{v:1,ops}` 声明可执行的 `ui_cmd`；收到 `ui_cmd{id,op,args}` 后交给 `agent/uibus.ts`，并以 `POST .../agent/ui_result {id,applied,reason,detail}` 回传。页面（目前是 K 线图）登记可处理的 op（navigate、setWatchlist、addOverlay、highlight、clear）；无处理器返回 `no_chart`，实盘页拒绝 `setWatchlist`（`readonly_live`），只展示不触发交易。助手绘制的内容放在 `agent_ui` 分组，`clear` 或换品种时整体移除。
- **结果协议**：`agent/result.ts` 解析工具或脚本结果里的 `{markers,overlays,series,symbols,table}`（也接受 `[{kind,...}]`，并在 `data`、`data.output`、`data.result`、`data.ui_result` 中查找）。`kline/agentui.ts` 把它映射到图表：`markers` 成为 `barSignal` overlay，`overlays` 只接受白名单名称，`series` 按时间戳放入 `AgentSeriesValues` 指标。表格最多显示 50 行 12 列。
- **实盘审批**：控制台显示当前账户待处理数（切换会话时清空，窗口聚焦或每 30 秒刷新，审批功能停用时隐藏）。`/dash/approvals?id=<32 位十六进制编号>` 展示影响预览、执行结果、可用的 Hub 命令证据和对账结论；与申请人不同的同账户管理员重新输入自己的密码后可批准、拒绝或把待人工核实的记录标记为已核实，冲突时页面重新加载状态。助手在 `tool_result.result.data.confirmation_required` 为 `true` 时用同一结果里的 `approval_id` 显示审批入口。
- **脚本管理**：`src/lib/script/api.ts` 是页面所需的最小 REST 约定（开发端 `/api/dev/script/*`，实盘只读 `/api/bot/script/*`）。启用、回滚、停用先取 `confirm_preview`，显示 `reasons` 与 `preview_hints`，勾选确认后才提交；实盘页只读并提供审批入口。
- **接入机器人**：`ConnectBot` 接受连接码、地址、用户名、密钥，按 `auth_options` 的 `captcha` 字段显示内置 PoW 验证码或 Turnstile，分类显示登录错误与 429 倒计时；不保存密码。
- **后端边界**：开发后端 `web/dev.DevServer` 持有任务、订单缓存、WebSocket 和数据工具状态；实盘后端 `web/live.ApiServer` 使用各自 Runtime，前端切换机器人不合并后端状态。
