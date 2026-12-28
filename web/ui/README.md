# BanBot UI

banbot 的前端：SvelteKit（Svelte 5 runes、`adapter-static` 静态输出）+ TypeScript，样式为 TailwindCSS + daisyUI，K 线用 KlineCharts，代码编辑用 CodeMirror，请求用 ofetch，国际化用 inlang/paraglide（中英文）。后端接口与 WebSocket 契约见 [doc/project/08_entry_opt_web_rpc.md](../../doc/project/08_entry_opt_web_rpc.md)；`src/lib/api.gen.ts` 与 `ws.gen.ts` 由 `go generate ./web/opgen` 生成，不要手改。

## 开发与构建

要求 Node.js 22.17 或更高。

```bash
npm ci
npm run dev        # 开发服务器
npm run check      # 先生成文案，再 svelte-check
npm run lint       # prettier + eslint
npm test           # node --test
npm run build      # 静态资源输出到 dist/
npm run preview
```

`src/lib/paraglide`（已忽略）由 `npm run messages` 生成，`check`、`lint`、`test` 会先运行它，`dev`、`build` 由 vite 插件生成；两者共用 `paraglide.config.js`。单元测试是 `src/**/*.test.mjs`、`scripts/*.test.{mjs,ts}`，基于 `node:test`，用 `node --test <文件>` 运行。需要交互的组件测试用 `src/lib/advice/mount-helper.mjs`（vite 打包真实组件，挂载到 happy-dom，请求函数由测试替换）。

发布：后端 `web/ui/run.go` 在 `uidist/version.txt` 与 `core.UIVersion`（`core/data.go`）不一致时从发布页下载 `dist.zip`。修改前端并重新编译打包后，需把 `core.UIVersion` 更新为新版本号；`.github/workflows/node.js.yml` 在前端文件变更后自动编译并上传 `dist` 构建物。

## 界面约定

- 主题令牌与全局规则在 `src/style.css`（明暗两套 daisyUI 自定义主题），页面不写死色值。主色只用于主操作、当前选中和链接，涨跌色只用于会涨跌的数值。主题（light / dark / system）存于 localStorage `banbot-theme`，写入 `<html data-theme>`，`app.html` 首屏内联脚本与之一致。
- 页面由 `PageHeader`、`Kpi` 与带边线的 `Panel` 组成；代码编辑器、K 线和日志是铺满主区的工作区。外壳 `AppShell`（左侧分组导航加顶栏）与命令面板（Cmd/Ctrl+K，`src/lib/palette/`）由 `(dev)` 与 `dash` 两个布局共用。
- 导航入口在 `src/routes/(dev)/+layout.svelte` 与 `src/routes/dash/+layout.svelte` 的 `navGroups` 中登记。
- 复杂交互用模态框和抽屉，确认框走 `stores/modals.ts`。操作反馈走全局 toast：`stores/alerts.ts` 的 `alerts.error/warning/info/success(text, secs?)`，由根布局 `routes/+layout.svelte` 渲染唯一的 `.bb-toasts` 容器（`Alert.svelte`），多条纵向堆叠、相同内容合并为 `×N`、可手动关闭、悬停暂停计时；省略 `secs` 时成功/信息 3 秒、警告 5 秒、错误按字数 6 至 30 秒，传 0 不自动关闭。K 线图 `Chart.svelte` 复用同一个全局 store。
- 共享原语（`src/lib/ui/`，均从 `$lib/ui` 导入，新增 props 都是可选）：
  - 布局与容器：`PageHeader`（`description` 一句话，`descriptionTip`/`compact` 把说明折成标题旁提示，`hint`、`titleMono`、`sticky`）、`Panel`（`hint`、`id`、`meta`、`toolbar`、`dense`、`maxHeight`、`loading`、`error`/`onretry`、`stickyFooter`）、`Kpi`（`tone`、`hint`、`href`、`unit`、`delta`、`mono`、`loading`；值与副标题单行省略并带 `title`）、`Disclosure`（折叠区，可记忆状态）、`Notice`（内联提示条，`tone` info/ok/warn/error）。
  - 状态与空态：`EmptyState`（`compact`、`tone` neutral/error/loading/filtered、`onclear`/`onretry`）、`EmptyRow`（表格内空行）、`Skeleton`、`StatusBadge`/`EnvBadge`/`SideTag`（后端原值经 `status.ts` 的 `normalizeStatus/normalizeEnv/normalizeSide` 归一后映射为本地化文案与颜色，始终带文字）。
  - 文本与交互：`Tip`（hover/focus 提示，替代字段说明段落）、`Trunc`（单行或多行省略，自动 `title`，可选等宽与复制）、`CopyButton`、`Pagination`（旧的 `Snippets.svelte` 的 `pagination` snippet 委托给它）、`FilterBar`（行内筛选表单）。
  - 全局类（`src/style.css`）：页面宽度 `bb-page`（全宽）、`bb-page-mid`（112rem）、`bb-page-narrow`/`bb-page-form`（78rem）、`bb-page-wide`（120rem），1920px 起页边距加宽；`bb-split`（主区 + 侧栏摘要，1280px 起双栏）、`bb-master-detail`、`bb-stack`、`bb-row`；`bb-trunc`、`bb-cell-trunc`、`bb-cell-wrap`、`bb-id`；`bb-disc`（原生 `details` 折叠样式）、`bb-alert`、`bb-group-row`、`bb-log`、`bb-skel`、`bb-table-scroll`。含 `table-pin-rows` 的 `bb-panel-flush` 默认限高 `min(70dvh,40rem)`，使表头吸附生效。
  - 令牌：字号 `text-label`（0.8125rem）、`text-caption`（0.78rem），正文 `text-sm`；`--bb-field-border`（输入框与默认按钮边框，对面板底对比度不低于 3:1）；`--bb-z-*` 层级与 `--bb-shadow-float/modal` 阴影；序列色 `--bb-series-N` 只用于线和色块，文字用 `--bb-muted`。
  - 数字格式：`$lib/format.ts`（经 `$lib/common` 也可导入）的 `fmtNum`、`fmtPct`、`fmtMoney`、`fmtPnl` 对空值、NaN、Infinity 返回 `-`，千分位固定用英文逗号；时间戳用 `dateutil.ts` 的 `fmtTime`（0 与非法值返回 `-`）。
  - `Icon` 默认 `aria-hidden`；传 `title` 时输出 `role="img"` 与 `<title>`。
- API 请求集中在 `src/lib/netio.ts`（`getApi`、`postApi`、`getAccApi`、`postAccApi`，分别对应开发端与实盘账户接口）。
- 所有面向用户的文案走 paraglide：`import * as m from '$lib/paraglide/messages.js'; m.hello()`。新增文案用 `node scripts/add-msg.mjs <key> "<中文>" "<English>"`，同时写入 `messages/zh-CN.json` 与 `messages/en-US.json`；新增语言需在 `project.inlang/settings.json` 登记并在 `messages/` 添加文件。
- inlang 的两个插件是 `package.json` 的开发依赖，`project.inlang/settings.json` 按 `node_modules` 本地路径加载，编译文案不访问 CDN。插件缺失时 `paraglide.config.js` 直接报错；`messages.js` 为空或过期时，执行 `npm ci`，删除 `src/lib/paraglide`（以及旧的 `project.inlang/cache`），再 `npm run messages`。
- 云端指标：后端提供 `/kline/all_inds` 与 `/kline/calc_ind`，参数见 `src/lib/kline/indicators/cloudInds.ts`。
- 键盘与无障碍（共享行为在 `src/lib/ui/a11y.ts`）：
  - 弹层用 `use:trapFocus`（焦点移入、Tab 循环、Esc 关闭、还给触发元素）；`Modal` 带「取消」按钮时焦点从取消开始，自绘确认区用 `use:focusOnMount` 放在取消上；危险表单的输入框加 `use:noEnterSubmit`。
  - `role="tablist"` 用 `use:tabKeys`，`role="menu"` 用 `use:menuKeys`，原生下拉用 `use:closeOnEscape`，行内表单用 `use:escapeCancels`（取消后把焦点还给打开它的按钮），toast 容器用 `use:toastFocus`。根布局的 `keepFocusWhenBusy` 在按钮忙碌结束后归还焦点；`keepScrollersFocusable` 让出现滚动条且没有可聚焦控件的区域进入 Tab 序列并命名，新增滚动区无须单独处理。
  - `summary` 内不放交互控件；`Disclosure` 带 `hint` 或 `actions` 时改用独立的开关按钮。
  - K 线画布的文字替代在 `lib/kline/ChartSummary.svelte`：读屏可达的摘要（不逐笔播报）与工具条「以表格查看」最近 200 根 K 线；订单生命周期的小 K 线图（`order/OrderEventChart.svelte`）复用它。
  - 外壳提供「跳到主要内容」链接，实盘另有直达暂停/平仓控制的链接。每页一个 `h1`；只有图标的控件带 `aria-label`，可见文字须包含在可访问名称里。
  - 文字对比度不低于 4.5:1、状态不只靠颜色；点击目标不小于 24px（根字号为 15px，尺寸下限用 `min-h-[24px]` 这类像素值，不用 `min-h-6`；表格内 `.checkbox` 已由全局样式放大命中区），手机上的暂停/平仓类主操作加 `bb-tap`（44px）。

## 源码结构

| 路径                                                                            | 内容                                                                                                                                                                                     |
| ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `src/app.html`、`src/hooks*.ts`                                                 | HTML 模板；国际化路由钩子                                                                                                                                                                |
| `src/routes/+layout.svelte`                                                     | 全局布局：toast 容器与模态框                                                                                                                                                             |
| `src/lib/ui/`                                                                   | 外壳与页面骨架：`AppShell`、`PageHeader`、`Panel`、`Kpi`、`EmptyState`、共享原语（见「界面约定」）、`ThemeSwitch`、`DateTimeInput`、`PnlCurve`，以及验证码组件 `PowCaptcha`、`Turnstile` |
| `src/lib/stores/`                                                               | 全站状态（`site`、`alerts`、`modals`、`theme`、`timezone`）                                                                                                                              |
| `src/lib/kline/`                                                                | K 线图：`Chart.svelte`、菜单与绘图工具栏、`mydatafeed.ts` 数据源、`indicators/`、`overlays/`、`figures/`、各设置模态框                                                                   |
| `src/lib/dev/`                                                                  | 开发端：`CodeMirror.svelte`（Go/YAML 高亮；`.js`/`.mjs` 无高亮）、配置抽屉、数据工具抽屉、首次配置向导（`Setup*`、`onboarding.ts`）、`websocket.ts` 实时消息、`ban_hints.ts` 代码提示    |
| `src/lib/dash/`                                                                 | 实盘监控：机器人列表与接入（`ConnectBot`、`connect*.ts`）、部署包导出（`ExportPackage`）、审批（`approvals.ts`）、诊断跳转、日志、账户快照、生命周期、PoW 验证码求解（`pow.ts`）         |
| `src/lib/agent/`、`src/lib/ai/`                                                 | 内置助手面板、结果渲染与页面命令总线；外部 AI 客户端连接与安全说明，及 `/ai` 页的破坏性操作批准（`PendingConfirms.svelte`）                                                              |
| `src/lib/backtest/`、`src/lib/optimize/`、`src/lib/factor/`、`src/lib/results/` | 回测对比与出处、超参数优化报告、因子工作台与研究结果、统一报告与收益分析                                                                                                                 |
| `src/lib/series/`、`src/lib/order/`、`src/lib/script/`                          | 任意时序数据查看器、订单与持仓详情及生命周期、脚本管理（版本、差异、试跑、启用/回滚/停用）                                                                                               |
| `src/lib/treeview/`                                                             | 文件树（改自 svelte-treeview-dnd）                                                                                                                                                       |
| `src/lib/netio.ts`、`common.ts`、`format.ts`、`dateutil.ts`、`cursor.ts`        | 请求封装与通用函数                                                                                                                                                                       |
| `messages/`、`project.inlang/`                                                  | 语言文件与 inlang 项目                                                                                                                                                                   |
| `scripts/`                                                                      | `add-msg.mjs` 与导航、分页、审批对账等 node 测试                                                                                                                                         |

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
- **分块加载失败**：`src/hooks.client.ts` 监听 `vite:preloadError`（多见于机器人升级后仍开着的旧标签页），经确认框询问是否重新加载；`src/lib/chunk-recovery.ts` 保证重载后 60 秒内不再询问，不会形成循环。客户端路由跳转时若构建版本已变，SvelteKit 自身也会整页重载。
- **后端边界**：开发后端 `web/dev.DevServer` 持有任务、订单缓存、WebSocket 和数据工具状态；实盘后端 `web/live.ApiServer` 使用各自 Runtime，前端切换机器人不合并后端状态。
