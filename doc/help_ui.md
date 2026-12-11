# BanBot UI 前端项目概述

## 项目整体概述
BanBot UI 是一个为量化交易机器人 BanBot 设计的前端项目。它提供了策略开发、回测、数据管理以及实盘机器人监控等功能。项目基于 SvelteKit 框架，使用 DaisyUI 和 TailwindCSS 进行样式设计，并采用 Vite 作为构建工具。

## 技术架构与实现方案
- **框架**: SvelteKit - 现代全栈Web框架
- **样式**: TailwindCSS + DaisyUI - 原子化CSS框架和组件库
- **构建工具**: Vite - 快速构建工具
- **图表**: KlineCharts - 专业的K线图表库
- **代码编辑**: CodeMirror - 集成代码编辑器
- **国际化**: Inlang + Paraglide - 多语言支持(中英文)
- **状态管理**: Svelte stores + svelte-persisted-store - 响应式状态管理及持久化
- **数据请求**: ofetch - 轻量级的HTTP请求库

## 核心文件索引

### 应用程序入口
- **src/app.html**: 主HTML模板文件，定义网页基本结构。
- **src/routes/+layout.svelte**: 全局布局，处理全局消息提醒和模态框。
- **src/routes/(dev)/+layout.svelte**: 开发环境布局，在共用外壳上登记分组导航、编译、日志抽屉和助手开关。
- **src/routes/dash/+layout.svelte**: 实盘监控环境布局，在共用外壳上登记分组导航和账户切换器。
- **src/lib/ui/**: 共用外壳与页面骨架组件（AppShell、PageHeader、Panel、Kpi、EmptyState、ThemeSwitch、PowCaptcha、Turnstile）。
- **src/style.css**: 全局样式文件，引入TailwindCSS和DaisyUI，定义明暗两套自定义主题、设计令牌以及表格、表单、面板的全局规则。

### 核心服务层
- **src/lib/netio.ts**: API通信核心,封装了 `getApi`、`postApi`、`getAccApi`、`postAccApi` 等函数,支持开发模式和实盘模式API调用,基于ofetch。
- **src/hooks.server.ts**: 服务端钩子,处理国际化路由。
- **src/hooks.ts**: 客户端钩子,处理国际化路由。

### 状态管理
- **src/lib/stores/site.ts**: 全站状态管理,包括API主机、加载状态、构建状态、iframe检测等。
- **src/lib/stores/alerts.ts**: 全局警告消息管理。
- **src/lib/stores/modals.ts**: 全局模态框（确认框、提示框）管理。
- **src/lib/stores/theme.ts**: 界面主题（light / dark / system），存于 localStorage `banbot-theme`，设置为 `<html data-theme>`；`app.html` 首屏内联脚本与之保持一致。
- **src/lib/dash/store.ts**: 实盘监控仪表盘状态,管理机器人账户列表、当前活动账户、持久化存储。

### 通用组件库
- **src/lib/Icon.svelte**: 全局图标组件。
- **src/lib/Alert.svelte**: 全局警告提示组件。
- **src/lib/Snippets.svelte**: 通用代码片段组件.
- **src/lib/SuggestTags.svelte**: 带建议的标签输入组件。
- **src/lib/treeview/**: 文件树视图组件。

### 工具函数库
- **src/lib/common.ts**: 通用数据和函数。
- **src/lib/dateutil.ts**: 日期和时间处理函数,基于dayjs。
- **src/lib/index.ts**: 库导出入口。

### 国际化
- **src/lib/paraglide/**: Paraglide国际化生成文件。
- **messages/**: 多语言消息文件 (zh-CN.json, en-US.json)。

### 配置文件
- **package.json**: 项目依赖和脚本配置。
- **vite.config.ts**: Vite 与 SvelteKit 配置（`adapter-static` 静态站点生成），集成 TailwindCSS 和 Paraglide。
- **tailwind.config.cjs**: TailwindCSS和DaisyUI配置。
- **tsconfig.json**: TypeScript配置。

## 功能模块组件

#### K线图表系统 (KLine)
- **src/lib/kline/Chart.svelte**: K线图主组件，封装了KlineCharts库。同时向 `src/lib/agent/uibus.ts` 登记助手 `ui_cmd` 处理器（navigate、setWatchlist、addOverlay、highlight、clear），助手绘制的内容统一放在 `agent_ui` 分组，`clear` 或换品种时整体移除；自选品种以按钮条显示在工具栏下方（存于 `ChartSave.curSymbols`）。
- **src/lib/kline/agentui.ts**: 结果协议到图表的纯函数映射：`markers` 变为 `barSignal` overlay（extendData 沿用既有拼写 `postion`，多空取最低/最高价定位，颜色经校验），`overlays` 只接受白名单名称（不含 trade、ruler、barSignal），`series` 按时间戳放入 `AgentSeriesValues` 指标的 `extendData`，另含高亮、时间范围限幅和品种宽松匹配。
- **src/lib/kline/MenuBar.svelte**: 图表菜单栏，提供周期、指标、设置等功能。
- **src/lib/kline/DrawBar.svelte**: 图表绘制工具栏。
- **src/lib/kline/mydatafeed.ts**: K线图数据源适配器，负责从后端获取数据。
- **src/lib/kline/chart.ts**: 图表配置和工具函数。
- **src/lib/kline/coms.ts**: K线图公共组件和工具。
- **src/lib/kline/indicators/**: 技术指标相关定义。
- **src/lib/kline/overlays/**: 图表覆盖层（绘图工具）定义。
- **src/lib/kline/figures/**: 自定义图形组件。
- **src/lib/kline/Modal*.svelte**: K线图相关的各种设置模态框。

#### 开发与回测 (Dev)
- **src/lib/dev/CodeMirror.svelte**: 用于策略和配置编辑的代码编辑器,支持Go和YAML语法高亮。`.js`/`.mjs` 文件当前以无高亮、无 Go 补全显示（未安装 `@codemirror/lang-javascript`，安装后在 `setValue` 中替换 `lang` 即可）。
- **src/lib/dev/AllConfig.svelte**: 展示所有配置项的抽屉组件。
- **src/lib/dev/DrawerDataTools.svelte**: 数据工具抽屉，提供数据下载、导入、导出等功能。
- **src/lib/dev/RangeSlider.svelte**: 范围选择滑块组件。
- **src/lib/dev/websocket.ts**: 用于接收后端实时消息的WebSocket客户端。
- **src/lib/dev/ban_hints.ts**: BanBot代码提示和自动完成配置。
- **src/lib/treeview/**: 用于展示策略文件目录的树形组件。
- **src/lib/series/SeriesViewer.svelte**: 任意时序数据查看器，选择数据源、SID、周期、字段与时间范围，以表格展示字段值。

#### 实盘监控 (Dashboard)
- **src/lib/dash/AddBot.svelte**: 添加（登录）机器人的入口，包装 `ConnectBot.svelte`，供 `/dash` 列表与仪表盘外壳使用。
- **src/lib/dash/ConnectBot.svelte**: 接入机器人对话框表单：连接码、地址、用户名、密钥，按 `auth_options` 的 `captcha` 字段显示内置 PoW 验证码或 Turnstile，分类显示登录错误与 429 倒计时，也用于重新登录。不保存密码。
- **src/lib/dash/connect.ts**: 连接码解析、地址规范化、登录错误分类、倒计时、凭证清理等纯函数（`connect.test.mjs`）。
- **src/lib/dash/connect-net.ts**: 读取 `auth_options`、登录请求（从 ofetch 错误取状态码、正文和 `Retry-After`）、机器人连通性探测、判断页面是否由机器人提供。
- **src/lib/dash/ExportPackage.svelte**: 导出部署包对话框：表单（含验证码方案单选：内置、Turnstile、不启用）、访问信息、构建进度、下载与部署步骤（`export-package.ts` 放请求构造与状态归一，`export-package.test.mjs`）。
- **src/lib/ui/PowCaptcha.svelte**: 内置工作量证明验证码：自动取题并求解，显示进度与已验证状态，过期前自动重新出题，登录后调用 `reset()` 重新出题；求解与 SHA-256 在 `src/lib/dash/pow.ts`（Worker 优先，失败回退主线程）。
- **src/lib/ui/Turnstile.svelte**: Cloudflare Turnstile 验证码组件（脚本加载在 `turnstile-loader.ts`）。
- **src/lib/dash/store.ts**: Dashboard的核心状态管理，包括机器人账户列表和当前活动账户。
- **src/lib/dash/approvals.ts**：通过当前账户的仪表盘 API 读取审批列表与详情、提交批准、拒绝或人工核实。`src/routes/dash/+layout.svelte` 在切换会话时清理列表，窗口重新聚焦或每 30 秒刷新待处理计数。审批功能停用时隐藏计数。
- **src/lib/agent/AgentPanel.svelte**：在实盘助手中展示写工具的影响预览及「查看审批」链接，并刷新侧栏计数。发送对话时带上 `ui:{v:1,ops}` 声明自己能执行 `ui_cmd`；收到 `ui_cmd{id,op,args}` 事件后交给 `uibus.ts` 执行，并以 `POST .../agent/ui_result {id,applied,reason,detail}` 回传结果。
- **src/lib/agent/uibus.ts**：页面 UI 命令总线。页面（目前是 K 线图）登记能处理的 op，面板与结果卡片调用 `runUICmd`；无处理器返回 `no_chart`，实盘页拒绝 `setWatchlist`（`readonly_live`），只做展示，不触发交易。
- **src/lib/agent/result.ts、ResultView.svelte**：解析工具或脚本结果里的 `{markers,overlays,series,symbols,table}`（也接受 `[{kind,...}]` 形式，并在 `data`、`data.output`、`data.result`、`data.ui_result` 中查找）。表格最多显示 50 行 12 列；品种列表复用 `PickList`，点选后跳转 K 线；有图表内容时提供「在图表上显示」「清除标注」。
- **src/lib/script/**：脚本管理。`api.ts` 是页面所需的最小 REST 约定（开发端 `/api/dev/script/*`，实盘只读 `/api/bot/script/*`），`diff.ts` 做行级差异，`ScriptManager.svelte` 展示脚本列表、版本、差异、能力清单、试跑，以及启用、回滚、停用（先取 `confirm_preview`，显示 `reasons`/`preview_hints`，勾选确认后才提交）。实盘版只读，提供审批页入口和待审批计数。
- **src/lib/order/**: 用于展示订单和持仓详情的组件。

## 路由页面

#### 开发环境路由 `(dev)`
- **src/routes/(dev)/+page.svelte**: 开发模式主页，包含快捷入口和文档链接，自动检测实盘模式并跳转。
- **src/routes/(dev)/strategy/+page.svelte**: 策略开发页面，包含文件树和代码编辑器。
- **src/routes/(dev)/backtest/new/+page.svelte**: 新建回测，支持参数网格。输入参数名到数值数组的 JSON 对象，例如 `{"lookback":[10,20]}`，最多提交 64 个组合。多个策略用 `run_policy.0.params.lookback` 等零起始索引指定参数。
- **src/routes/(dev)/backtest/+page.svelte**: 回测历史，支持取消排队或运行中的任务，按网格批次折叠，支持多选或从批次进入对比。
- **src/routes/(dev)/backtest/item/+page.svelte**: 回测报告和任务状态。「用此配置新建」加载历史快照，可直接重跑或查看编辑差异后提交。
- **src/routes/(dev)/backtest/compare/+page.svelte**: 对比 2 至 8 个任务的输入、绩效指标和可用的资产曲线。
- **src/routes/(dev)/optimize/+page.svelte**: 超参数优化页面。
- **src/routes/(dev)/data/+page.svelte**: 本地数据管理页面。
- **src/routes/(dev)/data/item/+page.svelte**: 单个品种的数据详情页。
- **src/routes/(dev)/data/download/+page.svelte**: 从助手的任务引用打开 K 线下载详情，查看品种、周期、时间窗和状态。
- **src/routes/(dev)/data/series/+page.svelte**: 开发环境中的任意时序数据查询页。
- **src/routes/(dev)/data/diagnostics/+page.svelte**、**.../audit/+page.svelte**: 数据诊断与审计页。
- **src/routes/(dev)/factor/+page.svelte**: 因子工作台：编辑配置草稿、校验并发起因子研究，结果由 `src/lib/factor/ResearchResults.svelte` 展示。
- **src/routes/(dev)/tasks/+page.svelte**: 开发任务中心：下载、导入、构建、回测和优化任务的列表与详情。
- **src/routes/(dev)/agent/+page.svelte**、**src/routes/(dev)/ai/+page.svelte**: 助手设置（`AgentSettings`）与 AI 连接（`ConnectAI`）。
- **src/routes/(dev)/setting/+page.svelte**: 全局配置、编译、语言、时区、主题等设置页面（右上角齿轮进入）。
- **src/routes/(dev)/trade/+page.svelte**: 实盘交易指引页面。

#### 实盘监控路由 `dash`
- **src/routes/dash/+page@.svelte**: 机器人列表和登录入口，需要重新登录的机器人显示重新登录入口。
- **src/routes/(dev)/bots/+page.svelte**: 开发端「实盘机器人」页：已接入机器人表格与连接状态、接入与重新登录对话框、导出部署包入口。
- **src/routes/dash/board/+page.svelte**: 机器人状态总览仪表盘。状态项可跳到预选日志主题。
- **src/routes/dash/strat_job/+page.svelte**: 策略任务管理页面。
- **src/routes/dash/approvals/+page.svelte**：侧栏「审批」打开当前账户的审批列表。`/dash/approvals?id=<审批 ID>` 打开对应详情，显示影响预览、派发结果、可用的 Hub 命令证据及对账结论。同账户管理员可刷新查看结论，并重新输入仪表盘密码标记需要人工核实的记录。详情保留核实人及时间。批准、拒绝和人工核实均要求操作者与申请人不同。
- **src/routes/dash/kline/+page.svelte**: 实盘K线图页面。
- **src/routes/dash/script/+page.svelte**: 实盘脚本只读列表、版本与差异，以及审批入口；启用、回滚、停用需要在审批页确认。
- **src/routes/(dev)/script/+page.svelte**: 研究端脚本管理页（`ScriptManager`，可试跑与启用）。
- **src/routes/dash/series/+page.svelte**: 当前机器人运行时的任意时序数据查询页。
- **src/routes/dash/factor/+page.svelte**: 当前机器人的因子运行状态。
- **src/routes/dash/exec/+page.svelte**: 执行页：账本与停机证据。
- **src/routes/dash/risk/+page.svelte**、**src/routes/dash/audit/+page.svelte**、**src/routes/dash/inspect/+page.svelte**: 风险、远程命令审计与节点巡检结果。
- **src/routes/dash/agent/+page.svelte**、**src/routes/dash/ai/+page.svelte**、**src/routes/dash/ai/safety/+page.svelte**: 助手设置、AI 连接与 AI 操作的安全说明。
- **src/routes/dash/perf/+page.svelte**: 账户收益表现统计页面。
- **src/routes/dash/order/+page.svelte**: 订单和持仓管理页面。
- **src/routes/dash/rebate/+page.svelte**: 账户资金流水页面。Hub 账户显示凭据归属说明。
- **src/routes/dash/setting/+page.svelte**: 查看白名单设置的运行值、已保存覆盖和重启状态，检查当前账户可见的通知渠道。
- **仪表盘关联诊断**: 策略任务、订单、K 线、时序、日志、审计和执行页可保留节点、账户、标的与时间窗跳转。订单详情显示事件链，执行页显示账本及停机证据。
- **src/routes/dash/tool/+page.svelte**: 交易所数据工具页面。Hub 账户显示凭据归属说明。
- **src/routes/dash/log/+page.svelte**: 机器人实时日志页面。

#### 独立页面
- **src/routes/kline/+page.svelte**: 一个独立的、可用于外部嵌入的K线图页面。

## 前端UI风格特征总结

开发后端由 `web/dev.DevServer` 持有任务列表、订单缓存、WebSocket 客户端和数据工具状态，通过注入的 Runtime 工厂为请求解析数据依赖。实盘后端由 `web/live.ApiServer` 使用对应 Runtime，前端切换机器人不会把后端任务状态合并为进程全局状态。统一配置与因子入口的能力以 [项目总览](project/README.md) 和 [因子指南](../bandoc/zh-CN/guide/factor.md) 为准；现有优化和订单报表界面不能替代因子研究产物。

### 1. 框架技术与基础风格
- **技术栈**: 采用 SvelteKit + TypeScript，组件化开发，利用 Svelte 5 的符文（Runes）进行状态管理。
- **UI风格**: 基于 DaisyUI 和 TailwindCSS，采用交易工作台的行业通行做法：中性面板、1px 边线分层、紧凑控件。主色只用于主操作、当前选中和链接，涨跌色只用于会涨跌的数值。颜色一律取自 `src/style.css` 的主题令牌。
- **布局**: 页面由页头（PageHeader）、指标行（Kpi）和带边线的面板（Panel）组成，表格与图表占据主区；代码编辑器、K 线和日志是铺满主区的全屏工作区。

### 2. 结构与交互
- **导航**: 两大模块 `(dev)` 和 `dash` 共用左侧分组导航栏加顶栏的外壳，命令面板（Cmd/Ctrl+K）可到达所有页面与常用操作。
- **交互组件**: 广泛使用模态框（Modal）和抽屉（Drawer）进行复杂交互，如设置、添加机器人、查看详情等，避免页面跳转。
- **状态提示**: 通过全局的 `Alert` 系统提供实时的操作反馈（成功、失败、警告）。加载状态通过全局 `loading` 指示器展示。

### 3. 数据与展示
- **数据可视化**: 核心是 `KlineCharts` 图表，提供了丰富的绘图工具和技术指标支持。统计数据多以表格（Table）和统计卡片（Stats）的形式展示。
- **代码展示**: 使用 `CodeMirror` 组件展示和编辑策略代码及配置文件，支持语法高亮。
- **国际化**: 所有面向用户的文本都通过 `inlang/paraglide` 进行国际化处理，支持中英文切换。

### 4. 代码风格与规范
- **组件化**: 功能高度组件化，可复用性强，如 `Icon`, `Modal`, `FormField` 等。
- **类型安全**: 全面使用TypeScript，接口和类型定义清晰（如 `types.d.ts`）。
- **代码分离**: 业务逻辑、UI组件和状态管理分离。API请求集中在 `netio.ts`，状态存储在 `stores` 目录，UI组件在 `lib` 和 `routes` 中。

### 整体风格简要描述：
以“功能优先、简洁高效”为核心，UI风格统一、一致性强。交互逻辑清晰，通过模态框和抽屉简化操作流程。代码结构模块化，易于维护和扩展。整体呈现出一种为专业交易者设计的、注重实用性和效率的工具型应用风格。
