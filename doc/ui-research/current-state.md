# banbot UI 与后端接口现状（只读调研）

> 基于 main（d3fda2b）源码与 `doc/project/` 文档整理。行号仅作定位参考。

## 1. 文档中的 web/UI/RPC 要点

**`doc/project/README.md`**
- 入口层含 `web（dev/live/base/ui）`；基础层含 `rpc`、`llm`。`web`/`rpc`/`live` 负责监控、控制与通知。
- 前端 `web/ui`：SvelteKit 3 + Vite 8，编译为静态资源；发版需先改 `core/data.go` 的 `Version`，改了前端还要更新 `UIVersion`。
- 时区：命令与日志用服务端展示时区，浏览器界面用浏览器偏好，交互时间输入转 Unix 毫秒。
- 新增 Web API / 前端页面先看 `08_entry_opt_web_rpc.md` 与 `doc/help_ui.md`。

**`doc/project/08_entry_opt_web_rpc.md`**
- `web/base` 共享 API（K 线、CSV、指标、WebSocket）；`web/dev` 开发 Web（策略文件、回测任务、构建、数据工具）；`web/live` 实盘 API（JWT、账户/订单/收益/配置）；`web/ui` 静态资源下载与服务。
- 技术栈：SvelteKit 3、Svelte 5、TypeScript 6、Tailwind 4、DaisyUI 5、klinecharts、CodeMirror、Paraglide（中英文），Node >= 22.17。请求集中在 `src/lib/netio.ts`。
- 开发 Web：`web` 命令，`--host`（默认 127.0.0.1）、`--port`（8000）、`--password`（basic auth，用户名固定 `banbot`）；CORS `*`。首参数为 `-xxx` 时隐式启动开发 Web。
- Web 回测：`POST run_backtest` 写入 `ormu.Task` → 调度器以子进程 `banbot backtest <args>` 运行 → 解析 `uiPrg` 进度 → 读取 `report` 目录。参数用空格切分，路径不能含空格。
- 实盘 API：`/api/kline`、`/api/csv`、`/api/ws` 无鉴权；`/api/bot` 走 JWT（`X-Authorization: Bearer`，HS256，默认 168 小时）+ `X-Account`（与 `AccRoles` 比对）；`/api` 下公开 `/login`、`/ping`、`/strat_call`。
- **execution 机器人只在恰有一个账户时启动仪表盘 API**（`accountDashboardConfig`）。
- 配置键：`api_server.{bind_ip,port,jwt_secret_key,users[],cors_origins}`、`rpc_channels.*`、`llm_models.*`。
- rpc：`SendMsg` 通知总线；渠道有企业微信、通用 Webhook、Email、Telegram。Telegram 命令：`/orders /close /status /disable /enable /help /menu`，分 banconn 仪表盘中转与自建 bot 两种模式。
- 静态资源：`uidist/version.txt` 与 `core.UIVersion` 不一致时从 GitHub/Gitee 下载 `dist.zip`。
- 已知限制：无鉴权分组需绑定 127.0.0.1 或由反代认证；`web/base/indicators.go` 硬编码 binance；Telegram 无内部白名单；登录比较明文密码。

**`doc/project/05_biz_orders_live.md`**
- `live.CryptoTrader` 是 execution 机器人借用的外壳：`StartWebAPI` / `PublishSeries` 管理仪表盘 API 并向订阅者推送行情。
- 远程命令（web / telegram / cli）统一经 `biz.RemoteCommandService`，带幂等键与限频；新增远程动作要在 `remote_command.go` 加常量与 runner。
- 仪表盘在 execution 路径上的行为：余额取自 execution 账本（结算币种一行，无按币种钱包）；`/close_exg_pos` 一律拒绝；Hub 机器人不持有凭据，`/orders?source=exchange|position`、`/incomes`、`/start_down_trade`、`/get_down_trade` 拒绝；因子-only Hub 机器人只读，`/exit_order` 返回 `errNoOrderManager`。
- gRPC `biz/data_server.go`（FeaFeeder，默认 `:6789`）是独立的数据服务，不属于 UI。

## 2. 前端页面（`web/ui/src/routes`）

**(dev) 开发端** — 顶栏菜单：策略、回测、数据、实盘；右上有构建、设置、日志抽屉（读 `/dev/logs`）。

| 路由 | 功能 |
| --- | --- |
| `/` | 首页，`/ping` 探活 |
| `/strategy` | 策略文件树 + CodeMirror 编辑（Go/YAML，带 banbot 提示）；新建/重命名/剪切/复制/删除文件；按模板新建策略 |
| `/backtest` | 回测任务列表，筛选、备注、批量删除报告、多任务资产对比（新窗口打开 `compare_assets`） |
| `/backtest/new` | 新建回测：选策略（catalog）、编辑配置、预检（preflight）、提交 |
| `/backtest/item` | 回测详情：概览、资产曲线、入场图（`bt_html` 内嵌）、配置、订单表（排序筛选，K 线上标注订单）、分析、策略代码快照、日志；因子回测走 `UnifiedReport` |
| `/data` | 品种列表、数据源、序列范围；数据工具抽屉（下载/导出/导入/清理/修正） |
| `/data/item` | 单品种信息、K 线数据表、缺口 |
| `/data/series` | 任意时序数据查看器（`SeriesViewer`） |
| `/setting` | 本地设置（语言/时区/主题）、全局配置 YAML 编辑、交叉编译（选 OS/Arch）与下载产物 |
| `/trade` | 仅为实盘上线步骤的静态说明（编译、数据库、配置、运行、仪表盘） |
| `/optimize` | 占位页 "Coming soon"，菜单项已注释 |

**dash 实盘仪表盘** — 侧栏：首页、策略任务、K 线、数据、绩效、订单、返佣、配置、工具、日志（dry_run 隐藏返佣与工具）。

| 路由 | 功能 |
| --- | --- |
| `/dash` | 机器人列表与登录；浏览器本地保存多个机器人的 URL/凭据，显示账户、角色、状态、今日成交、持仓数 |
| `/dash/board` | 钱包余额、交易统计、系统信息、允许入场开关与延迟入场小时数、刷新钱包 |
| `/dash/strat_job` | 策略任务表（品种/周期/价格/订单数/参数），可查看策略代码；参数"编辑"弹窗只展示，页面内无提交接口 |
| `/dash/kline` | K 线图 + 订单标注、分组统计 |
| `/dash/series` | 时序数据查看器（走账户鉴权） |
| `/dash/perf` | 按日/周/月及按品种的绩效统计 |
| `/dash/order` | 机器人订单/交易所订单/持仓三种来源；平仓、平交易所仓位、重算利润、订单详情 |
| `/dash/rebate` | 资金流水/返佣（`/incomes`） |
| `/dash/setting` | 只读查看脱敏配置 YAML，时区选择 |
| `/dash/tool` | 发起并查询交易所成交记录下载 |
| `/dash/log` | 日志尾部按字节分页查看 |

**`/kline`**：独立全屏 K 线图（指标、画线、周期、截图、时区等），图表状态本地持久化。

## 3. HTTP API 清单

**web/base**（dev 与 live 共用）
- `/api/kline`：`GET symbols`、`data_sources`、`series`、`hist`、`all_inds`；`POST calc_ind`；`POST csv/upload`、`GET csv/list`、`POST csv/data`
- `/api/ws/ohlcv`：WebSocket，按 exchange/symbol/tf 订阅，`WsHub.Publish` 广播

**web/dev**（`/api/dev`，`api_dev.go:49`）
- 策略文件：`GET strat_tree`、`text`、`texts`、`strategy_catalog`、`available_strats`；`POST file_op`、`new_strat`、`save_text`
- 构建：`GET build_envs`、`POST build`
- 回测：`GET bt_tasks`、`bt_options`、`bt_detail`、`bt_orders`、`bt_config`、`bt_logs`、`bt_html`、`bt_strat_tree`、`bt_strat_text`、`compare_assets`；`POST backtest_preflight`、`run_backtest`、`update_note`、`del_bt_reports`
- 数据：`GET symbols`、`symbol_info`、`symbol_gaps`、`symbol_data`、`series_ranges`、`download`；`POST data_tools`（action：download/export/import/purge/correct）
- 其他：`GET ws`（WebSocket，仅 `status` 动作，推送构建状态/进度/日志）、`GET logs`

**web/live**
- 公开 `/api`：`POST login`、`GET ping`、`POST strat_call`（用户密码作 token，转给策略回调）
- 鉴权 `/api/bot`：`GET version`、`balance`、`today_num`、`statistics`、`incomes`、`task_pairs`、`exs_map`、`orders`、`config`、`stg_jobs`、`performance`、`get_down_trade`、`group_sta`、`log`、`bot_info`；`POST refresh_wallet`、`calc_profits`、`exit_order`、`close_exg_pos`、`delay_entry`、`start_down_trade`；另有 `/api/bot/kline/{data_sources,series}`（账户鉴权下的时序读取）
- 写操作 `exit_order`、`close_exg_pos`、`delay_entry` 支持 `Idempotency-Key` 头
- `live.RegisterBotAPI` 可把同一组路由无鉴权挂到任意 fiber 路由，供嵌入与测试

## 4. `llm/` 现有能力

- `config.go`：`LLMModelConfig`（api_type、name、base_url、api_key、timeout、concurrency、temperature、payload）、继承链解析与循环检测、环境变量替换、成本/定价计算。
- `manager.go`：`GetLLMModel` 进程级缓存、信号量并发控制、超时、连续失败禁用、调用统计；`LLMManager.Call(system, user)` 多模型按顺序回退，返回纯文本。
- `glm.go`：GLM 客户端，实现 eino 的 `ToolCallingChatModel`（Generate、Stream、WithTools、reasoning effort）；其余走 OpenAI 兼容。
- **仓库内无非测试调用**：只有 `config` 引用配置类型，属于给外部嵌入预留的基础库。没有任何 HTTP 接口、UI 页面、对话、工具调用循环或与策略/回测的集成。
- 相关素材：`kb/` 嵌入策略知识库，`kb.GetKB(lang, names...)` 可取 ts/factor/statarb 中英文 Markdown。

## 5. 实盘单节点 UI：现有功能与缺口

**现有**：多机器人本地登记与切换、余额与统计、策略任务查看、K 线与订单标注、时序数据查看、绩效分组、订单查询与平仓、入场暂停/延迟、返佣流水、脱敏配置查看、成交记录下载、日志查看。

**缺口**
- 手动开仓不可用：订单页的开仓弹窗调用 `POST /forceenter`，后端没有这条路由。
- 多账户机器人没有仪表盘：API 只在恰有一个账户时启动。
- 没有进程级控制：启动/停止/重启机器人、热更新配置、启停单个策略任务或品种都不在 UI 内（Telegram 有 `/disable`、`/enable`）。
- 策略任务参数只读；`strat_call` 有后端但没有对应的 UI 入口。
- 配置只读，不能在线修改。
- 实时性弱：仪表盘数据靠轮询/手动刷新，WebSocket 只推 OHLCV，没有订单、余额、日志的推送。
- execution/Hub 状态不可见：账本、VirtualLot、对账与恢复状态、Hub 连接状态、sender lease 都没有页面。
- Hub 机器人下交易所订单/持仓/流水/成交下载接口被拒绝，相应页面为空或报错。
- 因子/组合策略没有专属视图：目标持仓、因子值、再平衡记录、统计套利配对状态都看不到。
- 没有告警/通知管理页面（rpc 渠道只能改 YAML）；没有风控面板（敞口、保证金率、回撤限制）。
- 安全：密码明文比较，`/api/kline`、`/api/ws`、CSV 上传无鉴权；没有操作审计的页面。
- 多节点汇总只存在于浏览器本地存储，没有服务端的统一视图。

## 6. 日常研究 UI：现有功能与缺口

| 环节 | 现有 | 缺口 |
| --- | --- | --- |
| 回测 | 新建、预检、排队执行、进度、详情报告、订单与 K 线联动、日志、资产对比、备注、删除 | 不能取消/重跑运行中的任务（无对应路由）；对比只有资产曲线 HTML，没有指标并排对比；没有参数批量/网格提交；滚动回测 `bt-opt`、`bt-factor`、订单对比 `cmp-orders` 等只有 CLI |
| 优化 | 无 | `/optimize` 是占位页，后端也没有任何优化相关路由；超参优化、结果浏览、参数重要性全靠命令行 |
| 策略编辑 | 文件树、编辑器、模板新建、构建与交叉编译 | 没有 LSP/编译错误定位、没有 git diff/版本历史、没有编辑器内调试或单步；因子表达式没有专用编辑与校验界面（CLI 有表达式命令） |
| 数据管理 | 品种浏览、K 线表、缺口、序列范围、时序查看器、下载/导入/导出/清理/修正、CSV 上传看图 | 数据工具同一时间只能跑一个任务，没有任务历史；没有自定义时序/派生序列的注册与管理界面；没有数据质量总览、存储占用、日历/复权管理；数据审计与一致性检查只有 CLI |
| 因子研究 | 仅统一回测报告展示 | 因子 DAG、IC/分层、组合构建、因子版本库都没有页面 |
| 实盘衔接 | `/trade` 静态说明 | 不能从 UI 生成实盘配置、启动 dry_run 或部署 |

共性缺口：开发 Web 是单用户（basic auth 一个密码）、无任务队列的多机分发、无研究笔记/实验追踪（只有回测备注）。

## 7. MCP / Agent 接口

- **没有**。全仓库没有 MCP 服务端或客户端依赖，没有 OpenAPI/Swagger 描述，没有面向 Agent 的工具清单或专用端点。
- 现有可被 Agent 间接使用的面：
  - 上述 HTTP API（dev 端 basic auth；live 端 JWT + `X-Account`），无机器可读的 schema。
  - CLI 命令树（`entry`），支持 `AddCommand`/`AddCommandFactory` 外部扩展。
  - Telegram 远程命令与 `RemoteCommandService`（带幂等与限频，是最接近"受控操作接口"的现成抽象）。
  - `POST /api/strat_call`：把外部请求转给策略回调。
  - `llm` 包（GLM 客户端已支持工具调用协议，但没有上层 Agent 循环）与 `kb` 知识库。
- 结论：若要做 Agent/MCP，需要新建一层；写操作可复用 `RemoteCommandService`，只读查询可复用 `web/live` 与 `web/dev` 的处理器。
