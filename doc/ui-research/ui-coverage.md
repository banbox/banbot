# banbot UI 能力覆盖审计

基线为 `main` 的 `4b2e533`。以 Cobra 注册、服务端路由与权限、MCP 注册和 Svelte 页面调用共同判定。项目底账见 [模块索引](../project/README.md)，交付背景见 [proposal](proposal.md)、`result-*.md` 和 [性能基线](perf-baseline-report.md)。此次为静态审计。历史浏览器验证见 [WP19](result-wp19-qa.md)，真实 Hub、私人交易所数据及真实模型联调待核实。

**结论：目前无法仅通过 UI 从安装走到部署实盘。** 在有可用策略工程、数据库和行情的前提下，常规时序研究可在开发端完成。仪表盘可接入已运行的机器人，覆盖日常监控和多项账户操作。断点集中在首次基础设施配置、复杂策略和数据工程、研究结果交接到模拟盘或实盘。开发端 `/trade` 是操作指引，dash 登录依赖已在运行的 `/api/login`。依据 `entry/runtime_web.go`、`web/ui/src/routes/(dev)/trade/+page.svelte`、`web/ui/src/lib/dash/AddBot.svelte`、`entry/strategy_commands.go`。

## 1. 能力覆盖矩阵

`—` 表示从已核查的入口未发现对应能力。`YAML` 指有编辑或提交路径，仍需自行填写并理解字段。`API` 指服务端已有接口，页面覆盖另记。助手列的 `D`、`L` 分别表示可调用开发端、实盘 MCP 中本行已注册的工具，`L确认` 还需用户确认。`核心` 指补齐建议是否涉及数据、执行或运行时契约，`条件` 说明可先复用接口。S 为局部界面或薄接口，M 为多页面或服务联动，L 为新生命周期或核心契约。P0 为端到端断点，P1 为常用能力，P2 为专业场景及便利性，`保留` 为现有渠道足够或暂不建设。

取证入口为 `entry/main.go`、`entry/common.go`，以及 `web/dev/api_dev.go`、`web/dev/bt_ext.go`、`web/dev/optimize.go`、`web/live/biz.go`。表中 `/strategy` 等为 `web/ui/src/routes/(dev)/` 下的路由，`/dash/*` 对应 `web/ui/src/routes/dash/`。MCP 的 `D`/`L` 分别见 `web/dev/{mcp_tools,mcp_data,mcp_research_tasks,agent_api}.go` 和 `web/live/{mcp_tools,mcp_writes,mcp_auth}.go`。助手消费同一工具注册表，实盘按账户与权限限制访问，写操作需预览并经人确认。开发端源码保存和构建需 `mcp-write`。实盘交易数据默认留在本地界面，模型侧只收到相应摘要或占位。依据 `web/agent/{agent,confirm,privacy,http}.go` 和两端 `agent_api.go`。

### 初始设置与数据

| 能力 | CLI | Web UI(dev) | 仪表盘(dash) | MCP(dev/live) | 浏览器助手 | 缺口说明与依据 | 建议 | 核心 | 规模 | 优先级 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 安装、初始化、启动 Web | `init`、`web`、直接运行 | 首页文档、设置的构建与下载；已启动后可操作 | 依赖已启动服务 | — | — | 主机、Go/数据库、数据目录仍是前置条件。`entry/entry.go`、`entry/runtime_web.go`、`web/dev/main.go` | 做首次检查和续接，系统安装保留文档 | 条件 | M | P0 |
| 配置分层、交易所、数据库、凭据 | `--config` 等和 YAML | `/setting` 文件编辑和配置参考；回测另有预检 | 脱敏读取；两键表单 | D 配置 schema；L 脱敏摘要 | D/L | 缺有效配置、来源和连接检查的统一视图。`config/run_spec.go`、`web/dev/service_editor.go`、`web/live/config_edit.go` | 做分组设置与来源/校验 | 条件 | M | P0 |
| 交易所、市场、品种筛选与轮换 | YAML、`kline down` 等 | `/data` 可查交易所/市场/SID、配置稿可填品种；筛选规则 YAML | 可看运行交易对 | D `list_symbols`，L 可看任务 | D/L | 无轮换与筛选命中解释。国内标的、交易所精度和日线对齐由适配层负责。`exg/`、`goods/`、[03](../project/03_exchange_goods.md) | 做筛选预览；沿用 banexg 的市场接口 | 条件 | M | P1 |
| K 线下载、区间和缺口 | `kline down` | `/data`、`/data/item`、`/data/download`；可按缺口补数 | K 线和数据查询 | D 下载、覆盖、任务；L 查询 | D/L | 下载详情与研究任务列表分散，文件介质为 CLI 选项。`web/dev/{data_tools,download_task,mcp_data}.go` | 做跨任务索引及结果回链 | 否 | M | P0 |
| K 线 protobuf 迁移 | `data export/import` | 数据工具抽屉，服务端目录，导出范围用 YAML | — | — | — | 当前 K 线归档路径可保留扩展列，独立序列表另有边界。`orm/tools_archive.go`、[02](../project/02_data_storage.md) | 做范围预览和清单；跨库操作留在专家区 | 否 | S | P1 |
| ZIP/CSV、图表 CSV、tick 格式 | `kline load/export`、`tick convert/to-kline` | 图表 CSV 与数据库迁移各有入口 | 图表 CSV 受认证/兼容配置约束 | — | — | 图表 CSV 与 ZIP 入库、批量 CSV 导出和 tick 转换语义不同。`web/base/`、`entry/entry.go`、`data/` | 做常用 CSV 入库/导出预览；tick 转换保留 CLI | 条件 | M | P1 |
| 修正、清理、重建范围、校验、聚合、复权 | `kline correct/purge/repair-ranges/verify/agg/adj-calc/adj-export` | 抽屉有 `correct/purge`，品种页可查覆盖和缺口 | K 线看图 | — | — | 校验、范围重建、聚合、批量复权操作缺专页。`web/ui/src/lib/dev/DrawerDataTools.svelte`、`entry/common.go`、`orm/kline.go` | 做只读诊断与计划预览；批量破坏性维护保留 CLI | 条件 | M | P1 |
| 任意 `DataSeries`、数据源、历史/实时接入 | `series list/down`；Go 注册源 | `/data/series` 与数据源页，查询注册字段和原值 | `/dash/series` | D schema/原值/覆盖；L 原值分页面 | D/L | 通用源的注册、下载、写入和更正无可见的全流程；K 线、资金费、持仓量等来源能力不同。`orm/series*.go`、`data/source*.go`、`web/base/`、`entry/series.go` | 做已注册源能力展示和下载；接入新源保留 Go | 条件 | M | P1 |
| `derive` 派生序列、DataHub 与订阅计划 | 跑策略；隐藏的 `internal inspect-data-plan` | 可改 Go 源；无专用编排和预览 | 运行状态局部可见 | D 可读/有权时编辑 Go 源 | D 间接 | 派生输出是内存序列，来源腿走真实 K 线；`derived` 负 SID 不走普通数据库浏览。`derive/`、`strat/`、`runtimeplan/`、[02](../project/02_data_storage.md) | 做只读依赖、对齐和预热诊断；保留 Go 声明 | 条件 | M | P1 |
| 类型归档、版本、更正与数据质量/资金费审计 | `data archive`、`tool data-audit refresh-review/funding` | 因子 YAML 可引用归档 | 风险与远程动作审计 | D 可提交引用配置 | D 间接 | 数据审计输出与 `/dash/audit` 的交易动作审计是不同业务。`entry/{audit,factor}.go`、`audit/`、`web/live/ops_api.go` | 做只读审计产物比较和来源定位；保留归档写入的 CLI | 条件 | M | P1 |
| 交易日历、数据服务、采集、存储运维 | `tool load-cal/data-server`、`hub`/`spider`，部分 Go API | 数据查看及任务结果 | 执行连接状态 | — | — | DB/SID 注册、WAL、保留策略、日历导入及守护进程生命周期无完整页面。`entry/{runtime_tools,hub}.go`、`orm/`、`data/` | 做状态与文档入口；保留服务和数据库运维 CLI | 否 | S | P2 |

### 策略、回测与研究

| 能力 | CLI | Web UI(dev) | 仪表盘(dash) | MCP(dev/live) | 浏览器助手 | 缺口说明与依据 | 建议 | 核心 | 规模 | 优先级 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 时序策略编写、编译、注册与参数 | Go + `tool list-strats`；`backtest/trade` | `/strategy` 文件树、搜索、建策略、编辑保存、构建；回测选策略 | Job、声明数值参数与启停 | D 列表、源码、声明、保存已有文件、构建；L Job 与控制 | D/L确认 | 需可用 Go 工程与依赖；Go 业务逻辑仍需编程。`web/dev/{strat,service_editor,mcp_tools}.go`、`strat/main.go` | 做可运行模板、构建诊断和新建回测跳转；保留 Go 编辑 | 否 | S | P0 |
| 因子定义、表达式与参数 | `validate/explain`，`backtest/research/trade` | 因子目录、已支持定义的参数草稿、YAML；回测预检 | `/dash/factor` 能力探测后显示 | D 因子元数据、预检/回测；L 无独立因子工具 | D | 目录/参数输入不等于完整定义、表达式或模型编辑。`web/dev/factor_params_draft.go`、`entry/factor_expression_commands.go`、`factor/expr/` | 做表达式验证与计划预览；保留自定义 Go | 条件 | M | P1 |
| 统计套利、因子组合、时序与因子混合 | 统一 `run_policy`、SDK/构建器、`backtest/research/trade` | 受运行模式及数据条件约束的 YAML；结果有因子时间线 | 因子、执行、风险、Job 局部读视图 | D 统一回测和内置 statarb KB；L 通用状态 | D/L | 配对、多腿篮子、残差套利与组合预算缺专用编辑/解释。`entry/{mixed_factor_backtest,mixed_factor_live}.go`、`factor/{research,runner}/`、[07](../project/07_factor_engine.md) | 做组合、预算和输入预检；自定义 builder/模型保留代码 | 条件 | L | P1 |
| 回测预检、时序/因子回放、任务管理 | `backtest`，`--mode`、`--separate` 等 | `/backtest/new`、列表、取消/重跑/网格、配置快照、备注、删除报告 | — | D 预检/提交/查询/取消；无独立网格提交、重跑/删除工具 | D | 常用配置有字段辅助，完整执行、历史证据和成本配置仍用 YAML。`entry/unified_backtest.go`、`web/dev/{preflight,bt_ext}.go` | 做常用参数表单与原文往返校验 | 否 | M | P0 |
| 报告、订单与信号落盘、因子时间线 | `backtest` 产物；`tool bt-result` 重建 | `/backtest/item`，曲线、基准、订单、信号、事件链、日志和来源 | 运行中订单、K 线与绩效 | D 摘要、订单、信号、日志；L 订单和绩效 | D/L | 信号需开启记录；历史回测或旧订单的事件可能缺失；MCP 无独立生命周期/因子时间线工具。`web/dev/{backtest_signals,order_lifecycle_report,unified_backtest_report}.go`、[信号](result-core-signals.md)、[订单](result-core-orders.md) | 做缺失原因、对比和问题定位回链 | 否 | S | P1 |
| 指标对比与确定性比对 | `tool compare-backtests LEFT_DIR RIGHT_DIR` 确定性比较 | `/backtest/compare` 指标、输入与双任务确定性差异 | — | D `compare_backtests` 和 `compare_backtest_results` | D | 指标差异与首个结构差异用途不同；历史输入身份仍有缺项。`entry/backtest_compare.go`、`web/dev/bt_determinism.go`、[确定性结果](result-core-determinism.md)、[WP17](result-wp17-research.md) | 做回归基准与产物跳转 | 否 | S | P1 |
| 超参优化、滚动回测与窗口 | `optimize`、`bt-opt`、`tool collect-opt/test-pickers` | `/optimize` 支持采样器、网格、目标、滚动窗口、试验/热力图和回测草稿 | — | D 提交、试验/窗口、状态、取消 | D | 因子寻优、picker 实验全参数及每个试验的逐笔订单未覆盖；真实滚动指标待核实。`web/dev/{optimize,optimize_worker}.go`、`opt/`、[WP17](result-wp17-research.md)、[WP19](result-wp19-qa.md) | 做模板、样本外可见性和试验回链；因子寻优另立核心需求 | 条件 | M | P1 |
| 因子研究、独立因子筛选回测 | `research`；`tool bt-factor` 为旧订单样本筛选工具 | 统一因子回测报告与参数面板 | 因子运行状态 | D 有统一回测与 KB | D | 无 `research` 的 panel/标签/IC 等完整工作台；`bt-factor` 与统一因子回测语义不同。`entry/{strategy_commands,factor_config}.go`、`factor/research/`、`opt/tools.go` | 做 `research` 任务及产物浏览；旧筛选工具保留 CLI | 条件 | M | P1 |
| 报表加工、相关性与一致性工具 | `tool sim-bt/calc-perfs/corr/merge-assets/bt-result/test-live-bars/cmp-orders` | 有资产/绩效比较及报告视图 | 绩效、订单，交易历史下载 | D/L 有报告和绩效读工具 | D/L 间接 | 任意文件加工、相关性批处理、实盘 K 线及交易所订单离线比对仍需 CLI。`entry/{runtime_tools,runtime_orders}.go`、`opt/tools.go` | 做常用相关性/逐笔比对结果导入；低频工具保留 CLI | 条件 | M | P2 |

### 执行、运营与自动化

| 能力 | CLI | Web UI(dev) | 仪表盘(dash) | MCP(dev/live) | 浏览器助手 | 缺口说明与依据 | 建议 | 核心 | 规模 | 优先级 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 模拟盘、实盘部署和停机 | `trade`、`--dry-run`、进程信号；部分模式经 YAML | `/trade` 静态指引、从设置构建 | 连接既有节点、可看停机阶段 | L 状态读；无部署/停机工具 | L 读 | 历史 dry-run 回放、`env: dry_run` 的实时模拟和交易所测试环境需清楚区分。`entry/{strategy_commands,execution_robot,lifecycle}.go`、`web/live/lifecycle.go`、[停机](result-core-shutdown.md) | 做已注册节点的模拟部署与状态回链，再做受管实盘启停 | 是 | L | P0 |
| execution、Hub、共享账户、接管和恢复 | `hub`，`trade` + 执行配置，Go API | `/trade` 指引 | `/dash/exec`、`/dash/risk` 可读账本/风险及连接状态，按能力降级 | L `get_exec_status/get_risk_summary` | L | 可看状态；Hub 路由注册、租约、迁移、对账修复仍由运行时/进程负责。`entry/{hub_registration,hub_host_manifest,execution_takeover}.go`、`execution/`、[WP13](result-wp13-hubstate.md) | 做证据与处理指引；保留底层所有权操作 | 条件 | M | P1 |
| 多账户、授权、凭据与账户切换 | YAML、账户作用域 CLI | 设置 YAML | 机器人列表、登录、账户切换、按权限操作 | L JWT 账户绑定及全局/用户权限上限 | L | 可连接多节点及切换账户，无账户创建、凭据连接测试或 RBAC 编辑。`web/live/{auth,mcp_auth}.go`、`web/ui/src/lib/dash/`、[WP12](result-wp12-auth.md) | 做已授权账户整理与凭据引用检查 | 条件 | M | P1 |
| 余额、持仓、流水、订单和绩效监控 | `live down-order`，运行日志/报告 | 回测对应视图 | `/dash/{board,order,perf,rebate,tool}`；模拟时私有交易所历史受限 | L 余额、订单、绩效；无流水/下载工具 | L | 私有账户快照、下载任务和事件迁移需真实交易所联调，待核实。`web/live/{biz,private_exchange_data,events_ws}.go`、[WP14](result-wp14-events.md) | 做状态口径和缺失原因、跨视图跳转 | 否 | S | P1 |
| 订单控制、账户入场暂停与策略 Job | `live close-order`；另有 Telegram | — | 平仓预览、策略手动入场、Job 参数与启停、入场暂停/恢复，受账户权限限制 | L 六项写工具，按 operate/trade 与作用域 | L确认 | 可操作范围取决于账户、执行模式和角色；交易所仓位平仓与机器人订单平仓是两条路径。`web/live/{ops_api,order_api,mcp_writes}.go`、`biz/remote_command*.go`、[WP16](result-wp16-order.md) | 做权限、失败原因和审计跳转；复用现有入口 | 否 | S | P1 |
| 实盘日志、风控、因子状态、停机与交易审计 | 日志、停机产物 | 构建/回测日志 | `/dash/{log,risk,factor,audit,exec}`，订单事件、停机进度 | L 日志/风险/执行；无独立因子、审计、生命周期工具 | L 部分 | 断线、重启后完整历史与跨节点检索待核实。`web/live/{factor_api,lifecycle,events_ws,ops_api}.go`、[因子 Hub](result-core-factor-hub.md) | 做按节点、账户、任务或订单定位的诊断入口 | 条件 | M | P1 |
| 配置生效、通知和 Telegram 控制 | YAML；RPC 会话支持企业微信、邮件、Telegram | `/setting` YAML | 脱敏配置，两键管理员表单；账户入场开关是即时动作 | D schema；L 配置摘要及交易开关 | D/L确认 | `display_timezone/show_lang_code` 保存覆盖文件后仍需带参数重启；通知启停、模板、投递测试及失败记录无专页。`rpc/{notify,session}.go`、`web/live/config_edit.go`、[WP18](result-wp18-config.md) | 做生效状态、非敏感通知表单和测试投递 | 条件 | M | P1 |
| LLM、策略知识库及 MCP 接入 | YAML `llm_models`、`mcp` stdio、`web --mcp` | 助手抽屉；模型未配置时提示；YAML | 助手抽屉，需要实盘 MCP 启用 | D `get_kb/list_skills/get_skill`；L 按账户注册工具 | D/L | 缺模型/密钥引用与连接测试的表单、浏览知识目录的独立入口。`llm/`、`kb/`、`web/{agent,mcp}/`、[WP8](result-wp8.md) | 做模型检测、权限/共享状态和帮助入口 | 否 | M | P2 |

六个核心交付的前台落点分别是信号回测报告、因子参数草稿、执行及因子状态、订单生命周期、停机进度、双任务确定性比对。对应实现见 [signals](result-core-signals.md)、[factor params](result-core-factor-params.md)、[factor Hub](result-core-factor-hub.md)、[orders](result-core-orders.md)、[shutdown](result-core-shutdown.md)、[determinism](result-core-determinism.md)。这些交付拓宽了观测与复现范围。数据源注册、部署、停机发起、接管及恢复仍需各自的运行入口。

MCP 注册表核对如下。dev 可经 `mcp` stdio 或独立回环端口 `/api/mcp` 访问，live 从机器人 `/api/mcp` 进入且默认按配置启用。dev 的 `Read` 权限也包含排队下载、排队/取消研究任务，工具级别不能按字面理解为零副作用。依据 `web/{dev/mcp_runtime,live/mcp_auth,mcp/transport}.go`。

| 入口 | 已注册工具 |
| --- | --- |
| dev 策略与知识 | `list_strategies get_strategy_source get_strategy_params save_strategy_source build get_kb get_config_schema list_skills get_skill` |
| dev 数据 | `list_symbols get_series_schema query_series get_data_coverage submit_data_download` |
| dev 回测和优化 | `backtest_preflight submit_backtest get_task list_backtests get_backtest_summary get_backtest_orders get_backtest_signals search_backtest_logs compare_backtests compare_backtest_results cancel_task submit_optimize get_optimize_trials` |
| live 查询 | `get_bot_info get_balance list_orders get_performance list_strat_jobs get_config tail_log get_exec_status get_risk_summary query_series` |
| live 操作 | `set_trading_switch close_order`（operate）；`close_all_orders force_enter set_job_params set_job_enabled`（trade） |

## 2. CLI 清单

以下覆盖仓库内置 Cobra 树。直接运行 `banbot` 启动 dev Web，第一个参数为 Web 选项时支持隐式 `web`。根有 `-h/--help`、`-v/--version`，各级有帮助，默认 completion 命令关闭。`entry.AddGroup/AddCommand/AddCommandFactory` 允许策略工程扩展，外部二进制增加的命令待核实。已识别的长参数兼容旧单横线写法。依据 `entry/{main,common}.go`。

`C` 公共参数为 `--datadir --config`（可重复）、`--no-default --config-data --logfile --level --tz --max-pool-size --cpu-profile --mem-profile --net-off`。`+` 表示另有 `--dlock`。下表除位置参数外，参数名省略 `--`。未列的参数由配置或该命令的专用输入提供。

| 命令或子命令 | 参数与位置参数 | 依据 |
| --- | --- | --- |
| `init` | C+ | `entry/common.go`、`entry/entry.go` |
| `web` | `host port level tz datadir password config-data config logfile mcp mcp-write mcp-port` | `web/dev/main.go` |
| `mcp` | `datadir config config-data level logfile tz mcp-write` | `entry/mcp.go` |
| `trade` | C，`stake-amount pairs spider out dry-run live-provider`，后两项需要因子策略 | `entry/strategy_commands.go` |
| `backtest` | C+，`out timerange timestart timeend stake-amount pairs prg separate bt-strict mode`，`separate` 仅时序 | `entry/strategy_commands.go` |
| `research` | C+，`timerange timestart timeend stake-amount pairs` | `entry/strategy_commands.go` |
| `validate`、`explain` | 各 `spec`（独立 YAML） | `entry/factor_expression_commands.go` |
| `hub`（`spider`） | C，`execution-socket` | `entry/hub.go` |
| `optimize` | C+，`out opt-rounds sampler picker each-pairs concur bt-strict` | `entry/common.go` |
| `bt-opt`（`bt_opt`） | C+，`review-period run-period opt-rounds sampler picker each-pairs concur alpha pair-picker bt-strict` | `entry/common.go` |
| `data export` / `data import` | 各 C+，分别 `out concur` / `in concur` | `entry/common.go` |
| `data archive` | `input schema out max-records` | `entry/factor.go` |
| `kline down` / `repair-ranges` | 各 C+，`timerange timestart timeend pairs timeframes`，`down` 加 `medium` | `entry/common.go` |
| `kline load` / `agg` | 各 C+，分别 `in` / `pairs timeframes` | `entry/common.go` |
| `kline export` / `purge` | 各 C+，分别 `out pairs timeframes adj` / `exg-real pairs timeframes` | `entry/common.go` |
| `kline correct` / `verify` | 各 C+，分别 `pairs` / `pairs tables batch-size` | `entry/common.go` |
| `kline adj-calc`（`adj_calc`） / `adj-export`（`adj_export`） | 各 C+，`out pairs` | `entry/common.go` |
| `series list` / `down` | `list` 无业务参数；`down` 为 C+、`timerange timestart timeend pairs tables`，`tables` 指已注册源名 | `entry/series.go`、`entry/common.go` |
| `tick convert` / `to-kline`（`to_kline`） | 各 C+，`in out` | `entry/common.go` |
| `tool compare-backtests` | 位置参数 `LEFT_DIR RIGHT_DIR` | `entry/backtest_compare.go` |
| `tool collect-opt`（`collect_opt`） / `sim-bt`（`sim_bt`） | 各 C+，分别 `in picker` / `in bt-strict` | `entry/common.go` |
| `tool test-pickers`（`test_pickers`） | C+，`review-period run-period opt-rounds sampler each-pairs concur picker pair-picker bt-strict` | `entry/common.go` |
| `tool load-cal`（`load_cal`） / `data-server`（`data_server`） | 各 C+，`load-cal` 加 `in` | `entry/common.go` |
| `tool calc-perfs`（`calc_perfs`） / `corr` | 各 C+，分别 `in in-type out` / `out out-type timeframes batch-size run-every` | `entry/common.go` |
| `tool merge-assets`（`merge_assets`） | `FILE FILE [FILE...]`，`out datadir lines` | `entry/main.go` |
| `tool data-audit refresh-review` | `baseline candidate stage max-records min-symbols min-fraction` | `entry/audit.go` |
| `tool data-audit funding` | `venue ledger` | `entry/audit.go` |
| `tool cmp-orders`（`cmp_orders`） | C，`bot-name account bt-path amt-rate skip-unhit` | `entry/runtime_orders.go` |
| `tool list-strats`（`list_strats`） | `prefix` | `strat/main.go` |
| `tool bt-factor`（`bt_factor`） | `config factor in out min-back max-back interval down` | `opt/tools.go` |
| `tool bt-result`（`bt_result`） | C+，`in out bt-strict` | `entry/common.go` |
| `tool test-live-bars`（`test_live_bars`） | C+，位置参数 `DUMP_FILE` | `entry/runtime_tools.go` |
| `live down-order`（`down_order`） | C，`account exchange market timestart timeend pairs force` | `entry/runtime_orders.go` |
| `live close-order`（`close_order`） | C，`account pair strat exg` | `entry/runtime_orders.go` |
| `internal inspect-data-plan` | 隐藏命令，`request output` | `entry/runtime_plan.go` |

## 3. 配置键清单

`config/types.go` 的根结构与 `doc/config.yml` 模板分别核对。`config/unified.go`、`config/run_spec.go` 和 `entry/` 还消费统一运行规格、嵌套因子及执行字段。开发端可编辑 YAML 和预检回测，独立部署使用配置文件。dash 的通用展示会脱敏，专用可写表单仅 `display_timezone` 与 `show_lang_code`，受账户管理员权限约束。其他覆盖参见下表，按实际消费场景判断。

| 分组 | 根键与关键子键 | UI 现状与依据 |
| --- | --- | --- |
| 标识、市场、行情服务 | `name env market_type extra_markets contract_type concur_num spider_addr kline_source watch_jobs` | 开发端数据工具有市场和并发字段，持久配置用 YAML。`kline_source` 为保留字段，当前运行入口未用它选择数据源。`config/types.go`、`doc/config.yml`、`entry/source_plan.go` |
| 下单、仓位、风控 | `leverage limit_vol_secs put_limit_secs account_pull_secs odbook_ttl stop_enter_bars order_type prefire margin_add_rate charge_on_bomb take_over_strat close_on_stuck stake_amount stake_pct max_stake_amt open_vol_rate min_open_rate low_cost_action relay_sim_unfinish order_bar_max max_open_orders max_simul_open wallet_amounts draw_balance_over stake_currency fatal_stop fatal_stop_hours` | YAML；回测具备运行表单和预检，dash 显示风险和运行控制。`put_limit_secs` 与 `odbook_ttl` 在 execution 实盘路径忽略。`doc/config.yml`、`entry/execution_robot.go`、`web/live/status_api.go` |
| 回测口径和历史证据 | `bt_net_cost bt_legacy_intrabar bt_legacy_order_metrics bt_legacy_wallet_price bt_no_kline_download bt_strict bt_record_signals bt_slippage_bps bt_funding_apr bt_legacy_approx_funding bt_bar_order_seed bt_gap_bars bt_delist_penalty_bps bt_fresh_equity bt_gap_min_hours historical_coverage bt_in_live`。覆盖键 `baseline_end_ms historical_result_end_ms bars physical_bars listing_prefixes`，范围 `start_ms/stop_ms`。 | YAML 与报告/覆盖预检，配置声明与观测值需要明确区分。`bt_in_live` 的 `cron/account/mail_to` 兼容读取后告警，原功能已删除。`config/{types,historical_coverage}.go`、`doc/config.yml`、`web/dev/preflight.go` |
| 时间和本地化 | `ntp_lang_code show_lang_code display_timezone timerange time_start time_end timeframes run_timeframes` | 回测日期与周期辅助，dash 有浏览器时区和两键保存；页面语言、机器人通知语言、展示时区分别处理。`config/{types,run_spec}.go`、`doc/config.yml`、`web/live/config_edit.go` |
| 策略、品种、轮动 | `run_policy strat_perf pairs pairmgr pairlists`。`run_policy[]` 含 `name engine id account capital_weight factor filters timeframes run_timeframes refine_tf max_pair max_open max_simul_open order_bar_max min_tf_score stake_rate dirt stop_loss strat_perf pairs params pair_params` 和策略扩展。`strat_perf` 含 `enable min_od_num max_od_num min_job_num mid_weight bad_weight`；`pairmgr` 含 `cron offset limit force_filters pos_on_rotation use_latest`；`pairlists` 为有序命名过滤器数组。 | 策略选择和因子参数有辅助，策略组合、绩效权重和筛选链用 YAML。过滤器包含成交量、价格、变化率、相关性、波动、上市时间、截取及乱序，`SpreadFilter`、部分 `cache_secs` 的模板标为未实现。`config/{types,unified}.go`、`goods/`、`doc/config.yml` |
| 账户与交易所 | `accounts.<账户>` 含 `no_trade stake_rate leverage max_stake_amt max_pair max_open_orders rpc_channels api_server` 及账户级执行覆盖；`<交易所>.prod/test` 含 `api_key api_secret password`，账户登录为 `pwd/pwd_hash/role`。`exchange.name` 加适配器参数，如 `proxy`、`fees.{市场}.{maker,taker}`。 | dev YAML，dash 按账户登录和切换。管理页尚无凭据与来源表单。`config/types.go`、`exg/`、`web/live/auth.go` |
| 存储 | `database.url retention max_pool_size auto_create db_type sid_registry_url qdb_mem_pct qdb_max_mem_mb`，支持 QuestDB/TimescaleDB；回测时序分页另见 `data`。 | 数据页呈现可用数据，不含 DB 配置向导。`config/types.go`、`orm/`、`doc/config.yml` |
| Web / 权限 | `api_server.enable bind_ip port verbosity jwt_secret_key CORS_origins users mcp enforce_legacy_write_roles allow_unauthenticated_chart_api`；`users[]` 含 `user pwd pwd_hash allow_ips acc_roles exp_hours mcp_level`，`mcp.enable/level`。 | YAML 与运行时脱敏摘要；`verbosity` 模板保留，是否生效待核实。`config/types.go`、`web/live/{auth,mcp_auth,main}.go`、`doc/config.yml` |
| 通知 | `rpc_channels.<name>` 含 `type disable msg_types accounts keywords retry_delay min_intv_secs` 及通道专属参数，如 WeWork `corp_id/agent_id/corp_secret/touser`、Telegram `token/chat_id/secret`、邮件 `touser`。`accounts.*.rpc_channels` 支持 `name` 与账户覆盖。`mail.enable host port username password`、`webhook.{entry,exit,status,exception}.content`。 | YAML，dash 保存通知语言，缺测试投递与通道配置表单。`rpc/{notify,session}.go`、`config/types.go`、`doc/config.yml` |
| 模型 | `llm_models.<name>` 含 `name extend api_type api_key base_url timeout timeout_rate temperature concurrency prompt_price completion_price cache_price payload agent_share_trading_data`。 | 模型 YAML；助手状态与数据分享由模型配置和工具权限决定。`llm/config.go`、`web/agent/http.go` |
| 统一运行与因子数据 | 根 `config_version` 支持显式整数 `1/2`。根 `data` 示例 `namespace page_rows prefetch_rows page_bytes max_records pit_policy archive`。每个因子策略可声明 `archive/chunks`、`snapshot`（时间网格、Universe、`sid_map/schemas/source_versions/adjustment_version/visibility_policy`）、`funding_source`、`manifest`（代码与计划版本、组合、标签、参数、成本、快照身份）。 | 通过 YAML 参与回测，覆盖预检可见部分数据证据。`doc/config.yml` 场景 A/B，`config/{unified,run_spec}.go`、`entry/{factor_config,factor_storage}.go` |
| 因子定义与研究参数 | `run_policy[]` 内 `definition` 或 `expressions`，后者含 `schema_version timeframe bindings params lets outputs combine`，跨周期 binding 可设 `sampling/max_age_ms`。另有 `initial_nav max_records computation_context combo portfolio decision prices research universe rolling_universe`，例如组合 `builder/k/long_notional/short_notional/mode`、决策间隔/延迟/到期及 `research.labels/label_wait_ms/panel`。 | 因子参数草稿覆盖已支持参数，余下 YAML；无表达式编排和研究表单。`config/unified.go`、`entry/factor_config.go`、`web/dev/factor_params_draft.go`、`doc/config.yml` |
| 执行、账户覆盖与 Hub | 根 `execution`、账户级字段。关键项 `mode funding_policy margin_rate max_account_margin max_virtual_gross strategy_gross_limit instruments store sender_lease_dir history live_provider hub_socket`；`instruments` 含 `id version valuation settlement_currency quantity_step contract_size price_tick money_scale min_steps min_notional`。Hub 的 public 配置、私有 socket、请求所有的账户装配与连接由入口校验；根 `execution.mode` 与账户保留 `mode` 的消费不同。 | 回测及部署 YAML；dash 只读执行和风险状态。`entry/{execution_config,hub,hub_host_manifest,hub_robot_config}.go`、[06](../project/06_execution.md)、`doc/config.yml` 场景 C |

独立的导出 YAML 另用 `klines/adj_factors/calendars`，范围可含 `exchange/exg_real/market/time_range/symbols/timeframes`。表达式命令使用独立 `--spec`，数据审计使用独立归档或 JSON。`BanDataDir`、策略工程路径、网络/存储和系统级配置见 [01](../project/01_foundation.md) 与 [08](../project/08_entry_opt_web_rpc.md)。依据 `config/types.go` 的 `ExportConfig`、`entry/{audit,factor_expression_commands}.go`。

## 4. 首次使用与日常操作

| 步骤 | 能否在 UI 内完成 | 现有引导、状态与断点 | 依据 |
| --- | --- | --- | --- |
| 1. 安装与打开 | 部分 | 首页有文档，已有工程时可构建与下载二进制。首次安装、创建/定位数据目录、启动 Web 仍从主机侧开始。 | `entry/{main,entry,runtime_web}.go`、dev `/` 与 `/setting` |
| 2. 配置 | 部分 | dev 编辑 `config.yml` 和覆盖文件，覆盖缺失时可首次保存；完整配置参考链接可点。数据库、交易所、账户、权限与通知缺统一向导、连通性测试及逐字段生效提示。dash 登录发生在机器人启动以后。回测预检可校验运行参数和覆盖，不能替代部署预检。 | dev `/setting`、`web/dev/{service_editor,preflight}.go`、`web/live/config_edit.go`、[WP19](result-wp19-qa.md) |
| 3. 下数据 | 常规 K 线可以 | 数据列表 → 品种与缺口 → 下载详情 → 回测草稿；回测预检可反向跳回缺口下载。陌生数据源仍需知道注册、下载能力和历史可见性要求。 | dev `/data`、`/data/item`、`/data/download`、`/backtest/new`，`web/dev/download_task.go` |
| 4. 写策略 | 常用时序可以 | 有文件树、局部搜索、新策略和编译；无策略时有示例仓库入口。因子定义、组合和自定义源仍需 YAML/Go；导航可到回测，新模板的编译结果尚无贯通的下一步。 | dev `/strategy`、`web/dev/strat.go`、`web/dev/factor_params_draft.go` |
| 5. 回测 | 可以，有输入前提 | 预检 → 提交 → 列表 → 报告 → 复制配置/重跑/对比；资产曲线、订单、日志、运行信息可查。完整输入仍有 YAML，严格回放证据和旧任务产物会缺失。 | dev `/backtest/{new,item,compare}`、`web/dev/{preflight,bt_ext}.go`、[WP17](result-wp17-research.md) |
| 6. 优化 | 常规和滚动时序可以 | 表单校验采样器、目标和窗口；试验及热力图可进入报告并生成草稿。优化入口仍需完整配置，缺从报告直接继承研究设置的统一交接。因子寻优和真实数据滚动结果待补齐或核实。 | dev `/optimize`、`web/dev/optimize.go`、[WP17](result-wp17-research.md)、[WP19](result-wp19-qa.md) |
| 7. 模拟盘 | 无法仅用 UI 启动 | `/trade` 引导编译、数据库、配置与启动，已有模拟机器人可登录 dash。缺从回测/试验选定版本生成模拟配置、核验行情和账户后启动的入口。 | dev `/trade`、`web/ui/src/lib/dash/AddBot.svelte`、`entry/strategy_commands.go` |
| 8. 实盘 | 无法仅用 UI 部署 | 启动、Hub 与账户注册要在外部装配。dash 支持有权限的账户操作与两项待重启设置，无法从模拟运行一键生成可审核的实盘部署。 | `entry/{hub_registration,execution_robot}.go`、`web/live/{main,config_edit,ops_api}.go` |
| 9. 监控 | 可以，依执行能力和权限 | 总览可到策略和日志，订单链接生命周期，因子菜单按能力显示。账户选择后切换上下文；跨节点聚合、告警收件与持久恢复状态仍有限。 | dash `/board`、`/order`、`/exec`、`/risk`、`/factor` 和 `+layout.svelte`、[WP13](result-wp13-hubstate.md) |
| 10. 排障 | 部分 | 有失败终态、日志、账户连接、空订单/空时序、无模型、空对比等状态。数据审计、运行计划、回放/实盘一致性及底层修复仍需外部入口。缺按任务、配置版本、账户和订单互相跳转的统一诊断索引。 | `web/dev/{api_dev,bt_ext}.go`、`web/live/{lifecycle,events_ws}.go`、`entry/{audit,runtime_tools,runtime_plan}.go`、[WP19](result-wp19-qa.md) |

- **发现能力与帮助**　已见策略树搜索、数据和任务页面筛选、日志检索及助手。布局未发现横跨策略、任务、数据、账户或文档的搜索/命令面板。首页、配置、部署和 dash 登录有文档入口，页面级错误到对应说明的覆盖待核实。依据 dev 与 dash 的 `+layout.svelte`、dev `/strategy`、`/setting`、`/trade` 和 `web/ui/src/routes/dash/+page@.svelte`。
- **语言与移动端**　Paraglide 支持 `en-US`、`zh-CN`，设置可切页面语言。WP19 验证了 390 px 导航和 K 线，桌面与窄屏有不同布局。全流程窄屏操作、所有报错的本地化、软键盘下的 YAML/图表操作待核实。依据 `web/ui/project.inlang/settings.json`、`web/ui/messages/`、两端 `+layout.svelte`、[WP19](result-wp19-qa.md)。

## 5. 四个参考框架

依据本仓库四份调研的源码和官方资料索引。按其可证实的工作台范围比较，商业功能、面向所有账户的入口和未公开运维能力待核实。

| 参考 | 用户工作台与覆盖边界 | 对 banbot 的启发 |
| --- | --- | --- |
| QuantConnect Cloud / LEAN CLI | Cloud 以项目串联编辑、研究、回测报告、优化及实盘部署与监控。LEAN CLI 另有本地和云端开发/执行入口，运行节点及券商能力影响部署选项。 | 导航以项目和使用阶段组织；沿用策略修订和回测来源到部署；用券商/账户预检与状态回链承接操作。见 [LEAN 调研 §§2–4](ref-lean.md)。 |
| NautilusTrader | 开源工作流以代码、配置、Catalog、`BacktestNode/TradingNode` 和 Notebook 为主，报告/tear sheet 承担交互分析；公开资料可证实这些组件，托管 UI 覆盖待核实。 | 同一配置模型贯通研究和实盘；提前展现数据依赖、环境、可见性与复现证据。见 [NautilusTrader 调研 §§1–4](ref-nautilus.md)。 |
| vectorbt / PRO | 社区版以 Python/Notebook 和 Plotly 图表为主，Dash 示例聚焦同屏筛选、重算与对比。PRO 公开资料包含时序交叉验证、模拟、自动化、AI 和 MCP；完整账户运维工作台待核实。 | 研究工作台同屏放参数、训练/测试窗口、最优候选和结果；选中试验能继续复测或比较。见 [vectorbt 调研 §§2–4](ref-vectorbt.md)。 |
| Hikyuu | HikyuuTDX 桌面应用承载数据导入和更新，策略、组合和分析大量走 Python、Notebook 和图形；HikyuuHub 用于组件发现与复用。 | 数据维护按任务和来源组织，策略模板从可运行组件进入研究。见 [Hikyuu 调研 §§1–4](ref-hikyuu.md)。 |

## 6. 建议的信息架构与验收

保留 dev 与 dash 的服务、账户和授权边界，共用导航概念与可携带的运行身份。研究侧以策略修订、配置摘要、数据快照和任务 ID 串联页面。仪表盘以节点、账户、环境和运行 ID 定位。跨端跳转从已授权目标解析身份。任务中心与设置中心可先各自接入所在服务，再提供明确的跨端链接。现有入口与约束见 dev/dash `+layout.svelte`、`web/dev/{api_dev,bt_ext,optimize}.go`、`web/live/auth.go`。

| 分区 | 建议入口 |
| --- | --- |
| 开始与工作区 | 首次检查、示例策略、继续上次任务。安装文档、数据目录、DB、行情、策略编译及首个回测依次呈现。 |
| 策略与研究 | 策略编辑/目录、参数和依赖、回测、优化、因子研究、对比。结果支持从选定版本发起下一步。 |
| 数据 | 市场/标的目录、序列 schema、覆盖、缺口、下载/导入导出、质量报告。普通数据与专家维护共享来源定位。 |
| 运行与账户 | 模拟/实盘部署、节点/账户、策略任务、订单、执行、风险、因子、绩效、停机。显式展示环境和权限。 |
| 任务与诊断 | 下载、构建、回测、优化、部署及其日志、状态、重试、报告。按任务、节点、账户、订单跳转到源页面。 |
| 设置与帮助 | 数据/连接、回测默认值、账户及权限、通知、模型、时间与语言。显示配置来源、运行值、保存值和重启要求；保留高级 YAML。 |

| 优先级 | 补齐项 | 规模 / 核心 | 验收标准 | 现有依据 |
| --- | --- | --- | --- | --- |
| P0 | 首次检查、最小配置表单与任务续接 | M / 条件 | 新数据目录打开后看到实际 DB/行情/策略状态；能完成数据库连通性检查、选择市场和示例、下载缺口并提交首个回测；失败能定位字段并在修复后继续。YAML 扩展字段及未知键往返保留，凭据按引用或掩码呈现。 | `entry/runtime_web.go`、`web/dev/{service_editor,preflight}.go` |
| P0 | 统一任务中心与研究结果交接 | M / 否 | 下载、构建、回测、优化可从一处找到状态、输入摘要、失败原因、日志和产物；复制链接重开同一任务；数据区段、回测和试验可用同一策略/数据身份生成下一步草稿，取消能力与实际支持一致。 | `web/dev/{download_task,bt_ext,optimize,service_cancel}.go`、dev `/backtest/compare` 与 `/optimize` |
| P0 | 模拟盘部署向导，再接受管实盘 | L / 是 | 先用已注册节点，从选定研究版本创建 `dry_run` 运行；显示配置/数据/账户预检、运行 ID、状态和 dash 链接。实盘阶段须另选目标账户和环境，提交前可审阅差异，受权限、审计与重复提交保护。启动失败可诊断，受管停机能显示阶段并恢复观察。 | `entry/{strategy_commands,execution_robot,lifecycle,hub_registration}.go`、`web/live/lifecycle.go` |
| P1 | 高级数据、派生与质量诊断 | M / 条件 | 已注册源显示能力、schema、类型、NULL、覆盖和缺口；能提交支持的下载；派生诊断列出来源腿及对齐/预热；审计报告可按归档或时间范围打开。涉及 QuestDB 的新数据维护沿用可见性校验，专项测试覆盖超时、重试或替换前验证。 | `data/source_catalog.go`、`derive/`、`web/base/`、`entry/audit.go`、[02](../project/02_data_storage.md) |
| P1 | 因子/组合研究工作台与优化窗口 | L / 条件 | 可验证表达式、输入、版本、预算和执行模式，运行 `research` 并读标签/组合产物；在试验看到训练与测试窗口、参数和结果来源。若加入因子寻优，先验证搜索参数绑定、复现和样本外口径。 | `factor/{expr,research,runner}/`、`entry/factor_config.go`、`web/dev/{factor_params_draft,optimize}.go` |
| P1 | 运行诊断和统一设置 | M / 条件 | 可从订单进入事件链、相关日志及审计，按节点和账户定位 Hub/停机证据。设置显示配置来源和生效要求，通知测试具有明确结果；权限不足、节点离线、无数据和功能未启用分别可辨。 | `web/live/{config_edit,factor_api,events_ws,ops_api,order_api}.go`、`rpc/session.go` |
| P2 | 全局搜索、命令面板、双语与窄屏验收 | M / 否 | 从布局键盘入口检索已授权的页面、策略、任务、数据和帮助，结果可直接打开。在 390 px 与桌面宽度验证任务阅读、错误处理、账户切换与已有确认流程，中英文各走一遍；监控和常用操作可用，复杂编辑可切到宽屏。 | 两端 `+layout.svelte`、`web/ui/project.inlang/settings.json`、[WP19](result-wp19-qa.md) |
| P2 | 模型和 MCP 设置与帮助 | M / 否 | 明示模型可用性、所选账户、可见工具、外发配置和失败原因。未配置时可进入设置或文档，实盘写操作仍走既有确认与账户授权。 | `web/{agent,mcp}/`、`web/{dev,live}/agent_api.go` |
| 保留 | 系统安装、任意 Go 扩展、批量迁移/破坏性修复、诊断底层工具 | S / 否 | UI 当前任务能链接到相应文档与 CLI 帮助，包含经校验的环境/路径与参数提示，无凭据回显。验收覆盖常规用户旅程，不要求浏览器逐个镜像专家命令。 | `entry/{common,main,runtime_tools}.go`、[01](../project/01_foundation.md)、[02](../project/02_data_storage.md) |

建议以两条可复验路径判断「几乎所有常用操作可在 UI 内完成」。从已安装服务完成首个回测、优化、模拟部署及监控。把同一策略修订经预检部署到已授权实盘账户，并能在 dash 完成日常操作、诊断及受管停机。上线前需在含真实行情的隔离环境复核任务、权限与可见性，性能按 [现有基线](perf-baseline-report.md) 记录。
