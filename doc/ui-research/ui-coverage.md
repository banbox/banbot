# banbot UI 能力覆盖审计

覆盖状态对应 `codex/integrate3`。证据来自 Cobra 注册及配置结构、Web/MCP 服务注册与 Svelte 页面调用。双语浏览器验证范围见 [集成报告](result-integrate3.md)。外部策略项目自行注册的命令和数据源依各项目而定。页面路径以 `web/ui/src/routes/(dev)` 和 `web/ui/src/routes/dash` 为准。

## 1. 能力覆盖矩阵

“完成”按 [第二轮决策](plan-v2.md) 的用户流程范围判定。API/MCP 有相同数据，页面仅展示子集或承接已有产物时记为“部分”。进入仪表盘需要已运行的机器人和账户授权。实盘外部动作只申请审批，批准由仪表盘操作者执行。

| 能力 | CLI / 配置 | 开发页面 | 仪表盘 | MCP / 助手 | 状态与剩余边界 |
| --- | --- | --- | --- | --- | --- |
| 首次检查、配置、续接 | `init`、`web`、`tool doctor`、配置层 | `/` 检查与续接，`/setting` 表单、掩码 YAML、DB/行情测试 | 登录、`/dash/setting` 脱敏与两键覆盖 | 开发 schema、实盘脱敏摘要 | 完成浏览器引导。主机安装、目录与服务启动由主机操作。 |
| 市场、品种与策略轮换 | `tool symbols`、`pairlists`、`pairmgr` | `/data` 品种和覆盖，YAML 编辑筛选 | 策略任务、当前交易对 | 开发品种，实盘任务 | 部分。筛选链试跑、轮换命中解释仍靠配置与策略侧。 |
| K 线与注册源任务 | `kline down/ranges`、`series list/down` | `/data`、`/data/item`、`/data/series`、`/data/download`、`/tasks`，覆盖/缺口、能力、schema、原值与支持的下载 | `/dash/kline`、`/dash/series` 查询 | 开发 schema/覆盖/下载，实盘原值 | 完成已有来源的日常读查和下载。自定义 Go 来源注册和任意写入留在策略项目。 |
| 时序与 K 线交换格式 | `data export/import/archive`、`kline load/export`、`tick convert/to-kline` | 数据工具迁移 protobuf，图表导入指标 CSV，`/data/series?view=export` 导出查询返回的 K 线或原始时序 CSV | 图表 CSV 适用认证及兼容设置 | 时序查询 | 部分。浏览器 CSV 单查询最多 1,000 行。批量 ZIP/CSV、复权变体、归档写入、tick 转换保留 CLI。 |
| 数据诊断与维护 | `internal inspect-data-plan`、`tool data-audit`、`kline verify/repair-ranges/agg/adj-calc/adj-export/correct/purge` | `/data/diagnostics` 预览派生输入、对齐、预热，`/data/diagnostics/audit` 读已有报告，品种页展示已知区间、缺口和组合品种复权因子 | 行情图、执行连通性和交易动作审计 | 开发覆盖与 schema | 完成派生及审计读视图。编译策略实际订阅、全量校验、聚合/复权写入、报告生成和破坏性维护留在 CLI。数据工具抽屉保留已有校正/清理。 |
| 编写时序策略、构建 | Go、`tool list-strats` | `/strategy` 文件树、源码、模板及保存，构建可在布局和设置触发，产物进 `/tasks` | `/dash/strat_job` 参数和启停 | 开发策略/源码/参数、编辑及构建 | 完成现有 Go 工作流。任意 Go 扩展安装和沙箱编译镜像保留主机侧。 |
| 因子表达式、组合与研究 | `validate/explain/research`、`run_policy`、旧 `tool bt-factor` | `/factor` 草稿、表达式校验与研究产物，`/backtest/new` 因子参数与统一预检 | `/dash/factor` 按能力显示账本、目标及配对 | 开发因子元数据/统一回测，实盘因子状态 | 完成限界工作台。研究运行需开启专用开关及开发端密码。自定义模型、复杂组合及旧订单样本筛选留在 YAML/Go/CLI。 |
| 回测与报告 | `backtest`、`tool backtest-summary/compare-backtests/bt-result` | `/backtest/{new,item,compare}` 预检、网格、重跑、输入、对比、生命周期、日志、因子时间线、基准、任意 Values 叠图和导出 | 实盘对应订单、行情与绩效 | 开发回测、批次、确定性及报告 | 完成。高级运行参数仍可用 YAML。信号与旧产物缺失受落盘配置和版本影响。任意批次和报告重建留在工具或 CLI。 |
| 优化及研究交接 | `optimize`、`bt-opt`、`tool collect-opt/test-pickers` | `/optimize` 时序优化及滚动窗口、试验、回测草稿，来源可交给部署 | — | 开发优化、试验、窗口 | 完成时序流程。picker 实验全参数和日志批处理保留 CLI。因子寻优及非数值网格排除。 |
| 任务索引及回读 | `tool task-status` | `/tasks` 跨下载、导入、构建、回测、优化，详情状态、日志、产物和支持的取消，通过任务 ID 回读 | 部署对应 `/trade`，巡检及审批有各自页 | 开发任务中心、查询和取消 | 完成。服务启动后将无执行者的下载、导入、回测和优化标为中断，保留进度与已有产物。 |
| 模拟盘与实盘部署 | `trade`、`hub`、`execution` | `/trade` 从策略、回测或试验预检、启动和停止受管 dry_run。生成实盘配置和检查单 | 连接既有节点，执行页查看生命周期和机器人版本 | 开发受管部署状态，实盘停机证据 | 完成方案范围。真实进程启停、Hub 注册/接管、执行账本修复保留运维侧。 |
| 实盘只读与低风险运营 | `inspect`、`version`、`live down-order` | — | `/dash/{board,exec,risk,factor,log,order,series,perf,rebate,tool,audit,inspect}`。私有交易所历史受账户和 Hub 凭据边界约束 | 实盘状态、账本、诊断、巡检、审计 | 完成单节点、所选账户的读视图。未建设多账户/多节点汇总。历史诊断的已采集数据依节点能力。 |
| 实盘操作、审批及通知 | `live close-order`、Telegram、`rpc_channels` | 部署停止请求仅供受管模拟进程 | `/dash/order` 平仓，`/dash/strat_job` Job 控制，`/dash/board` 入场暂停，`/dash/approvals` 审批、对账与核实，设置页通知测试及逐渠道回执 | 外部写按角色申请，查询本人操作及对账结论 | 完成本轮模拟盘审批与通知测试流程。真实交易验收另行进行。 |
| 搜索、代理及接入 | `mcp`、客户端子命令、`inspect`、`llm_models` | 导航与命令面板，`/agent` 状态、工具、隐私、模型测试及当前客户端片段 | 命令面板、`/dash/agent`、`/dash/inspect` | 开发/实盘分离，远端白名单只读网关 | 完成方案范围。客户端安装/卸载、网关和巡检进程管理保留 CLI。 |

## 2. Cobra 命令与页面

依据 `entry/{main,common,strategy_commands,query_commands,query_market,query_report,mcp}.go`、`strat/main.go`、`opt/tools.go`。列表采用主名。各下级命令的 `--help` 说明全部参数，旧下划线别名原有兼容性由注册决定。重点查询的 `--json` 契约见 [项目手册](../project/08_entry_opt_web_rpc.md#cli-查询的-json-契约)。

| 命令 | 页面覆盖 |
| --- | --- |
| 默认启动、`web`、`init`、`tool doctor`、`version` | 启动开发端后用 `/` 与 `/setting`。首检覆盖数据库、行情、编译条件及历史任务。CLI 初始化/主机检查走命令行，`/dash/exec` 显示远端机器人软件版本。 |
| `backtest`、`tool validate-config` | `/backtest/new` 预检、时序/因子/混合回测与支持的网格，`/backtest`、`/tasks` 查状态。静态 CLI 输出与浏览器的行情覆盖预检各有边界。 |
| `research`、`validate`、`explain` | `/factor` 表达式校验、计划摘要、历史研究及产物。独立 spec 文件走 CLI。 |
| `optimize`、`bt-opt` | `/optimize` 标准、滚动优化，试验及回测交接。 |
| `trade`、`hub`（`spider`） | `/trade` 受管模拟运行、实盘配置预览。`/dash/exec` 读已有机器人状态。Hub 主机进程、路由和注册走 CLI/运维。 |
| `inspect` | `/dash/inspect` 读已发布的当前账户快照。定时配置、通知、`--once` 和目标注册走 CLI。 |
| `mcp`、`mcp config/install/doctor/scaffold/gateway` | `/agent` 与 `/dash/agent` 显示浏览器助手和接入设置，片段生成对应 `config`。stdio、安装/移除、诊断、脚手架、网关启动走 CLI。 |
| `data export/import`、`kline down/correct/purge` | `/data` 与 `/data/item` 的数据工具，`/data/download` 及 `/tasks` 查支持的任务。迁移用工作区服务端目录。 |
| `data archive`、`tool data-audit refresh-review/funding` | `/data/diagnostics/audit` 读已经保存的报告，因子工作台可引用归档。生成归档或报告走 CLI。 |
| `tool symbols`、`kline ranges` | `/data` 品种、来源和时间范围，`/data/item` 品种数据及缺口。 |
| `series list/down` | `/data` 数据源目录、`/data/series` 查询与支持的下载、`/dash/series` 账户读视图。 |
| `kline export/load`、`tick convert/to-kline` | `/data/series?view=export` 单次已查的原值 CSV，`/kline`、`/dash/kline` 图表指标 CSV。批量 ZIP、写库导入、tick 转换走 CLI。 |
| `kline repair-ranges/verify/agg/adj-calc/adj-export` | `/data/item` 读覆盖和组合品种复权因子，派生预览见 `/data/diagnostics`。整库校验、修复、聚合和复权批处理走 CLI。 |
| `tool list-strats/task-status/backtest-summary/compare-backtests` | 依次对应 `/strategy` 与回测选择器、`/tasks`、`/backtest/item`、`/backtest/compare`。CLI 报告命令可在本机已有产物目录运行。 |
| `tool collect-opt/merge-assets/bt-result` | `/optimize` 试验、`/backtest/compare` 资产比较、`/backtest/item` 已有报告。日志汇总、任意 HTML 合并、报告重建走 CLI。 |
| `tool sim-bt/test-pickers/load-cal/data-server/calc-perfs/corr/cmp-orders/bt-factor/test-live-bars` | CLI 专家工具。浏览器展示既有回测、绩效、数据和订单诊断。文件处理、离线研究流程、日历导入及守护进程仍由命令入口负责。 |
| `live down-order/close-order` | `/dash/tool` 支持账户交易历史下载，`/dash/order` 支持有权平仓与预览。选项受机器人账户能力约束。 |
| 隐藏的 `internal inspect-data-plan` | `/data/diagnostics` 可编译粘贴的派生声明。实际编译策略订阅计划用 CLI。 |

## 3. 配置项与页面

根键对照 `config/types.go` 的 `Config` 和 `doc/config.yml`。扩展规格对照 `config/{unified,run_spec}.go`，表单白名单以 `web/dev/service_setup_config.go`、`web/live/config_edit.go` 为准。YAML 表示在对应工作区编辑或工作流中提交，配置仍按已有叠加、脱敏和应用规则处理。

| 配置项 | 专用表单、观测与 YAML 路径 |
| --- | --- |
| `name env market_type extra_markets contract_type concur_num spider_addr kline_source watch_jobs exchange` | `/setting` 表单覆盖 `market_type contract_type exchange.name` 与公开行情连接测试，其余走 YAML。`/trade` 选择环境生成配置。`kline_source` 为兼容字段。 |
| `database.{url,db_type,max_pool_size,auto_create,retention,sid_registry_url,qdb_mem_pct,qdb_max_mem_mb}` | 前四项在 `/setting` 表单，有数据库连通性测试，其余 YAML。 |
| `accounts.<账户>`、交易所 `prod/test` 凭据与适配器选项 | `/setting` 账户选择或创建、`no_trade`、显式替换所选生产交易所的 `api_key/api_secret`，其余账户参数、交易所 `password`、代理和费率走 YAML。Dash 登录与切换使用现有账户角色。 |
| `time_start time_end timerange timeframes run_timeframes display_timezone show_lang_code ntp_lang_code` | `/setting` 的起止日期和时区，回测日期/周期辅助，`/dash/setting` 两键覆盖 `display_timezone/show_lang_code`。其余 YAML。浏览器语言及显示时区偏好另有控制。 |
| `stake_currency stake_amount stake_pct max_stake_amt wallet_amounts draw_balance_over leverage limit_vol_secs put_limit_secs account_pull_secs odbook_ttl stop_enter_bars order_type prefire margin_add_rate charge_on_bomb take_over_strat close_on_stuck open_vol_rate min_open_rate low_cost_action relay_sim_unfinish order_bar_max max_open_orders max_simul_open fatal_stop fatal_stop_hours` | `stake_currency/stake_amount` 有开发设置字段，首次回测可初始化模拟钱包。其余 YAML，运行状态在 `/dash/{board,exec,risk}`。`put_limit_secs/odbook_ttl` 在 execution 路径忽略。 |
| `bt_strict bt_no_kline_download bt_net_cost bt_legacy_intrabar bt_legacy_order_metrics bt_legacy_wallet_price bt_record_signals bt_slippage_bps bt_funding_apr bt_legacy_approx_funding bt_bar_order_seed bt_gap_bars bt_delist_penalty_bps bt_fresh_equity bt_gap_min_hours historical_coverage bt_in_live` | 前两项在 `/setting`，运行配置在 `/backtest/new` YAML 及预检，报告可读相应已记录证据。`bt_in_live` 兼容读取并告警。 |
| `run_policy strat_perf pairs pairmgr pairlists`，策略 `params/pair_params` 等 | 回测策略选择器、因子参数草稿与实盘 Job 声明参数有专用入口。筛选、轮换、策略组合和绩效参数走 YAML。 |
| `config_version data execution`、账户执行覆盖及 `run_policy` 的因子 `archive/chunks/snapshot/manifest/decision/research/universe/rolling_universe` 等 | 回测及优化 YAML、部署预检。`/factor` 支持 `definition/expressions` 和组合 `builder/mode/k/long_notional/short_notional` 等有限草稿；标签、数据快照及高级执行规格由配置提供。 |
| `api_server`、内部用户 `users`、`mcp`（含 `gateway_read`）及审批相关配置 | 开发端 YAML。实盘按 JWT、IP 与账户角色鉴权，`/dash/agent`、`/dash/approvals` 显示当前可用能力，网关、绑定、凭据和权限配置在进程启动侧。 |
| `rpc_channels`、`accounts.*.rpc_channels`、`mail`、`webhook` | YAML；`/dash/setting` 显示当前账户可见的脱敏渠道与状态。 |
| `llm_models`（URL、密钥、模型和外发策略等） | YAML；`/agent` 与 `/dash/agent` 投影模型状态、隐私及测试。 |
| `--datadir`、`--config[-data]`、监听/日志/诊断和 MCP/研究开关，巡检配置与网关 JSON | 进程启动及专家配置走 CLI。专用页面显示已启动能力或提供配置片段。 |

## 4. Web 接口与页面

### 开发端 HTTP

方法相同的一组路径共用前缀 `/api/dev/`。依据 `web/dev/{main,api_dev,bt_ext,optimize,openapi}.go` 及其注册函数。仅设置模式可用引导、设置及 OpenAPI。因子研究和部署请求另有各自权限和启用条件。

| 页面或共享入口 | GET | POST |
| --- | --- | --- |
| `/` 与工作区首检 | `onboarding/status`、`backtest_snapshot`、`download_task` | — |
| 布局、命令面板、日志、助手 | `ws`（升级）、`palette`、`logs`、`agent/status` | `build`、`agent/chat` |
| `/setting` 与开发端布局 | `setup/config`、`setup/yaml`、`setup/mode`、`build_envs`、`download` | `setup/config`、`setup/yaml`、`setup/test`、`build` |
| `/strategy` | `strat_tree`、`text` | `file_op`、`new_strat`、`save_text` |
| `/backtest` | `bt_tasks`、`bt_options` | `cancel_backtest`、`update_note`、`del_bt_reports` |
| `/backtest/new` | `available_strats`、`strategy_catalog`、`texts`、`backtest_snapshot`、`opt_trial_draft` | `factor_params_draft`、`backtest_preflight`、`run_backtest`、`run_backtest_grid`、`rerun_backtest`、`bt_data_draft`、`build` |
| `/backtest/item` | `backtest_snapshot`、`bt_detail`、`bt_orders`、`bt_signals`、`bt_order_lifecycle`、`bt_config`、`bt_logs`、`bt_html`、`bt_strat_tree`、`bt_strat_text`、`bt_factor_timeline`、`bt_benchmark`、`opt_trials`、`opt_trial_detail` | `cancel_backtest` |
| `/backtest/compare` | `backtest_batch`、`compare_metrics`、`compare_backtest_results`、`bt_research_curve`、`compare_assets`、`bt_benchmark` | — |
| `/optimize` | `bt_optimize_draft`、`available_strats`、`opt_options`、`opt_tasks`、`opt_trials`、`opt_trial_detail` | `run_optimize`、`cancel_optimize` |
| `/factor` | `factor_research`、`factor_research/id`、`factor_research/artifact` | `factor_draft`、`factor_validate`、`factor_research` |
| `/data` 与 `/data/item` | `symbols`、`series_ranges`、`data_source_capabilities`、`symbol_info`、`symbol_gaps`、`symbol_data` | `data_tools` |
| `/data/series`（含导出）与 `/data/download` | `data_series_diagnostics`、`data_source_capabilities`、`download_task` | `data_series_download` |
| `/data/diagnostics` 与 `/data/diagnostics/audit` | `data_derived_diagnostics`、`data_audit_reports`、`data_audit_report` | — |
| `/tasks` | `tasks`、`task`、`task_artifact` | `cancel_task` |
| `/trade` | `deploy/options`、`deploy/runs`、`deploy/run`、`bt_tasks`、`opt_tasks`、`opt_trials` | `deploy/preview`、`deploy/start`、`deploy/stop`、`deploy/live-preview` |
| `/agent` | `agent/settings` | `agent/model_test` |
| API 客户端 | `openapi.json`（发布策略目录与序列范围） | — |

### 实盘 HTTP

除显式给出完整路径的行外，前缀为 `/api/bot/`。依据 `web/live/{main,biz,auth,market_auth,series_api,status_api,ops_api,approval_api}.go` 及子注册函数。受保护路由取 JWT、登录 IP 规则和相应账户约束。旧写接口受配置中的角色兼容设置影响。

| 页面或共享入口 | GET | POST |
| --- | --- | --- |
| `/dash` 添加节点/登录 | — | `/api/login` |
| `/dash/board` | `balance`、`today_num`、`statistics`、`bot_info` | `refresh_wallet`、`delay_entry` |
| `/dash/order`、订单详情 | `orders`、`trade_summary`、`order_lifecycle`、`close_preview`、`private_exchange_data`、`exs_map`、`agent/order`（上下文） | `calc_profits`、`exit_order`、`close_exg_pos`、`force_enter` |
| `/dash/strat_job` | `stg_jobs`、`ops`（订单和设置页也用） | `set_job_params`、`set_job_enabled` |
| `/dash/exec`、`/dash/risk`、`/dash/factor` | `exec_status`、`lifecycle`、`version`、`risk_summary`、`factor_state` | — |
| `/dash/log`、`/dash/audit` | `log`、`remote_audit` | — |
| `/dash/approvals` | `approvals`、`approvals/:id` | `approvals/:id/approve`、`approvals/:id/reject`、`approvals/:id/verify` |
| `/dash/inspect` | `/api/inspect_result` | — |
| `/dash/kline`、`/dash/series` | `group_sta`、`exs_map`、账户 `kline/data_sources` 和 `kline/series`，另见共用图表 | — |
| `/dash/perf`、`/dash/rebate`、`/dash/tool` | `performance`、`task_pairs`、`incomes`、`get_down_trade`、`private_exchange_data` | `start_down_trade` |
| `/dash/setting` | `config`、`config_edit`、`settings_notifications` | `config_edit_preview`、`config_edit_apply`、`set_entry_pause`、`settings_notifications_test` |
| 布局/面板与 `/dash/agent` | `palette`、`ws`（升级）、`agent/status`、`agent/settings` | `agent/chat`、`agent/model_test` |
| API 或策略客户端 | `/api/ping`（连通性）、`openapi.json`（发布版本和风险摘要） | `/api/strat_call`（策略扩展协议）、`/api/mcp/gateway-read`（专用节点认证） |

共用图表在 `web/base` 注册。`/kline`、`/dash/kline`、回测和实盘订单图订阅 `GET /api/kline/{symbols,hist,all_inds,csv/list}`、`POST /api/kline/{calc_ind,csv/upload,csv/data}`、`GET /api/ws/ohlcv`（近期行情）。开发数据页和报告叠图用 `GET /api/kline/{data_sources,series}`，订单详情的 MAE/MFE 用 `GET /api/kline/order_excursion`。实盘图表按机器人认证/兼容配置挂载。

## 5. MCP 工具与页面

以下是页面中的对应工作流，MCP 使用独立传输和工具权限。开发端有 stdio 与可选回环 HTTP，开发助手按 `read/run/edit` 访问工具。实盘 MCP 按用户、账户与 `read/operate/trade` 授权，助手和外部客户端的写入都需服务端人工批准。模型外发按配置投影。工具注册及传输见 `web/{dev,live}/mcp*.go`、`web/mcp/`。

| 注册来源 | 工具 → 页面 |
| --- | --- |
| 开发策略与构建 | `list_strategies get_strategy_source get_strategy_params save_strategy_source build` → `/strategy`、`/backtest/new`、构建入口和 `/tasks`。保存源码、构建设编辑权限。 |
| 开发数据 | `list_symbols get_series_schema query_series get_data_coverage submit_data_download` → `/data`、`/data/item`、`/data/series`、`/data/download`。下载设运行权限。 |
| 开发回测提交 | `backtest_preflight submit_backtest submit_backtest_batch submit_backtest_grid rerun_backtest` → `/backtest/new` 单任务、网格和重跑。任意 YAML 的多任务原子批次保留 MCP。 |
| 开发回测读取 | `list_backtests get_task get_backtest_summary get_backtest_orders get_backtest_signals search_backtest_logs get_backtest_config_snapshot get_backtest_report_snapshot get_backtest_order_lifecycle get_backtest_factor_timeline` → `/backtest`、`/backtest/item`。 |
| 开发回测比较 | `get_backtest_batch compare_backtests compare_backtest_results` → `/backtest/compare`。 |
| 开发优化与任务 | `submit_optimize get_optimize_trials` → `/optimize`；`list_tasks get_task_center_status cancel_task` → `/tasks` 与相关研究任务控制。 |
| 开发部署和知识 | `list_deployments get_deployment` → `/trade`（MCP 仅在启用部署的认证回环服务上提供）；`get_kb get_config_schema list_skills get_skill` → 开发助手、配置帮助，原始资源及技能仍从 MCP/CLI 读取。 |
| 实盘账户、订单与绩效 | `get_bot_info get_balance` → `/dash/board`；`list_orders get_order_detail get_order_lifecycle get_trade_diagnostics` → `/dash/order`；`get_performance` → `/dash/perf`；`list_strat_jobs` → `/dash/strat_job`；`get_config` → `/dash/setting`、总览中的配置子集。 |
| 实盘诊断 | `get_exec_status get_shutdown_progress` → `/dash/exec`；`get_risk_summary` → `/dash/risk`；`get_factor_state` → `/dash/factor`；`tail_log` → `/dash/log`；`query_audit` → `/dash/audit`；`query_series` → `/dash/series`；`get_inspect_result` → `/dash/inspect`。 |
| 实盘审批与操作 | `list_operations get_operation` → `/dash/approvals`；`set_trading_switch close_order close_all_orders force_enter set_job_params set_job_enabled` → 审批，并有总览/订单/Job 的现有账户操作入口。 |
| 独立网关 | `list_nodes` 及白名单的 `get_bot_info get_balance list_strat_jobs list_orders get_performance get_exec_status get_risk_summary` → 仪表盘可切换单节点并进入上述账户页面。网关入口与节点间凭据由 CLI/部署配置管理。 |

开发资源包括知识、配置 schema 和回测摘要/配置、优化试验及任务状态 URI。浏览器对应页面为配置参考、`/backtest/item`、`/optimize` 和 `/tasks`。实盘资源为选定账户的巡检快照，浏览器对应 `/dash/inspect`。`backtest_review`、`optimization_review` 和 `readonly_inspection` 为传输层提示词。

## 6. 端到端验收与保留项

| 工作流 | 当前可操作链路 | 保留边界 |
| --- | --- | --- |
| 初始化到下载 | 首检 → 设置表单/连接测试 → 品种与来源 → 缺口或区间下载 → 任务中心 | 主机安装与自定义源注册。 |
| 策略到研究 | 策略编辑/构建 → 回测预检及结果 → 对比、优化、试验交接。因子可经草稿与研究产物页。 | 高级配置继续使用 YAML/Go，因子寻优与非数值网格排除。 |
| 模拟到监控 | 回测/试验 → 模拟部署预检 → 启动、状态页和仪表盘链接 → 停止。实盘差异和检查单可审阅。 | 真实账户进程启动、接管、生产验收和多节点汇总由独立工作处理。 |
| 读证据及排障 | 执行、巡检、事件、日志、K 线与数据页互相定位；只读 CSV 和回测报告导出用于外部分析。 | 整库校验和破坏性修复需要面向存储的操作边界。任意文件批处理未开放给 Web 服务。 |

第二轮验收约定见 [plan-v2](plan-v2.md) 与 [Agent 支持](agent-support.md)。四个框架的参考设计见 [LEAN](ref-lean.md)、[NautilusTrader](ref-nautilus.md)、[vectorbt](ref-vectorbt.md) 与 [Hikyuu](ref-hikyuu.md)。A2A、完整 OAuth、MCP Registry、`.mcpb`、Python SDK、签名 Webhook、任意 Go 扩展浏览器镜像均在本轮范围外。
