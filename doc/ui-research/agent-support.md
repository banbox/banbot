# Banbot Agent 支持现状与方案

代码核对基准为 `main` 的 `4b2e53327085`，公开资料查阅于 2026-12-05。竞品有公开发布日期时另注。依据为工具注册、调用链及 [UI 方案](proposal.md)、[项目 Web/CLI 文档](../project/08_entry_opt_web_rpc.md) 和 [性能基线](perf-baseline-report.md)。客户端与生产环境互通均待核实。

## 1. Banbot 现状

### 入口、身份与副作用

| 入口 | 已核实的实现 | 代码 |
| --- | --- | --- |
| dev stdio | `banbot mcp` 复用开发服务装配和任务调度。stdout 专供协议，诊断走 stderr。依赖本机用户的文件与进程权限。宿主退出会中断运行中任务，带任务 ID 的成功响应已有提示。 | `entry/mcp.go`、`entry/common.go`、`entry/runtime_web.go`、`web/dev/mcp_runtime.go`、`web/mcp/registry.go` |
| dev HTTP | `banbot web --mcp` 在同进程开独立 `net/http` 监听，默认 `127.0.0.1:8001/api/mcp`，`--mcp-port` 可改，支持带会话的 Streamable HTTP。配置 `--password` 时每次请求做 Basic Auth，用户名为 `banbot`。拒绝带 `Origin` 的请求。stdio 与 HTTP 默认均为 `read`，这个级别允许提交、取消研究任务与下载。`--mcp-write` 额外开启源码编辑和构建，源码保存要求原摘要，路径受项目根约束。 | `web/dev/main.go`、`web/dev/mcp_runtime.go`、`web/mcp/transport.go`、`web/dev/mcp_tools.go`、`web/dev/service_editor.go` |
| live MCP | 实盘监听器的 `POST /api/mcp`，默认关闭。Fiber 适配无会话 Streamable HTTP JSON，GET/DELETE 返回 405，无 SSE，拒带 `Origin`。每次校验 `X-Authorization: Bearer <JWT>`、允许 IP、`X-Account` 的账户权限与节点归属。`read < operate < trade` 取 `api_server.mcp.level` 与用户 `mcp_level` 的较低者，缺省是 `read`。`acc_roles` 校验账户访问，MCP 动作用 `mcp_level` 分级。发现与调用均过滤。 | `web/live/main.go`、`web/live/auth.go`、`web/live/mcp_auth.go`、`web/live/status_api.go`、`config/types.go`、`web/mcp/stateless.go` |
| live 写入 | 必需 `idempotency_key`。省略 `confirm` 返回影响预览，平仓名义金额是估算。外部客户端提交 `confirm: true` 即进入现有命令服务，服务端会按当时状态校验账户、`NoTrade`、订单管理器及执行准入，预览与人工身份尚无服务端绑定。按来源、认证主体和动作限频，每秒一次，幂等另含账户及键，同键异参拒绝。命令缓存主要是进程内 `seen/pending`，端到端跨重启去重待核实。平仓跨过执行边界后同键重放原结果，包括部分失败。执行路径有结构化日志及异步 JSONL 审计，队列满可丢并计数。预览、只读和网关拒绝尚无同等审计。 | `web/live/mcp_writes.go`、`biz/remote_command.go`、`biz/remote_command_enter.go`、`biz/remote_command_closeall_test.go`、`biz/remote_audit.go` |
| 浏览器助手 | dev `/api/dev/agent/{status,chat}` 与 live `/api/bot/agent/{status,chat,confirm}` 在服务端直接调用各自工具注册表，使用 `llm_models` 第一项有效配置，经 Eino 流式对话，单请求至多 8 轮模型、12 次工具、90 秒。live 工具沿用账户与 MCP 级别。模型传入的 `confirm` 被剥离，人工在浏览器提交绑定操作者、账户、工具和参数的两分钟一次性凭证，服务端再次核权。`agent_share_trading_data` 默认关闭，敏感结果留在浏览器，用户消息仍发给模型。该开关覆盖浏览器助手，外部 MCP 客户端自行决定如何处理收到的结果。 | `web/dev/agent_api.go`、`web/live/agent_api.go`、`web/agent/{http,agent,confirm,privacy}.go`、`web/ui/src/lib/agent/AgentPanel.svelte` |
| 知识与 skills | `get_kb` 提供时序、因子、统计套利知识。`list_skills`、`get_skill` 提供 `banbot-research`、`banbot-optimize`、`banbot-live-ops`。均在 dev 注册表，后者是操作指引。live 注册表只注册 live 工具。 | `kb/kb.go`、`kb/skills.go`、`kb/skills/`、`web/dev/{mcp_tools,agent_api}.go`、`web/live/mcp_tools.go` |

### 完整工具清单

| 端与级别 | 工具 | 注册路径 |
| --- | --- | --- |
| dev `read` · 策略 | `list_strategies`、`get_strategy_source`、`get_strategy_params` | `web/dev/mcp_tools.go` |
| dev `read` · 回测 | `backtest_preflight`、`submit_backtest`、`get_task`、`list_backtests`、`get_backtest_summary`、`get_backtest_orders`、`get_backtest_signals`、`search_backtest_logs` | `web/dev/mcp_tools.go` |
| dev `read` · 比较与优化 | `compare_backtests`、`compare_backtest_results`、`cancel_task`、`submit_optimize`、`get_optimize_trials` | `web/dev/mcp_research_tasks.go` |
| dev `read` · 数据 | `list_symbols`、`get_series_schema`、`query_series`、`get_data_coverage`、`submit_data_download` | `web/dev/mcp_data.go` |
| dev `read` · 知识与配置 | `get_kb`、`get_config_schema`、`list_skills`、`get_skill` | `web/dev/mcp_tools.go`、`web/dev/agent_api.go` |
| dev `operate` | `save_strategy_source`、`build` | `web/dev/mcp_tools.go` |
| live `read` | `get_bot_info`、`get_balance`、`list_orders`、`get_performance`、`list_strat_jobs`、`get_config`、`tail_log`、`get_exec_status`、`get_risk_summary`、`query_series` | `web/live/mcp_tools.go` |
| live `operate` | `set_trading_switch`、`close_order` | `web/live/mcp_writes.go` |
| live `trade` | `close_all_orders`、`force_enter`、`set_job_params`、`set_job_enabled` | `web/live/mcp_writes.go` |

dev 共 27 个工具，其中 25 个为 `read`。live 共 16 个工具。两端共用官方 Go SDK 和 `web/mcp.Registry`。输入采用 JSON Schema 并拒绝未知属性。回包有 `structuredContent`、文本副本、`isError` 和 `source`，来源含版本、时区及适用的任务、Unix 毫秒边界与游标。两端时序读取保留 `DataSeries.Values` 的任意字段、类型与 NULL。三个研究提交工具在 SQLite 事务中按数据目录、任务类型和键去重，同键异参冲突。依据见 `go.mod`、`web/mcp/registry.go`、`web/dev/service_mcp_tasks.go`、`web/{dev/mcp_data,live/mcp_tools,base/service_series}.go`。

### 与全功能入口的差距

| 能力域 | 已覆盖与缺口 | 核对路径 |
| --- | --- | --- |
| 六个核心功能 | 信号落盘可经 `get_backtest_signals` 分页读取。因子参数已有目录与定义读取，专用参数草稿仍走 Web。Hub 执行、策略与风险摘要已有工具，`get_exec_status` 显式关闭 `factor_targets`，因子状态详情仍走 `/factor_state`。实盘与回测订单事件链、停机进度仍走 Web。确定性比对已通过 `compare_backtest_results` 提供。 | `web/dev/{backtest_signals,factor_params_draft,mcp_tools,mcp_research_tasks,bt_determinism,api_dev}.go`、`web/live/{mcp_tools,status_api,factor_api,order_lifecycle,lifecycle}.go`、[六项交付索引](proposal.md) |
| dev 研究与数据 | 已覆盖预检、提交、优化、对比、概要与行情覆盖。Web 另有重跑、网格/批次、配置/报告快照、基准/研究曲线、跨任务资产比较、草稿/注释、项目脚手架、结构性文件操作及数据维护。优先补重跑、批次、可复查产物/快照，其余按需求。把删报告与破坏性维护留在管理入口。 | `web/dev/{api_dev,bt_ext,optimize,data_tools,research_draft,service_reports}.go` |
| live 诊断与管理 | 已覆盖余额、订单概要、风险、执行、策略任务与受控动作。Web 另有订单详情和成交诊断、交易所私有数据、审计、配置预览/应用、钱包刷新、成交下载、平交易所仓位等。优先补受权限约束的只读诊断。交易所仓位平仓、配置应用、进程终止、凭据与通用执行不纳入公开工具目录。 | `web/live/{biz,order_api,trade_summary,private_exchange_data,ops_api,config_edit,events_ws}.go` |
| 长任务与事件 | `get_task` 轮询回测、优化、下载，`get_optimize_trials` 可读试验进度。`cancel_task` 仅覆盖排队或当前实例运行的回测/优化。开发 Web 有进度 WS，live 的 `/api/bot/ws` 已有账户事件和生命周期主题。MCP 注册表未注册 progress 通知、任务扩展或订阅，dev HTTP 具备流式传输也不会自动推送任务进度。 | `web/dev/{common,websocket,download_task,mcp_tools,mcp_research_tasks,service_cancel}.go`、`web/live/events_ws.go`、`web/mcp/{registry,transport,stateless}.go` |
| resources、prompts、错误 | 知识和工作流目前均为 tools。注册表只调用 `AddTool`，未实现原生 `resources`、`prompts` 或资源订阅。业务错误只有 `stage/field/reason`，未知与无权同报不可用，未识别错误泛化为 `operation failed`。live 进行中和限流可落入同一 `rate_limit`，无稳定错误码、可重试标记、重试间隔或请求关联 ID。部分平仓错误在工具层无法返回原计数。 | `web/mcp/registry.go`、`web/live/mcp_writes.go`、`biz/remote_command.go` |
| 文档与安装 | 中文和英文已有 stdio/HTTP、助手和通用 JSON 示例，项目文档有 live JWT 与权限表，已有 HTTP 本地冒烟。项目注册策略仍需使用编入策略的二进制。当前命令无 `mcp install`，未见客户端配置生成器、Claude 扩展、插件或 Registry 发布清单。 | [接入指南](../../bandoc/zh-CN/advanced/mcp.md)、[实盘协议](../project/08_entry_opt_web_rpc.md#实盘-mcp)、[冒烟脚本](../../scripts/mcp-smoke/README.md)、`entry/mcp.go`、`docker/Dockerfile` |

## 2. 参考产品与证据

| 产品 | 已核实的 Agent 接入 | 来源与日期 |
| --- | --- | --- |
| QuantConnect | 官方托管 MCP 经浏览器选择组织授权，要求付费 Agent 节点。项目、文件、编译、Notebook、数据、异步回测/优化和部署共享 API。远程公告明确提到模拟盘部署和查询既有 live 算法，工具文档另列独立 stop/liquidate，具体账户在各权限下的可写范围待核实。Ask Mia 在 Algorithm Lab 内可读上下文、编辑、回测。LEAN CLI 支持本机与云工作流。Cloud REST 有 OpenAPI 和按用户 ID、令牌摘要、时间戳认证。可借鉴任务 ID、计算配额、客户端直连及停机/平仓独立授权。 | [远程 MCP 公告，2026-11-03][qc-remote]、[官方仓库][qc-repo]、[工具][qc-tools]、[Mia，2023-08-17][qc-mia]、[Mia V2，2025-12-19][qc-mia2]、[LEAN CLI，2021-06-07][qc-cli]、[Cloud API][qc-api]、[OpenAPI][qc-openapi] |
| NautilusTrader | 开源 `develop` 的 `AGENTS.md` 引用 `AI_POLICY.md`/贡献规范，`CLAUDE.md` 转引 `AGENTS.md`。在公开主仓入口和指引查不到随核心引擎分发的 MCP 或独立开发者 skills 包。官方另有早期 `nautilus_agents` SDK，以范围受限的观测、提议和回执类型让进程外策略提出语义动作，README 标明早期 alpha，未附传输。商业 NautilusTrader Pro 有远端数据 MCP，Bearer API key、配额和限流，查不到公开的交易控制契约或 MCP 首发日。可借鉴将建议与执行权限分开。 | [AGENTS.md][nt-agents]、[CLAUDE.md][nt-claude]、[AI Policy][nt-policy]、[Agents SDK，仓库创建于 2026-04-05][nt-sdk]、[Pro MCP][nt-mcp] |
| vectorbt PRO | ChatVBT 面向 Python/Notebook 研究问答，知识库检索文档、API、示例和社区记录并返回来源。官方 MCP 支持本机 stdio 和默认回环的 Streamable HTTP，可查安装版本、API、源码和 `list_skills/get_skill`。`run_code` 只在 stdio 暴露，用持久 Jupyter 内核。`vbt mcp config` 给客户端配置，官网示例另有 `vbt agents install`。可借鉴按安装版本查知识与工具，以及按传输限制能力。PRO MCP 首发日查不到。 | [ChatVBT][vbt-chat]、[知识检索][vbt-kb]、[MCP][vbt-mcp]、[skills 安装示例，标注版本 2026.10.5][vbt-home] |
| Hikyuu | 官方 `AGENTS.md` 提供 AI 开发上下文与构建测试指南。文档用可替换策略部件解释如何引入 AI 决策，Python/交互工具和 Notebook 可作研究入口，`PartRegistry.to_json()` 导出部件元数据。公开文档、仓库及先前固定提交的检查中查不到官方 MCP、内置对话助手或独立发布的 Agent skills。`SpotAgent` 是行情接收组件。可借鉴将策略部件契约导出成机器可读数据。 | [2.8.3 发布，2026-09-30][hk-release]、[AGENTS.md][hk-agents]、[官方 AI 接入说明][hk-overview]、[源码与核对范围](ref-hikyuu.md#3-agentaimcp-与自动化) |
| Alpaca | 官方 MCP 连接 Trading API，可读账户和行情并下单，支持 Paper/Live。V2 用 OpenAPI 同步工具 schema，以 toolsets 过滤工具。可借鉴按用途选工具与先走模拟盘，同时为 banbot 保留显式发布白名单。 | [官方首发公告，2025-11-20][alpaca-launch]、[V2，2026-04-09][alpaca-v2]、[Trading API MCP][alpaca-doc] |
| Coinbase | 官方交易 Agent 同时提供 CLI、技能入口和 MCP。远程 OAuth 允许选择共享的 portfolio，官方文档建议单独建立组合与资金隔离。可借鉴显式授权账户和订单预览。 | [发布公告，2026-06-11][cb-launch]、[远程 OAuth 更新，2026-06-19][cb-change]、[Coinbase MCP][cb-doc] |
| Freqtrade | 社区 `kukapay/freqtrade-mcp` 以独立 Python 进程经 Freqtrade REST 读取并可下单、启停、重载配置。Freqtrade 官方提供 REST 与可选 OpenAPI，官方 MCP 查不到。可借鉴独立适配进程，社区工具的直接写入权限须按 banbot 自身模型重新设计。 | [社区实现，仓库创建于 2025-03-24][ft-mcp]、[Freqtrade 官方 REST][ft-api] |

## 3. 推荐架构与安全边界

**研究 MCP 和实盘 MCP 分离。** 工具目录、服务标识、凭据、网络策略分别配置。共享 schema、错误格式及已有领域服务。研究分 `research:read`、`research:run`（下载/提交/取消）与 `research:edit`（显式允许的编辑/构建）。本机保留现有默认体验，远程和团队部署默认 `research:read`，按项目、数据目录、任务所有权与算力配额授权。构建和策略运行使用无实盘密钥的研究工作进程。实盘默认只读，由节点、账户和工具白名单限制；`operate` 对应暂停新入场或关闭明确订单，恢复入场单独授权。`trade` 对应入场、批量平仓和参数变更等高风险动作，默认关闭。现有 `read/operate/trade` 作为迁移上限，目标按动作细分。依据是现有混合研究权限、单节点账户校验和分级注册。`web/dev/mcp_runtime.go`、`web/dev/mcp_tools.go`、`web/live/mcp_auth.go`、`web/live/mcp_writes.go`。

| 进程形态 | 安全与故障域 | 部署与性能 |
| --- | --- | --- |
| 嵌入 `banbot web` / 机器人 | 复用本地服务和身份，实现短。HTTP 解析、工具查询和 LLM 调用与宿主共享可用性、内存、CPU 及可能的锁和数据连接。单独监听端口只隔离入口。 | 部署简单。研究本机继续支持。实盘本机只读作为兼容模式，限制并发和结果体积。现状见 `web/dev/mcp_runtime.go`、`web/live/main.go`、`web/live/mcp_tools.go`。 |
| 独立 `banbot mcp gateway`（拟） | 单独运行和重启，按用途分两个实例或安全域。以受限节点凭据连接固定白名单节点，先只读。节点仍校验账户与动作。网关失效时操作入口不可用，机器人与回测可继续运行。 | 多一层部署、凭据轮换、版本和网络维护。缓存和限流可卸载部分请求，节点查询、共享磁盘或数据库仍可能竞争。多节点或远程场景推荐此形态。可复用 `web/live/service_reads.go`、`entry/runtime_web.go` 的服务边界。 |

```text
Research clients / dev assistant        Live clients / dashboard assistant
              |                                         |
      stdio or Streamable HTTP                 private HTTPS / OAuth
              |                                         |
      [Research MCP service]                  [Live MCP gateway]
              |                                |       |        |
      [Research APIs / jobs]             snapshots   audit   approval UI
              |                                |                |
      [Isolated workers + artifacts]           +-------+--------+
                                                       |
                                          scoped management requests
                                                       |
                                           [Robot A] ... [Robot N]
                                                       |
                                       existing order manager / Hub owner
```

本地无网关时，浏览器继续走各自的服务注册表。远程 live 网关走私有管理接口或同机受保护 IPC。节点只接受最小权限凭据并重查原始主体和账户，网关上游用户令牌不用作节点凭据。按节点隔离超时、并发、分页与缓存，并返回更新时间、节点及来源。网关不持交易所密钥，不访问交易所接口，所有交易沿用 banexg、订单管理器和 Hub 现有授权。`web/live/auth.go`、`biz/remote_command.go`、`execution/hub_rpc.go`、[MCP HTTP 授权][mcp-auth]。

**性能是发布门禁。** MCP、模型、序列化、网络、审计刷盘、通知或等锁都不进入逐 bar/tick、撮合、订单和回测热循环。读已有快照/产物，限制数据库池、队列、CPU、内存与 I/O，压力超限先停 Agent 工作。当前代码的审计是有界异步批写。已有 [性能报告](perf-baseline-report.md) 对其测试候选仍记录配置审计的远程命令超过 5% 门禁，约 0.000513 ms 到 2.746 ms/op。该口径是远程命令，报告未证明生产热路径或当前网关达标。对最终实现分别测 Agent 关闭、空闲、饱和、断连 4 组，覆盖时序/因子回测、实盘嵌入/Hub dry_run、查询和审计压力。热路径禁新增分配、同步调用与可测退化，按仓库 5% 门禁判失败，噪声过大或 0–5% 的疑似退化复测或做 profile 定位，不能用门槛豁免可重复退化。对照墙钟、CPU、RSS、分配、实盘 p95/p99 和确定性产物，未通过时收紧隔离或保持功能关闭。`scripts/perf/README.md`、`biz/remote_audit.go`、[确定性验证](result-core-determinism.md)。

### 写操作上线条件

- **服务端人工确认。** 以现有浏览器确认入口为起点，外部客户端请求预览后收到可打开的批准地址/编号。模型拿不到执行凭证。确认绑定短有效期、独立人工身份、节点、账户、动作、规范化参数、幂等键和影响摘要。状态或金额越过预览范围时重新批准。节点验证批准证明、执行权限与当前风控后再派发。对直接 `confirm: true`、跨账户/节点、改参、过期和重放做拒绝测试。`web/agent/confirm.go`、`web/agent/http.go`、`web/live/mcp_writes.go`。
- **限额、白名单和回执。** 只读默认，交易权限主动开启。按主体、账户、品种、策略、动作约束，设置单笔/累计名义额、调用频率及并发上限。高风险动作单独审批，提供撤销授权与紧急封禁。使用持久操作 ID 关联申请、确认、派发和结果。执行未知时先按 ID 查 OMS/Hub 与仓位，已知部分失败返回计数和具体目标，禁止自动扩大范围。持久去重需验证节点重启、超时、重复提交和多网关情形。`biz/remote_command*.go`、`web/live/ops_api.go`、`execution/hub_rpc.go`。
- **审计与密钥。** 网关保留脱敏的认证主体、客户端、目标、权限决策、预览摘要、审批、请求 ID、幂等键、拒绝与执行结果。只读审计采用有界记录和保留策略。高风险写的审批记录持久化失败时拒绝执行，落盘安排在控制面。交易所凭据仅在既有账户所有者进程，模型与客户端均拿不到。网关的节点凭据和模型密钥从密钥存储注入，禁止进入工具输出、源码、日志和安装配置。`biz/remote_audit.go`、`web/live/mcp_tools.go`、`web/agent/privacy.go`、`llm/manager.go`。
- **提示注入。** 源码、日志、报告、市场文本与检索结果标成非可信数据。模型输出经过结构化验证，再由动作白名单、权限和审批服务决定能否执行。工具输出或 skills 不能修改策略权限、触发外联或自动确认。进程网络限制与敏感字段投影同时启用。验证恶意日志、文件与知识文本不能提升权限、批准命令或外发敏感内容。`web/mcp/registry.go`、`web/agent/{confirm,privacy}.go`、[MCP 安全模型][mcp-spec]。

## 4. 传输、分发与其它接入

### MCP 分发

| 优先级 | 形态与建议 | 依据 |
| --- | --- | --- |
| P0 | **stdio / 单二进制。** 保留 `banbot mcp`，使用已编入策略的可执行文件。`banbot mcp install --client codex` 等拟议命令先打印或 `--dry-run` 检视，可选写入、备份和卸载。只管理自身 entry，保留用户其它配置。诊断检查策略二进制、数据路径、协议与工具权限。 | `entry/mcp.go`、[现有接入指南](../../bandoc/zh-CN/advanced/mcp.md)、[Codex MCP][codex-mcp]、[Cursor MCP][cursor-mcp] |
| P0/P1 | **Streamable HTTP。** 本地继续 `banbot web --mcp`。长期任务建议由独立于客户端生命周期的研究服务承接。远程走独立网关与 HTTPS，交互用 OAuth 授权，校验 audience、scope、过期及撤销。受管自动化使用短时、窄权限服务令牌。回环 Basic Auth 和 live JWT 属于已有本地机制。 | `web/mcp/{transport,stateless}.go`、[MCP 授权][mcp-auth]、[QuantConnect 远程接入][qc-remote] |
| P1 | **Docker。** 单独的非 root 网关镜像和部署示例，挂载范围最小化。研究 worker 分开打包或部署。网关镜像无需交易凭据或宿主 Docker socket。 | `docker/Dockerfile`、`docker/bot.yml`、[Registry 包类型][mcp-packages] |
| P1/P2 | **Claude 与 Registry。** 先发布 Claude Code 插件（`.mcp.json` + `skills/*/SKILL.md`）与独立 skills 包。可下载的 Claude Desktop `.mcpb` 再按平台打包本地 stdio，配置选择兼容策略二进制和研究目录。安装与版本检查稳定后，向 MCP Registry 发布研究端条目，优先使用校验过的 OCI 或 `.mcpb` 产物。实盘入口留在私有部署。 | [Claude Code 插件][claude-plugin]、[Claude Desktop MCPB][claude-mcpb]、[Registry 发布][mcp-registry]、[支持包类型][mcp-packages] |

现有 stdio 可直接使用以下片段。替换为策略项目编译出的绝对二进制路径与研究数据目录。`install` 是拟议命令。片段语法依据见 [Codex][codex-mcp]、[Cursor][cursor-mcp] 与 [Banbot 接入指南](../../bandoc/zh-CN/advanced/mcp.md)。

```toml
# ~/.codex/config.toml
[mcp_servers.banbot-research]
command = "/path/to/strategy/banbot"
args = ["mcp", "--datadir", "/path/to/research-data"]
```

```json
{
  "mcpServers": {
    "banbot-research": {
      "command": "/path/to/strategy/banbot",
      "args": ["mcp", "--datadir", "/path/to/research-data"]
    }
  }
}
```

Cursor 使用 `.cursor/mcp.json`。本机 Web 已启动且无需认证时，可将该项 `command/args` 改为 `url: "http://127.0.0.1:8001/api/mcp"`，Codex TOML 同样支持 `url`。启用认证时使用客户端支持的安全凭据来源。`web/dev/mcp_runtime.go`、[Codex][codex-mcp]、[Cursor][cursor-mcp]。

### MCP 以外及协议扩展

| 优先级 | 建议 | 依据 |
| --- | --- | --- |
| P0 | **Skills、`AGENTS.md` 与策略脚手架。** 从 `kb/skills/` 维护版本化工作流，项目初始化可选生成 `AGENTS.md`、只读 MCP 配置示例和验证命令。指导 Agent 报任务 ID、样本范围、成本、数据缺口与权限边界。 | `kb/skills/`、`web/dev/strat.go`、[项目初始化](../../bandoc/zh-CN/guide/init_project.md)、[Nautilus AGENTS][nt-agents]、[VBT skills][vbt-home] |
| P0/P1 | **CLI `--json` 与 OpenAPI。** 为新增的重点查询和预检提供显式 `--json`，统一 schema、退出码、stdout JSON 与 stderr 诊断，兼容已输出 JSON 的 `series list` 与 `compare-backtests`。为网关和后续 SDK 发布小范围 OpenAPI 与版本约定，工具继续按白名单发布。 | `entry/{series,backtest_compare}.go`、`web/dev/service_*.go`、[Alpaca V2][alpaca-v2] |
| P1 | **任务进度、resources 和 prompts。** 先稳定提交/状态/取消契约，返回阶段、进度、更新时间、重试建议、终态与产物链接，同一任务 ID 跨连接可查。再按客户端能力试点 Streamable HTTP 的 progress 通知，轮询仍是恢复依据。用 `resources` 发布版本化知识、配置 schema 和受权限控制的报告 URI，`prompts` 提供回测复盘、优化复核与只读巡检，保留原工具作为兼容入口。原生任务/skills 扩展的 SDK 与客户端覆盖待核实。 | `web/dev/{common,mcp_tools,mcp_research_tasks}.go`、`web/mcp/registry.go`、[MCP 规范][mcp-spec]、[progress][mcp-progress] |
| P1/P2 | **SDK/Notebook、Webhook 与事件订阅。** 先提供薄 Python 客户端与一个 Notebook，复用研究 OpenAPI 拉取产物，保留自定义时序字段和 NULL。有人需要跨进程接收终态时，增加从控制面发出的签名 webhook 或可恢复订阅，按事件 ID 去重、限流与回放，消费者掉队后用快照恢复。复用已有 WS 主题与 `rpc` 通知经验。 | `web/base/service_series.go`、`web/{dev/websocket,live/events_ws}.go`、`rpc/{notify,webhook}.go`、[VBT 工作流][vbt-cli] |
| P1/P2 | **内置助手与定时巡检。** 保留现有界面，用版本化知识与权限一致的诊断结果链接回 UI。定时巡检放在独立只读进程，先用结构化规则检测数据缺口、停滞和对账异常，模型只负责摘要。告警带节点、账户与快照时间。禁止自动执行实盘动作。 | `web/agent/`、`web/ui/src/lib/agent/`、`web/live/{status_api,lifecycle}.go`、`rpc/notify.go` |
| 暂缓 | **A2A。** 等跨组织或跨 Agent 平台确有任务委托和回执互操作需求，再评估作为外层适配。当前单 Agent 工作流由任务 API、MCP 与事件契约承接。 | `web/dev/mcp_research_tasks.go`、[A2A 规范][a2a] |

## 5. 分阶段交付与任务优先级

阶段一交付本机研究接入、结构化契约与缺失的只读观测。阶段二部署私有多节点只读网关，实测资源隔离和客户端互通。阶段三先在 paper/dry_run 验证受控写，性能和操作安全全部通过后才按节点与账户逐项启用。下表的“核心”指是否触及 `biz`、`execution` 或策略/回测运行时。

| 优先级 / 阶段 | 目标 | 预计范围 | 核心 / 规模 | 验收标准 |
| --- | --- | --- | --- | --- |
| P0 / 一 | 研究权限、错误和接入契约 | `web/mcp/`、`web/dev/mcp_*.go`、`config/types.go`、`doc/project/08_entry_opt_web_rpc.md` | 否 / M | 现有本机配置可用。远程只读无法提交、取消或编辑。带键重试返回同任务，异参、未找到、进行中、限流都有独立机器可读语义。 |
| P0 / 一 | 配置生成、skills 和快速启动 | `entry/mcp.go`、`kb/skills/`、`web/dev/strat.go`、`bandoc/*/advanced/mcp.md`、`scripts/mcp-smoke/` | 否 / M | 安装预览可审阅，重复安装与卸载保留其它设置。Claude Code、Codex、Cursor 的本机接入通过 `tools/list` 与研究提交/轮询/取消冒烟，配置无密钥。 |
| P0 / 一 | 优先补齐只读核心观测和回测产物 | `web/dev/{mcp_tools,bt_ext,order_lifecycle_report}.go`、`web/live/{mcp_tools,factor_api,lifecycle,order_lifecycle}.go` | 否，复用读服务 / M | 同任务或账户的信号、订单事件链、因子状态、停机进度和确定性结果与 HTTP 对齐，可正确表达未提供和旧数据缺失，账户越权拒绝，分页有界。 |
| P0 / 一至三 | 性能与恢复门禁 | `scripts/perf/`、`scripts/mcp-smoke/`、`doc/ui-research/perf-baseline-report.md` | 否，测核心 / M | 四种 Agent 工作状态的重复对照达到 §3 门禁。网关宕机、慢消费者和磁盘压力下实盘与回测正常，关键产物按现有确定性口径比对。 |
| P1 / 二 | 独立只读网关与账户级授权 | 拟新增 `web/mcp/gateway/`，`entry/mcp.go`、`web/live/{mcp_auth,service_reads}.go`、`docker/` | 否 / L | 两节点可切换并独立降级。过期令牌、错误 audience、跨账户请求被拒。网关重启不停止节点或任务。并发、超时、读缓存与配额可观察。 |
| P1 / 二 | 长任务、机器可读接口及知识资源 | `web/dev/{service_mcp_tasks,mcp_research_tasks,websocket}.go`、`web/mcp/`、`entry/{series,backtest_compare}.go`、`kb/`、`bandoc/` | 否 / L | 断线或客户端重启可用相同 ID 查终态。轮询客户端、支持 progress 的客户端和 CLI JSON 都有冒烟。资源 URI 越权拒绝，旧 tools 仍可用。OpenAPI 能支撑薄 Notebook 客户端。 |
| P1 / 二 | 打包计划和只读助手接入 | `docker/`、拟新增 `packaging/mcp/`、`web/agent/`、`web/ui/src/lib/agent/`、`bandoc/` | 否 / M | 镜像与 Claude 插件从干净环境完成安装。助手及巡检默认只读，外发策略有模板测试，告警可回跳来源节点。 |
| P1 / 三 | 人工审批、命令恢复与审计 | `web/agent/confirm.go`、`web/live/{mcp_auth,mcp_writes}.go`、`biz/remote_command*.go`、`biz/remote_audit.go`、必要时 `execution/` | 是，限命令入口 / L | paper/dry_run 覆盖伪造、改参、过期、越权、额度、挂起和部分失败。审计可追溯，网关/节点重启或回包超时不造成重复执行。性能门禁通过后逐动作开启。 |
| P2 / 三 | 按使用量补分发与事件订阅 | 拟新增 `packaging/mcp/`、`web/mcp/gateway/`、`rpc/`、`bandoc/` | 否 / M | `.mcpb` 校验和、兼容平台和升级可复验。Registry 只发布研究接入。签名事件支持重试与去重，连断后能恢复终态。 |

实施时按 `AGENTS.md` 与 [模块索引](../project/README.md) 同步对应 `doc/project/` 文档。待核实事项包括生产负载性能、现有节点凭据到 OAuth 的迁移方式、目标客户端的授权/进度兼容矩阵和跨重启去重。现有 smoke 为研究任务路径证据，live 写入上线依赖阶段三验收。`scripts/mcp-smoke/README.md`、[综合复核](result-wp20-review.md)。

[qc-remote]: https://www.quantconnect.com/announcements/21675/remote-mcp-for-quantconnect/
[qc-repo]: https://github.com/QuantConnect/mcp-server
[qc-tools]: https://www.quantconnect.com/docs/v2/ai-assistance/mcp-server/key-concepts
[qc-mia]: https://www.quantconnect.com/announcements/15995/ask-mia-interactive-ai-llm/
[qc-mia2]: https://www.quantconnect.com/announcements/19846/your-ai-quant-developer/
[qc-cli]: https://www.quantconnect.com/lean/15565/lean-cli-for-streamlining-cloud-and-local-workflows/
[qc-api]: https://www.quantconnect.com/docs/v2/cloud-platform/api-reference/authentication
[qc-openapi]: https://raw.githubusercontent.com/QuantConnect/Documentation/refs/heads/master/QuantConnect-Platform-2.0.0.yaml
[nt-agents]: https://github.com/nautechsystems/nautilus_trader/blob/develop/AGENTS.md
[nt-claude]: https://github.com/nautechsystems/nautilus_trader/blob/develop/CLAUDE.md
[nt-policy]: https://github.com/nautechsystems/nautilus_trader/blob/develop/AI_POLICY.md
[nt-sdk]: https://github.com/nautechsystems/nautilus_agents
[nt-mcp]: https://pro.nautilustrader.io/docs/mcp
[vbt-chat]: https://vectorbt.pro/features/ai/ai-research-assistant/
[vbt-kb]: https://vectorbt.pro/features/ai/knowledge-search/
[vbt-mcp]: https://vectorbt.pro/features/ai/mcp-server/
[vbt-home]: https://vectorbt.pro/
[vbt-cli]: https://vectorbt.pro/features/tooling/workflow-automation/
[hk-release]: https://github.com/fasiondog/hikyuu/releases/tag/2.8.3
[hk-agents]: https://github.com/fasiondog/hikyuu/blob/master/AGENTS.md
[hk-overview]: https://hikyuu.readthedocs.io/zh-cn/latest/overview.html
[alpaca-launch]: https://alpaca.markets/blog/introducing-official-mcp-server-enabling-multi-market-trading-with-ai-interfaces/
[alpaca-v2]: https://alpaca.markets/blog/alpaca-launches-mcp-server-v2/
[alpaca-doc]: https://docs.alpaca.markets/us/docs/trading-api-mcp
[cb-launch]: https://www.coinbase.com/blog/coinbase-for-agents
[cb-change]: https://docs.cdp.coinbase.com/get-started/changelog
[cb-doc]: https://docs.cdp.coinbase.com/ai-agents/coinbase-for-agents/coinbase-mcp
[ft-mcp]: https://github.com/kukapay/freqtrade-mcp
[ft-api]: https://www.freqtrade.io/en/stable/rest-api/
[mcp-spec]: https://modelcontextprotocol.io/specification/2026-07-28
[mcp-auth]: https://modelcontextprotocol.io/specification/2025-11-25/basic/authorization
[mcp-progress]: https://modelcontextprotocol.io/specification/2025-11-25/basic/utilities/progress
[mcp-packages]: https://modelcontextprotocol.io/registry/package-types
[mcp-registry]: https://modelcontextprotocol.io/registry/quickstart
[codex-mcp]: https://developers.openai.com/codex/mcp/
[cursor-mcp]: https://cursor.com/docs/mcp
[claude-plugin]: https://code.claude.com/docs/en/plugins/manifest-reference
[claude-mcpb]: https://claude.com/docs/connectors/building/mcpb
[a2a]: https://a2a-protocol.org/latest/specification/
