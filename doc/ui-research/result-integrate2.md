# 第二轮 UI 与 Agent 集成

`codex/integrate2` 从 `main` 的 `002cc8a` 起步。15 个任务分支均已合入，每次合并后运行了 `go build ./...` 和涉及包或页面的定向测试；运行记录见本机 `/private/tmp/banbot-integrate2.BMTZz5`。Git 历史保留任务分支提交和英文合并提交。

## 合并清单

| 任务 | 分支提交 | 合并提交 | 冲突及接线 |
| --- | --- | --- | --- |
| A1 MCP 契约 | `ebd1e7d` | `0db771e` | 保留研究与实盘工具目录、权限及资源契约。 |
| A5 CLI JSON 与 OpenAPI | `581fa5e` | `577dbba` | 合并项目文档入口，保留查询命令及两端 OpenAPI。 |
| A2 客户端安装 | `8c3e3cc` | `c77b94d` | 并入 MCP 客户端安装、配置、诊断及脚手架文档。 |
| A3 网关 | `226aba0` | `ece25b8` | 同一 MCP 命令组注册 stdio、安装、配置、诊断、网关，保留各自文档。 |
| A4 人工审批 | `2e23a26` | `3be10b2` | 合并两种实盘 MCP 配置，保留只读诊断，保留待审申请和状态回查。 |
| A6 巡检 | `2b9889d` | `71b3bbe` | 合并审批、巡检仪表盘入口、导航测试及双语词条。 |
| U2 任务中心 | `c8dd431` | `4b412a2` | 下载沿用统一维护任务登记、取消和跨连接查询。 |
| U1 首次配置 | `ca4859a` | `6e90bd4` | 保留首次检查和配置路由、常规开发路由及双语词条。 |
| U3 部署向导 | `fa224f9` | `f67d55b` | 在开发端装配部署 API、进程管理和首次检查。 |
| U4 数据高级页 | `5f4a5da` | `eccb606` | 合并前端请求方法与双语词条，附加时序下载共用任务中心。 |
| U5 因子工作台 | `d571518` | `121c96f` | 保留优化试验交接、因子工作台入口，统一开发 Basic Auth 身份键。 |
| U9 报告下钻 | `d894925` | `e4d17fe` | 报告保留已有诊断及新增叠图、统计、导出。 |
| U6 运行诊断 | `96afb2f` | `8d1fe12` | 合并仪表盘诊断与设置、导航及双语词条。 |
| U8 Agent 设置 | `d15613e` | `2958503` | 同时装配 Agent 设置及已注册的开发端和仪表盘服务，合并双语文档。 |
| U7 命令面板 | `65208b0` | `95184e1` | 保留订单和任务诊断跳转、命令面板、导航和双语文档。 |

`web/live/biz.go` 保留审批和诊断相关装配。`go.mod` 保留各分支所需依赖，通过最终 Go 构建和测试校验。

## 一致性收尾

- 开发端按开始、策略与研究、数据、运行与部署、任务、设置与帮助组织。桌面和窄屏共用菜单条目。仪表盘将总览、策略任务、订单、执行和风控放在前面，附加因子、审批、巡检、审计、日志、设置和 Agent。命令面板覆盖新增页面及工作流入口。
- 任务中心和时序回测报告携带来源标识打开模拟部署向导。部署校验当前编译策略及模拟账户。Agent 设置和 `banbot mcp config` 通过同一个配置生成器输出客户端片段。
- 研究 MCP 提供带分页的 `list_tasks`、单任务状态资源和模拟部署状态。实盘 MCP 提供已保存的巡检结果资源和工具，审批状态查询限定于当前申请人和账户。网关沿用共用错误码、重试字段和 `source.next_cursor`。新增只读项只在对应服务公开。
- 前端测试校验中英文词表键完全一致、唯一且值非空。项目手册和中英文用户文档已对齐当前启动、查询、权限和恢复行为。

## 性能门禁

基线为 `d3fda2b`，集成代码为 `90fe496`，Apple M6、Go 1.27.3。完整集成组按 `python3 scripts/perf/compare.py ../perf-base . --core-features --out <新目录> --runs 7` 串行采样，1 次预热和 7 对样本。单任务同样取 7 对样本，复测对已校验提交、探针和夹具的二进制重新采样。脚本以相对 MAD 5% 判断稳定性。单任务阈值为 5%，集成使用本轮要求的 10%。性能记录、各轮二进制、原始采样及配对 CPU/堆 profile 保留于 `/private/tmp/banbot-integrate2.BMTZz5`。

| 集成提交 | 最大可比增量 | 对比记录 |
| --- | ---: | --- |
| `f0e63a3` | +3.42%，无订阅模拟盘 ns/bar | `perf-integrated` |
| `98e5a1f` | +5.45%，配置化因子回放 RSS | `perf-integrated-final` |
| `90fe496` 首测 | +11.06%，配置化因子回放 RSS | `perf-integrated-delivery` |
| `90fe496` 复测 | +7.45%，订阅模拟盘 ns/bar | `perf-integrated-repeat` |

最终代码的复测全部可比中位数在 10% 内。首测超出 10%，全量组仍有相对 MAD 高于 5% 的样本，稳定性验收未完成。每轮默认时序、配置化因子、普通因子、纸面实盘及四种记录器组合的核心文件均逐字节一致。最终代码两轮各有 280 项字节一致检查和 64 项旁路产物检查通过。下表使用最终代码复测中位数。

| 负载 | 指标 | 基线中位数（MAD） | 集成中位数（MAD） | 变化 |
| --- | --- | ---: | ---: | ---: |
| LiveNoSubscriber | B/bar | 652292（0.10%） | 652751（0.09%） | +0.07% |
| LiveNoSubscriber | allocs/bar | 7556.19（0.11%） | 7558.62（0.17%） | +0.03% |
| LiveNoSubscriber | ns/bar | 4.53078e+07（3.76%） | 4.58652e+07（3.82%） | +1.23% |
| LiveSubscribed vs LiveNoSubscriber | B/bar | 652292（0.10%） | 668448（0.91%） | +2.48% |
| LiveSubscribed vs LiveNoSubscriber | allocs/bar | 7556.19（0.11%） | 7764.5（0.83%） | +2.76% |
| LiveSubscribed vs LiveNoSubscriber | ns/bar | 4.53078e+07（3.76%） | 4.86853e+07（4.23%） | +7.45% |
| RemoteConfigured | B/op | 1336（0.00%） | 75（0.00%） | -94.39% |
| RemoteConfigured | allocs/op | 4（0.00%） | 3（0.00%） | -25.00% |
| RemoteConfigured | ns/op | 401.6（3.24%） | 131.9（2.27%） | -67.16% |
| RemoteDispatch | B/op | 1336（0.00%） | 72（0.00%） | -94.61% |
| RemoteDispatch | allocs/op | 4（0.00%） | 2（0.00%） | -50.00% |
| RemoteDispatch | ns/op | 411.5（5.01%） | 111.6（1.88%） | -72.88% |
| factor | allocations | 528981（0.00%） | 528956（0.01%） | -0.00% |
| factor | peak_rss_bytes | 4.19922e+07（0.78%） | 4.20086e+07（0.51%） | +0.04% |
| factor | user_ms | 48.341（1.85%） | 48.43（2.35%） | +0.18% |
| factor | wall_ms | 92.6482（18.18%） | 91.027（19.36%） | -1.75% |
| factor_configured | allocations | 1.32086e+06（0.00%） | 1.32086e+06（0.00%） | +0.00% |
| factor_configured | peak_rss_bytes | 1.10182e+08（1.75%） | 1.17309e+08（2.97%） | +6.47% |
| factor_configured | user_ms | 187.254（11.59%） | 191.749（12.31%） | +2.40% |
| factor_configured | wall_ms | 240.756（12.53%） | 240.846（12.08%） | +0.04% |
| timeseries | allocations | 3.43065e+06（0.00%） | 2.7681e+06（0.00%） | -19.31% |
| timeseries | peak_rss_bytes | 8.30833e+07（1.56%） | 8.12155e+07（1.51%） | -2.25% |
| timeseries | user_ms | 252.115（7.05%） | 224.823（2.32%） | -10.83% |
| timeseries | wall_ms | 268.514（8.15%） | 236.576（3.18%） | -11.89% |
| timeseries_both | allocations | 3.43353e+06（0.00%） | 2.77393e+06（0.00%） | -19.21% |
| timeseries_both | peak_rss_bytes | 8.64092e+07（0.83%） | 8.92273e+07（1.27%） | +3.26% |
| timeseries_both | user_ms | 241.296（3.31%） | 229.408（2.15%） | -4.93% |
| timeseries_both | wall_ms | 254.896（2.33%） | 241.969（2.20%） | -5.07% |
| timeseries_order_diagnostics | allocations | 3.43353e+06（0.00%） | 2.77102e+06（0.00%） | -19.30% |
| timeseries_order_diagnostics | peak_rss_bytes | 8.70646e+07（0.53%） | 8.93256e+07（1.19%） | +2.60% |
| timeseries_order_diagnostics | user_ms | 245.161（4.96%） | 222.761（2.19%） | -9.14% |
| timeseries_order_diagnostics | wall_ms | 260.733（6.37%） | 233.336（1.91%） | -10.51% |
| timeseries_recorders_off | allocations | 3.43353e+06（0.00%） | 2.77099e+06（0.00%） | -19.30% |
| timeseries_recorders_off | peak_rss_bytes | 8.68188e+07（1.51%） | 8.8703e+07（2.29%） | +2.17% |
| timeseries_recorders_off | user_ms | 245.338（3.76%） | 232.654（7.52%） | -5.17% |
| timeseries_recorders_off | wall_ms | 315.989（21.10%） | 298.601（23.04%） | -5.50% |
| timeseries_signals | allocations | 3.43353e+06（0.00%） | 2.7739e+06（0.00%） | -19.21% |
| timeseries_signals | peak_rss_bytes | 8.6655e+07（0.36%） | 8.82278e+07（1.80%） | +1.82% |
| timeseries_signals | user_ms | 242.684（3.69%） | 229.02（1.98%） | -5.63% |
| timeseries_signals | wall_ms | 254.403（4.09%） | 247.365（3.14%） | -2.77% |

| 任务 | 首测最大变化 | 复测最大变化 |
| --- | --- | --- |
| `main` | `fail` +8.58%，LiveNoSubscriber ns/bar | `fail` +6.32%，LiveNoSubscriber ns/bar |
| `a1-mcp-contract` | `fail` +10.14%，LiveSubscribed ns/bar | `fail` +8.29%，factor wall_ms |
| `a5-cli-json-openapi` | `pass` +4.45%，LiveNoSubscriber ns/bar | — |
| `a2-mcp-install` | 中断 | `fail` +7.85%，factor user_ms |
| `a3-mcp-gateway` | `fail` +5.06%，factor user_ms | `unstable` +4.74%，factor wall_ms |
| `a4-live-approval` | `pass` +3.83%，LiveNoSubscriber ns/bar | — |
| `a6-inspector` | `fail` +8.47%，factor wall_ms | `fail` +7.79%，LiveSubscribed ns/bar |
| `u2-task-center` | `fail` +5.81%，LiveSubscribed ns/bar | `fail` +20.92%，factor wall_ms |
| `u1-onboarding` | `unstable` +0.79%，timeseries peak_rss_bytes | `unstable` +2.76%，LiveSubscribed allocs/bar |
| `u3-deploy-wizard` | `pass` +2.84%，factor wall_ms | — |
| `u4-data-advanced` | `fail` +6.44%，LiveSubscribed ns/bar | 中断 |
| `u5-factor-workbench` | `pass` +2.27%，factor user_ms | — |
| `u9-report-drilldown` | `fail` +7.23%，LiveSubscribed ns/bar | `unstable` +1.31%，LiveSubscribed ns/bar |
| `u6-run-diagnostics` | `unstable` +3.96%，LiveNoSubscriber ns/bar | `fail` +5.37%，factor wall_ms |
| `u8-agent-settings` | `pass` +3.96%，LiveSubscribed ns/bar | — |
| `u7-search-palette` | `unstable` +3.57%，LiveSubscribed ns/bar | `fail` +5.87%，LiveNoSubscriber ns/bar |

`main` 行使用集成起点 `002cc8a` 作对照。A5、A4、U3、U5、U8 共五项稳定通过 5% 门禁。所有已产出的超限比较均保留配对 CPU 和堆 profile。

保留二进制的 RSS 加测采用轮换顺序，另做 1 次预热后取 24 次结果。单位为字节。

| 负载 | `d3fda2b` 中位数（MAD） | `002cc8a` 中位数（MAD） | `90fe496` 中位数（MAD） | 集成相对基线 |
| --- | ---: | ---: | ---: | ---: |
| 配置化因子回放 | 111738880（3.35%） | 114876416（3.37%） | 111116288（2.37%） | -0.56% |
| 订单诊断时序回放 | 86401024（1.96%） | — | 87433216（2.15%） | +1.19% |

配置化因子回放的 pprof 存活堆主要来自两侧相同的 `VersionStore.Export` 16 MiB 缓冲区，录得总量约 17–18 MiB。复用同一批二进制加测时，集成 RSS 比集成前 `002cc8a` 低 3.27%。RSS 包含 Go 存活堆以外的进程驻留页，堆 profile 不能精确分解全部 RSS。实盘 bar profile 的累计热点为既有 `HubOrderMgr.poll`、`saveLocked` 及文件系统调用。短因子回放的 CPU profile 集中在归档/JSON 写入和运行时内存管理。未定位到由本轮功能引入的可复现热路径回归。本轮未据此调整核心交易或回放实现。

从 `002cc8a` 到集成提交，`live/`、`runtime/`、`execution/`、`strat/`、`data/`、`opt/` 和 `factor/` 无改动。`biz/` 变更均在远程命令入口、人工审批复核或其测试；常规 bar/tick、策略订单、撮合和回测循环不调用这些检查。MCP、网关和任务中心在独立 HTTP/stdio 调用上执行，巡检在独立进程采集快照，部署进程管理仅在请求及子进程生命周期执行。

## 全量与浏览器验收

- `go build ./...`、`go vet ./...` 和 `TMPDIR=/private/tmp go test -p 2 ./...` 通过。包括完整运行 `runtime` 包（167.587 秒），末次在仅改开发端部署配置后复用缓存。日志为 `delivery-*.log` 和 `feed-final-*.log`。
- 前端 `npm run build` 与 `npm run check` 通过。类型检查 0 错误、14 条既有告警。124 项 Node 测试通过，另有 5 项时区断言使用与 Vite 一致的 `klinecharts` ESM 入口打包运行，通过。导航测试覆盖两端路由唯一性、命令面板和双语词表。
- `scripts/mcp-smoke --clients --bin <Banbot>` 的 7 项均通过，覆盖三种客户端配置的只读和研究权限，以及 doctor 和 fixture 策略。真实行情 HTTP 回放模式未在此项运行。
- `agent-browser` 在生产构建上以 390 × 844 独立会话完成 20 个检查。中英文均覆盖首次检查、配置表单、任务取消、部署流程、数据系列及派生/审计页、因子草稿与校验、报告下钻及导出控件、命令面板、Agent 设置、审批状态、巡检和执行诊断跳转。模拟仪表盘及外部模型用本地隔离 API 夹具。实际开发二进制另验证双语首次检查及 12 个配置输入。
- 使用只提供离线公开行情的交易所夹具及隔离 TimescaleDB，另验证中英文 390 px 向导通过真实配置预检、启动真实 Banbot `dry_run` 子进程、显示运行状态及仪表盘入口、发送停止并持久化生命周期。Hub 使用本地纸面账本及报价。开发端、Hub、数据库、受管机器人和浏览器会话均已结束。

浏览器页面综合点测见 `delivery-browser.log`（夹具目录 `/private/tmp/banbot-integrate2-smoke.2W5Fw1/run-TCNd3Y`）。真实部署见 `dry-run-final-{en-US,zh-CN}.log`，对应隔离目录 `/private/tmp/bdr.S5cch2`、`/private/tmp/bdr.bwMYwE`。离线构建仅用 Go overlay 替换公开行情来源和 Hub 的初始行情/账户种子。部署 API、进程管理及机器人的启动和停机走集成代码。两次运行均显示 `stopped` 并持久化 `stopped=ok`，退出码均为 1。验证覆盖启动和停机，未用该夹具模拟实际成交。

## 安全复核

| 边界 | 核对结果 |
| --- | --- |
| 开发端身份与同源 | 开发 MCP 部署状态限定已鉴权回环访问。开发写入和取消检查请求来源，取消要求 JSON。任务及产物按开发身份校验。 |
| 文件与子进程 | 部署只启动当前二进制及固定 `trade` 参数，依据服务端生成的配置验证路径、账户、端口和进程租约。私有部署目录拒绝通过开发文件接口读取或修改，子进程仅继承允许的环境变量。任务下载使用受约束的产物定位。数据审计和研究快照受根目录、常规文件及大小检查保护。MCP 安装要求显式 `--apply`，保护客户端配置路径并原子写入。 |
| 凭据 | 部署预览和日志按投影展示。回测草稿传输服务端凭据引用，提交时按原配置位置解析。客户端片段使用凭据占位符。 |
| 人工审批 | MCP 和浏览器助手只能申请与查询；`confirm:true` 返回 `forbidden`。仪表盘审批单独校验身份和账户。命令在实际派发、入队或交给订单管理器前重查审批状态、到期与紧急禁用。 |
| 只读网关 | 网关和节点分别验证凭据、主体、账户和工具白名单，缓存按令牌摘要、主体、账户与查询隔离。节点额外验证执行账本绑定，且与网关各自验证 31 天绩效窗口。网关读请求不提供交易写工具。 |

## 未完成与风险

- 单任务 5% 门禁尚未整体通过。A2 首测与 U4 复测遇到纸面回放成交断言中断。其他超限和不稳定样本的首测、复测及 profile 见性能表。保留出现超限时的报告和原始样本。
- 集成复测可比项均低于 10%，同一代码的首测出现一项 11.06% 的 RSS 增长。RSS 定向加测未复现；全量稳定性仍待确认。
- 两次离线 `dry_run` 均进入停止状态，子进程退出码均为 1。正常退出码和实际成交仍需联调验证。
- U6 的通知测试投递仍未实现。设置页显示不可用状态。真实交易账户派发和远端 Hub/交易所联调留待独立验收。
- 审批派发复核覆盖本地命令入队和交给订单管理器的边界。已经由下游接管的订单仍按其既有生命周期处理。高交易量账户的绩效读取仍与时间窗内历史订单量相关。
