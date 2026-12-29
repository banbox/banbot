---
title: "使用 bot 命令"
---

在策略项目根目录执行 `go build -o bot`（Windows 使用 `go build -o bot.exe`），将已注册策略与 BanBot 编译为同一可执行文件。下文 `bot` 表示该文件；当前目录运行时使用 `./bot`。

```bash
bot --help
bot backtest --help
bot tool --help
bot --version
```

命令采用连字符，如 `bt-opt`、`collect-opt`。部分旧下划线命令仍作为兼容别名；新脚本使用本页规范名称和 `--flag` 双横线长参数。参数由各子命令声明，不能把一个子命令的参数直接用于另一个。

## 脚本查询

下列命令支持 `--json`。stdout 输出一个 JSON 对象，诊断信息走 stderr。成功返回 `{"version":1,"data":...}`，失败返回 `{"version":1,"error":{"code":"…","message":"…"}}`。退出码 `0` 表示成功，`1` 表示回测比较发现差异且仍有 `data`，`2` 表示参数、查询或输出失败。

| 命令 | 查询内容 |
| --- | --- |
| `bot version --json`、`bot tool doctor --json` | 编译进二进制的版本与 schema 级别、平台、目录状态 |
| `bot tool validate-config --no-default --config config.yml --json [--for backtest\|live\|config] [--skip-strategy-names]` | 配置静态预检（回测提交、`trade` 启动或仅配置规则），返回带稳定规则码和字段路径的问题列表 |
| `bot tool check-account --no-default --config config.yml --json [--account NAME] [--env prod\|test] [--type TYPE\|all] [--ledger-exists true\|false]` | 只读账户体检（凭据、权限、持仓/保证金模式、余额），按市场类型逐个报告（缺省为配置声明的类型），不下单、不取账户租约；退出码 0 全部通过、2 有失败 |
| `bot tool position-mode --no-default --config config.yml --json --account NAME --set oneway\|hedge [--env prod\|test]` | 显式切换交易所账户的持仓模式（停机后使用，机器人运行中以 `account_in_use` 失败；账户有持仓或挂单时交易所拒绝），切换后按 `position_mode` 设置重新判定 |
| `bot validate --spec formula.yml --json`、`bot explain --spec formula.yml --json` | 独立表达式编译 |
| `bot tool db-migrate --plan --json`（`--apply` 执行） | 一次启动会执行的 schema 步骤及其行数，不写入，见[数据库](./database.md#schema-protection) |
| `bot tool fin-rows` / `constituents` / `yield-curve --json` | 基本面行（`--as-of-ms` 防前视）、指数成分（按组与时刻）、收益率曲线的只读读取，见[CLI JSON 契约](./cli_json.md#行情与参考数据读取) |
| `bot tool bars --sid 42 --timeframe 1d --json` | 已存 K 线的只读读取（`--start-ms/--end-ms`、`--adjust`、`--fields`、`--cursor`）；`--unfinished` 读未完成 bar，`--coverage` 读覆盖与缺口，`--factors` 读复权因子 |
| `bot tool fx-rates --base USD --quote CNY --json` | 已存的日汇率；`--engine` 给出引擎在指定时刻换算所用的汇率及其来源，口径见[多市场配置](./multi_market.md) |
| `bot tool market-block --item item.json --json`、`bot tool suggest-values --sid 42 --market cn_future --json` | 由市场目录条目生成最小合法的 `markets.<标签>` 块（离线）；已存品种的一手名义、最小下单金额、下单金额、保证金与钱包建议值，标明为建议，输入缺失时给类型化原因而不是数字，见[多市场配置](./multi_market.md) |
| `bot factor-values --spec f.yml --sid 12 --from T --to T --json`、`bot screen --policy P --asof T --json` | 经运行自己的会话有界只读预览因子值；预览某时刻的选股漏斗，见 [CLI JSON 契约](./cli_json.md#因子会话查询) |
| `bot tool capabilities --json`、`bot tool venues --json` | 各规则 profile 声明的能力（`--coverage` 另读库内基本面、成分与汇率的覆盖）、交易所注册表的场所清单；不带 `--coverage` 时离线 |
| `bot tool expr-catalog --json`、`bot tool sdk-imports --json` | 表达式函数、K 线字段与基本面字段目录；策略项目的稳定 import 集合。均离线 |
| `bot tool instrument-names import --file names.csv --json` | 导入用户提供的品种显示名（`--dry-run` 只检查不写入）；幂等，有记录问题时整批不写（TimescaleDB 写入是单个事务；QuestDB 中途失败时重跑补齐，见[数据库](./database.md)） |
| `bot tool factor-analysis RUN_DIR --json` | 因子回测运行目录的单因子分析（IC 及其 HAC 显著性、分层净值回测、衰减与分组、因子收益），不连数据库，见[CLI JSON 契约](./cli_json.md#bot-tool-factor-analysis-json) |
| `bot tool factor-snapshot RUN_DIR --at TIME --json` | 一次因子决策的逐标的明细（因子值、分位、目标权重及变化）与评估摘要，见[CLI JSON 契约](./cli_json.md#bot-tool-factor-snapshot-json) |
| `bot tool list-strats --json`、`bot series list --json` | 注册的策略和时序数据源 |
| `bot tool symbols --market cn_stock --kind spot --q 600 --limit 50 --json` | 品种搜索：`--scope`（`--exchange`，匹配品种的 scope：上市股票/期货是上市交易所 MIC 如 `XSHG`，加密/场外是场所 ID，不是数据场所）、`--venue`（承载该品种的场所：scope 等于该场所或该场所有它的别名，如 A 股用 `--venue tushare`）、`--market`、`--asset`、`--kind`、`--q` 关键字（含中英文显示名），`--cursor` 翻页（取上一页的 `next`）；`--sid 42` 取单品种详情 |
| `bot tool market-snapshot --venue tushare --type spot --json` | 从品种主表导出 `venues.<场所>.market_snapshot` 文件并输出 `sha256`（默认写到 `@market_snapshot/<场所>_<type>.json`，`--out` 改路径）；缺事实的品种列在 `pending` |
| `bot tool markets --tables --json` | 配置的市场及其品种数、库内各 scope 的品种数，`--tables` 附带稳定的表与列清单 |
| `bot tool calendar --sid 42 --from 20260101 --to 20260131 --json` | 已存交易日历的覆盖与交易时段（不带 `--id/--sid` 时列出全部日历） |
| `bot tool ranges --sid 42 --timeframe 1d --json` | 已存数据覆盖汇总，`--segments` 列出逐段记录 |
| `bot tool sid export --out sids.json`、`bot tool sid verify --mapping sids.json --json` | 导出 `(scope, symbol) → sid` 并在另一个库里校验；有差异时退出码为 `1` |
| `bot kline ranges --sid 42 --json` | 已存覆盖区间和缺口，使用 `--offset` 和 `--limit` 翻页 |
| `bot tool task-status 123 --json` | 已持久化的开发任务状态 |
| `bot tool backtest-summary path/to/report --json` | 已有回测报告摘要 |
| `bot tool compare-backtests path/to/left path/to/right --json` | 确定性比较及首处差异 |

各输出的逐字段 schema、进度行与致命错误行（含退出码表）见 [CLI JSON 契约](./cli_json.md)。根级参数 `--error-format json` 对所有命令有效：失败时在 stderr 输出一行带稳定 `code` 的 JSON，并按错误类别返回退出码，见[致命错误行](./cli_json.md#致命错误行)。

`tool symbols/markets/calendar/ranges/sid`、`kline ranges` 和 `tool task-status` 可用 `--datadir` 指定数据目录。品种、日历和覆盖范围查询也可传入 `--no-default --config FILE`。这些目录查询只读：直连数据库，不启动 QuestDB、不迁移、不初始化交易所，`data` 带 `schema_version` 与 `backend`，字段、含义与排序的兼容承诺见[数据库](./database.md#只读目录与覆盖)。省略 `--json` 时，`series list`、`compare-backtests`、`validate` 和 `explain` 保留原有 JSON 格式。

## 配置与公共参数

配置型命令通常先读数据目录中的 `config.yml`、`config.local.yml`，再读重复的 `--config` 和内联 `--config-data`，最后应用显式 CLI 覆盖。`--datadir` 优先于环境变量 `BanDataDir`。默认文件不存在时跳过；`--no-default` 禁用默认文件。仅加载显式文件可不设数据目录，但实际存储和输出仍可能需要它。详见[配置指南](./configuration.md)。

```bash
bot backtest --datadir /path/to/data --config experiment.yml
bot backtest --datadir /path/to/data --no-default --config experiment.yml
```

常见参数为 `--logfile`、`--level`、`--max-pool-size`；诊断参数包括 `--cpu-profile`、`--mem-profile`、`--net-off`。支持的命令还提供 `--dlock`。`--net-off` 不等于数据覆盖校验，也不补齐缺失历史数据。它保证不下载、不安装任何软件（QuestDB、Web UI 资源）：缺少存储后端时以 `storage_backend_missing` 报错，不发出请求。任何命令（不论有无 `--net-off`）都不会隐式安装软件，安装只经显式命令 `bot tool install-questdb` 与 `bot tool install-ui`（均接受 `--net-off`，此时在请求前拒绝）。`trade` 缺少 Web UI 资源时只提供 API，不下载；`bot web` 联网时会自行取得 UI 资源；拿不到时（`--net-off` 或下载失败）仍提供 API 与 MCP，页面提示执行 `bot tool install-ui`，装好后重启。

## 开发 WebUI 与 Hub

```bash
bot web --datadir /path/to/data
bot hub --datadir /path/to/data
```

直接执行 `bot` 也会启动开发 WebUI，默认地址为 `http://127.0.0.1:8000`。开发 Web 使用自己的 `--host`、`--port`、`--password`、`--tz` 参数（另支持 `--datadir`、`--config`、`--config-data`、`--level`、`--logfile`；容器内默认 `--host` 为 `0.0.0.0`，此时必须设置 `--password`）；它与交易时 `api_server` 配置的 Dashboard 不同。

开发端 MCP 参数：

| 参数 | 默认 | 作用 |
| --- | --- | --- |
| `--mcp` | 开启 | 在 `127.0.0.1:<mcp-port>/api/mcp` 提供开发端 MCP（Streamable HTTP）；`--mcp=false` 关闭 |
| `--mcp-port` | `8001` | MCP 端口。仅默认端口被占用时只告警，Web 照常启动；显式指定 `--mcp` 或 `--mcp-port` 时冲突则启动失败 |
| `--mcp-write` | 开启 | 允许回环 MCP 客户端编辑策略源码和触发构建；`--mcp-write=false` 仅读取/运行。经转发或非回环的 HTTP 请求始终只读并需 Basic Auth |
| `--factor-research` | 关闭 | 在开发 Web 中启用归档研究任务，需 `--password` |
| `--env-expand` | 关闭 | 让经 Web 请求提交的配置（编辑器内联文件、草稿、优化请求）里的 `${VAR}` 也读取服务进程环境；关闭时这类引用报 `env_expand_disabled`。服务自己的 `--config` 与数据目录文件始终展开 |

stdio 命令 `bot mcp` 的 `--mcp-write` 仍默认关闭。接入方式见 [MCP 接入指南](../advanced/mcp.md)。

开发端菜单分为开始、策略与研究、数据、运行与部署、任务中心、设置与帮助。任务中心的已完成回测可通过「模拟盘部署预览」打开向导并预选该次回测。

开发服务重启后，失去执行者的下载、导入、回测和优化会在任务中心显示为「已中断」。可从原配置重跑回测，或打开数据工具与优化表单重新提交。使用 MCP 时，用新幂等键提交替代任务。

按 `Cmd/Ctrl+K` 或点击搜索图标打开命令面板。可搜索页面、策略文件、任务类型或 ID、交易品种和帮助文档。「新建回测」和「模拟部署」打开对应表单，「构建」和「打开日志」复用开发端已有操作。仪表盘搜索按当前账户显示策略任务、品种及可访问的页面，包括审批、巡检和 Agent 设置。

`hub`（兼容别名 `spider`）提供公共行情和本地账户执行服务。公共行情地址由 `spider_addr` 控制，默认 `127.0.0.1:6789`；私有执行 socket 默认位于 `<datadir>/execution/hub.sock`，可用 `--execution-socket` 覆盖。Hub 接受 `prod` / `test` / `dry_run` 环境；回测在进程内运行。配置公共行情监听地址不能代替私有账户授权。

## 交易、回测与研究

```bash
bot trade --datadir /path/to/data
bot backtest --datadir /path/to/data --out /path/to/report
bot backtest --datadir /path/to/data --separate
bot research --datadir /path/to/data --config factor.yml
bot research --datadir /path/to/data --config factor.yml --out /path/to/run
```

`backtest` / `trade` 按 `run_policy[].engine` 分派时序、因子或混合策略。省略 `engine` 为旧时序语义；新配置建议明确声明。

默认实时入口都经 Hub 交易。纯时序的 `trade` 未配置 `execution.hub_socket` 时在自身进程内托管 Hub，无需另外启动；因子与混合策略、以及配置了 `hub_socket` 的运行，需要先启动 `bot hub`。`env: dry_run` 为模拟实时交易，`env: test` 连场所测试网，`env: prod` 为生产交易。每个账户一种结算币；现货、股票、线性与反向合约按品种注册，不支持期权和实物交割合约。纯时序运行不必手写执行声明（由普通配置推导）。`--spider` 不能替代私有执行 Hub，Hub 缺失会失败而不回退本地发送。完整配置、限制和恢复步骤见[共享账户与 Hub](./execution.md)。交易 Dashboard 另需 `api_server` 用户和账户角色，见[实盘指南](./live_trading.md)。

因子回测的 `--mode weights|events` 覆盖根 `execution.mode`，都未设置时默认 `events`。混合回测只支持 `events`。因子/混合 `trade --dry-run` 是历史 events 回放；它不是时序实时模拟开关。真实因子/混合交易可使用 `--live-provider`，缺少经过验证的会话能力会预检失败，不回退为模拟交易。

`--separate` 只用于纯时序回测；因子任务请拆分配置。回测数据与报告见[回测指南](./backtest.md)，参数搜索见[超参优化](./hyperopt.md)和[滚动回测](./roll_btopt.md)。`optimize` / `bt-opt` 是时序策略工具，不提供因子/混合超参搜索。

## 数据与维护工具

先运行 `bot <组> <命令> --help` 核对输入格式。除明确声明的位置参数外，输入文件使用 `--in`，输出使用 `--out`。

| 命令 | 用途 |
| --- | --- |
| `init` | 在数据目录生成 `config.yml` 与 `config.local.yml`（需 `--datadir` 或 `BanDataDir`；任一已存在则不生成配置文件） |
| `data export` / `data import` | 数据库与 protobuf 文件之间导出/导入 |
| `data archive` | 版本数据归档，见[因子指南](./factor.md) |
| `kline down` / `load` / `agg` | 下载、导入、聚合 K 线 |
| `kline export` / `purge` | 导出 CSV / 删除指定 K 线 |
| `kline repair-ranges` / `verify` / `correct` | 重建范围元数据、校验覆盖、同步周期间 K 线 |
| `kline adj-calc` / `adj-export` | 复权因子计算/导出 |
| `series down` / `list` | 注册的自定义时序数据下载/范围查询 |
| `tick convert` / `to-kline` | Tick 格式转换 / 聚合为 K 线 |
| `tool list-strats [--prefix P]` | 查看编译进程序的策略，可按名称前缀过滤 |
| `tool collect-opt` / `test-pickers` | 收集搜索结果 / 滚动比较挑选器 |
| `tool sim-bt` / `bt-result` | 从报告模拟 / 从订单重建报告 |
| `tool cmp-orders` | 拉取账户的交易所订单并与回测订单对比，需 `--bot-name`、`--account`、`--bt-path`，另有 `--amt-rate`（默认 0.1）、`--skip-unhit`（默认开启） |
| `tool data-audit refresh-review` / `funding` | 只读数据审计：对比类型化归档并生成待审核刷新（`--baseline --candidate --stage`）/ 对比账户资金费快照与已提交事件（`--venue --ledger`）；均不写数据库 |
| `tool calc-perfs` / `corr` / `merge-assets` | 收益指标、相关矩阵、资产曲线合并 |
| `tool data-server` | 启动 gRPC 数据服务 |
| `tool bt-factor` | 对既有 `orders.gob` 做滚动标的筛选，非原生 factor runner |
| `live down-order` / `close-order` | 下载账户订单 / 按账户、标的或策略平仓 |

```bash
bot live down-order --datadir /path/to/data --account user1 --timestart 20250401 --timeend 20250405 --pairs BTC/USDT:USDT
bot tool bt-result --datadir /path/to/data --config report-config.yml --in /path/to/orders.gob --out /path/to/rebuilt
```

`kline load/agg/export/purge/adj-calc/adj-export` 与 `tool corr` 在配置了多个市场时须用 `--market <标签>` 指定一个市场（单市场无需）。`live down-order` 另支持 `--exchange`、`--market`（`spot`、`linear`、`inverse`、`option`）和 `--force`。`live close-order` 的 `--account`、`--pair`、`--strat` 为空表示不限制相应维度；`--exg` 表示直接平交易所持仓。执行前明确筛选范围。`tool bt-factor` 的自定义因子注册接口是 `opt.RegisterFactor`，不能使用不存在的 `strat.FactorMap`。

独立表达式检查使用根命令 `bot validate --spec formula.yml` / `bot explain --spec formula.yml`。更多因子配置和数据要求见[因子指南](./factor.md)。

`--json` 失败时 `error.code` 为 `invalid_expression`，`error.details = {schema_version:1, diagnostics:[{severity, code, path, line, column, message}]}` 给出定位：`path` 是定义（`outputs.alpha`、`lets.z`、`bindings.kline`），`line`/`column` 是该定义文本内从 1 起的行与列（声明级问题为 0），`code` 取 `syntax`、`arity`、`unknown_function`、`unknown_binding`、`unknown_factor`、`unknown_param`、`invalid`。编译器遇到第一个错误即停，所以最多一条。成功时 `data.diagnostics` 是警告数组：`unknown_field` 表示字段不在该数据源的内置列清单里（自定义列可忽略）。进程内等价函数是 `factor/expr.Diagnose(spec)`。不做 PIT 分析。

### 开发端数据诊断

打开 **数据 → 序列数据** 查看数据源的字段结构。填写标的 ID 与时间区间后，可查看原值、覆盖与缺口。当前市场支持下载的序列可提交下载，页面提供任务状态链接。高级维护使用 `series down` 或 [K 线工具](../advanced/kline_tools.md)。

打开 **数据 → 派生序列**，可用表达式或 JSON 声明预览来源腿、对齐和预热。通过 Go 策略回调声明的派生序列，使用已编译策略程序的 `internal inspect-data-plan --help` 查询。

将 `tool data-audit refresh-review` 或 `tool data-audit funding` 输出的 JSON 保存为 `<数据目录>/audit-reports/<ID>.json`，即可在 **数据 → 审计报告** 打开。报告 ID 以字母或数字开始，可包含字母、数字、下划线和连字符。可按时间区间或暂存归档文件名筛选。报告对有权访问该开发端实例的用户可见。

## 补充命令与参数

下表列出上文未涉及的命令与参数，完整参数以 `bot <命令> --help` 为准。

| 命令 | 参数与说明 |
| --- | --- |
| `backtest` | `--order-lifecycle`：在时序回测报告旁写出 `order-lifecycle.jsonl` |
| `trade` / `hub` | `--no-lifecycle`：不记录 robot 生命周期日志 |
| `kline down` | `--medium db\|file`：数据落地介质 |
| `instrument import-rules` | `--format yaml\|csv`（默认按文件扩展名）；`--from-venue <场所>`：向该场所适配器索取市场历史 |
| `series ref-sync` | `--group-kinds`：同步场所列出的这些类型的全部分组（如 `sector`）；`--group-param key=value`：传给场所分组列表的参数；`--swap`：保存发布隔夜融资利率的场所的当日利率 |
| `tool ranges` | `--source`：序列来源（`kline` 选择全部 K 线表）；`--has-data true\|false`：有数据的区间 / 已检查为空的区间 |
| `tool bt-factor` | `--down`：下载缺失 K 线；`--interval`（默认 `4M`）：刷新间隔；`--min-back`（`1y`）/ `--max-back`（`2y`）：回看区间 |
| `tool calc-perfs` / `tool corr` | `--in-type` 输入数据类型；`corr` 另有 `--out-type` 输出类型与 `--run-every` 运行间隔 |
| `tool merge-assets FILE FILE...` | `--lines`：要提取的曲线名（默认 `Real,Available`）；`--out`（默认 `merged_assets.html`） |
| `tool data-audit refresh-review` | `--min-fraction`：同时持平标的占比下限 (0,1]；`--min-symbols`：同时持平标的数下限（至少 2） |
| `internal inspect-data-plan` | `--request` 请求 JSON、`--output` 输出 JSON（需在已编译策略程序中运行） |
| `mcp token create` / `list` / `revoke <id>` | 管理本机研究 API 令牌，仅限本人操作；`create` 只打印一次令牌，`--ttl`（读权限默认 7 天，操作权限 24 小时） |
| `mcp doctor` | 检查策略程序、研究路径、MCP 握手与权限；`--timeout`（默认 `20s`）、`--token-file` |
| `mcp install` | 预览、安装或移除受管 MCP 条目；远程 HTTP 条目用 `--token-file` 提供令牌 |
| `mcp connect <code\|URL>` | 用一次性配对码连接本机 Agent 客户端；`--no-doctor` 跳过连接检查，`--skills` 同时安装 Banbot 技能，`--lang cn` 指定中文版 |
| `mcp gateway pair` | 为 fleet 客户端创建一次性配对码；`--lang zh\|en`、`--ttl-hours`（0 为默认） |
| `mcp gateway node-token issue` / `revoke` | 签发绑定节点 ID 与账户的节点令牌（令牌只显示一次，`--dashboard-url` 指定审批链接使用的 Dashboard 源）/ 撤销节点的全部令牌，已连接节点数秒内断开 |
| `research status` / `protocol` / `advance` / `revalidate` | 读取阶段状态与历史 / 读取协议、偏差与修订历史 / 用工作区二进制跑完一次矩阵试验 / 保存冻结计划或运行一次冻结试验（`RUN_DIR [PLAN.json]`） |
| `research set-protocol RUN_DIR PRESET_OR_FILE` | 替换协议；`--reason` 记录修订原因 |
| `research stage RUN_DIR STAGE ACTION` | 记录阶段转换或保存叙述；`--note` 记录 failed、blocked、reopen 的原因 |
| `research audit RUN_DIR PRIMARY` | 写审计、报告证据、评级与指标；`--fidelity faithful\|adapted`（默认 `faithful`）、`--offline`（只校验本地证据，不查询 K 线） |
| `research register-metrics` / `prune` | 校验并登记试验指标与评级 / 预览或执行已校验的清理（`RUN_DIR`） |
