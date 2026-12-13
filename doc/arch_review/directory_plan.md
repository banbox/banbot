# 顶层目录架构评审与重组方案（W11-DIRPLAN）

只读评审：本文件与 `scripts/dirmove/` 是本任务唯一产出，没有改动任何 Go 代码。测量数据取自 `bridge` 分支 `f530f5d5`（`go list -e -json ./...`，非测试 Go 行数，fan-in/fan-out 统计 banbot 内部包间 import，不含测试 import）。

## 0. 结论

- 顶层目录 **52 → 35**（可选再并 `docker`+`packaging` 为 `deploy/`，得 34）。新增两个目录：`pkg/`（通用库）、`market/`（纯市场模型）；根部 19 个目录并入其中或归入所属领域子树。
- 关键移动：`colls fsx textx sysx cliui banio sched stats quant/risk` → `pkg/`；`calendar rule pricing` → `market/`；`control tools/dataio audit` → `biz/`；`preflight` → `entry/`；`rpc` → `notify/channel`；`runtimeplan` → `runtime/plan`；`tools` → `cli/tool/offline`；`derive` → `orm/derive`。
- 工具 `go run ./scripts/dirmove` 在试验工作树上一次完成全部 20 个目录移动：590 个 Go 文件改 import、23 处包名限定符重命名、5 个 archtest 表/白名单、doc/project/README §3；用时约 1–2 秒（含工具编译），之后 `go build ./... && go vet ./...` 通过（热缓存约 9 秒），`go test ./internal/archtest/ ./scripts/` 通过。试验提交已 `git reset --hard` 丢弃，未保留。
- 不动：`core config btime strat orm exg data execution factor biz entry opt goods kb script` 等公开 SDK 路径与大领域包，详见 §3.3。
- 建议：整个移动作为 W11 之后的一次「最终波」执行（§5）；工具幂等，可在所有分支合并后重跑，避免为并发分支解 import 冲突。

## 1. 度量

列含义：`pkgs` 为目录下的 Go 包数；`fan-in pkgs (dirs)` 为目录外有多少个包（分属多少个顶层目录）import 它；`fan-out dirs` 为它 import 多少个其他顶层目录；`layer` 取自 `internal/archtest/layers_test.go` 的 `layerOf`（目录自身及子路径条目）；`leaf`：`stdlib-only` 表示不 import 任何第三方与 banbot 包，`third-party only` 表示没有 banbot 内部 import 但用了第三方库。

| dir | purpose | pkgs | non-test lines | fan-in pkgs (dirs) | fan-out dirs | layer (archtest) | leaf |
|---|---|---:|---:|---:|---:|---|---|
| `_testcom` | unkeyed banta.Kline fixture used by strat/all_test.go (hidden from ./... by underscore) | 1 | 77 | 1 (1, test only) | 0 | - | third-party only (no banbot imports) |
| `audit` | read-only funding/market audit artifacts | 1 | 340 | 2 (2) | 3 | L5 | imports banbot |
| `bandoc` | (non-Go) | 0 | 0 | - | - | - | non-Go |
| `banio` | BanIO binary wire protocol + client/server (IPC with spider/feaserver) | 1 | 2728 | 4 (3) | 3 | L0 | imports banbot |
| `biz` | business runtime state, accounts, orders, rolls, trader | 6 | 22808 | 14 (7) | 19 | L5 | imports banbot |
| `btime` | clock (real/simulated), bar time helpers | 1 | 409 | 39 (18) | 1 | L0 | imports banbot |
| `calendar` | trading calendars, bucket grids, OHLCV synthesis | 2 | 2533 | 38 (12) | 0 | L1 | third-party only (no banbot imports) |
| `cli` | CLI commands (one subpackage per group) | 12 | 6176 | 1 (1) | 18 | L7 | imports banbot |
| `cliui` | terminal progress/term helpers | 1 | 294 | 13 (8) | 2 | L0 | imports banbot |
| `cmd` | orderinspect debugging binary | 1 | 33 | 0 (0) | 1 | L7 | imports banbot |
| `colls` | generic collections, deep copy, unique | 1 | 278 | 17 (10) | 0 | L0 | third-party only (no banbot imports) |
| `config` | layered config, schema, validation | 1 | 7482 | 61 (19) | 5 | L0 | imports banbot |
| `control` | remote-command control plane (approval, killswitch, close) | 1 | 3523 | 7 (3) | 9 | L5 | imports banbot |
| `core` | constants, run state, process flags | 1 | 2255 | 91 (30) | 1 | L0 | imports banbot |
| `data` | feeders, replay/live/spider, pipeline, fundamentals | 9 | 17889 | 22 (10) | 15 | L3 | imports banbot |
| `derive` | scalar expression compiler/evaluator over aligned bars | 1 | 1123 | 4 (3) | 2 | L2 | imports banbot |
| `doc` | (non-Go) | 0 | 0 | - | - | - | non-Go |
| `docker` | (non-Go) | 0 | 0 | - | - | - | non-Go |
| `entry` | composition root: engines, wiring | 2 | 13436 | 11 (2) | 29 | L7 | imports banbot |
| `execution` | ledger, store, account, hub, venue adapters, sim | 8 | 44201 | 17 (6) | 7 | L2/3 (mixed) | imports banbot |
| `exg` | banexg access: venue, market, calendarsync, rulemap | 4 | 3005 | 41 (15) | 5 | L1 | imports banbot |
| `factor` | factor DAG/expr/runner/portfolio/research | 15 | 39041 | 18 (8) | 8 | L4 | imports banbot |
| `fsx` | file/yaml/zip helpers | 1 | 872 | 20 (10) | 5 | L0 | imports banbot |
| `goods` | pair selection: producers, universe, filters | 1 | 3985 | 5 (5) | 9 | L5 | imports banbot |
| `internal` | guards, registry, lock, testenv, lifecycle | 11 | 1405 | 32 (16) | 7 | L0/8 (mixed) | imports banbot |
| `kb` | embedded knowledge-base docs + skills | 1 | 124 | 4 (4) | 1 | L0 | imports banbot |
| `lab` | AFML/Chan research toolbox (never imported by production) | 2 | 14759 | 0 (0) | 3 | L8 | imports banbot |
| `marketstate` | per-sid price cache and crawler progress state | 1 | 531 | 17 (9) | 2 | L2 | imports banbot |
| `notify` | notification port + mail | 2 | 439 | 9 (7) | 1 | L0 | imports banbot |
| `opt` | backtest/hyperopt, metrics, report | 6 | 10731 | 12 (3) | 20 | L2/5 (mixed) | imports banbot |
| `orm` | DataSeries model, storage, catalog, orders DB | 21 | 58568 | 76 (23) | 15 | L0/2 (mixed) | imports banbot |
| `packaging` | Claude Code MCP plugin packaging | 1 | 156 | 0 (0) | 1 | L7 | imports banbot |
| `preflight` | live-start account checks | 1 | 424 | 1 (1) | 4 | L5 | imports banbot |
| `pricing` | bond/option analytics (pure) | 1 | 1136 | 3 (3) | 0 | L1 | stdlib-only leaf |
| `quant` | risk/covariance/portfolio allocation (quant/risk only) | 1 | 1545 | 8 (2) | 2 | L1 | imports banbot |
| `research` | external ts-strategy research workflow | 1 | 4499 | 6 (2) | 2 | L7 | imports banbot |
| `rpc` | notification channels (telegram, wework, webhook, email) | 1 | 3969 | 5 (5) | 9 | L5 | imports banbot |
| `rtenv` | immutable shared runtime Env handles | 1 | 205 | 15 (10) | 5 | L2 | imports banbot |
| `rule` | data-driven market rules (+profile YAML) | 2 | 2972 | 13 (7) | 0 | L1 | third-party only (no banbot imports) |
| `runtime` | Runtime assembly, live shell, shared account | 1 | 6901 | 2 (2) | 21 | L6 | imports banbot |
| `runtimeplan` | data-plan compile/inspect for a runtime | 1 | 1037 | 1 (1) | 7 | L5 | imports banbot |
| `sched` | cron scheduler wrapper | 1 | 79 | 4 (4) | 0 | L0 | third-party only (no banbot imports) |
| `script` | JS (goja) script engine | 4 | 6812 | 8 (6) | 10 | L5 | imports banbot |
| `scripts` | dev scripts, typed-nil guard test | 2 | 756 | 0 (0) | 10 | L7 | imports banbot |
| `series` | data<->strategy contract (DataSub, ports) | 1 | 164 | 11 (6) | 2 | L2 | imports banbot |
| `stats` | stat/metric math (+corr) | 2 | 1481 | 29 (13) | 1 | L0 | imports banbot |
| `strat` | strategy SDK + engine/kit/perf/examples | 5 | 16488 | 22 (10) | 17 | L5 | imports banbot |
| `sysx` | OS/net/lang helpers | 1 | 342 | 8 (5) | 1 | L0 | imports banbot |
| `textx` | text/hash helpers | 1 | 303 | 14 (9) | 1 | L0 | imports banbot |
| `tmp` | (non-Go) | 0 | 0 | - | - | - | non-Go |
| `tools` | offline tick/perf/xlsx tools (+tools/dataio) | 2 | 2562 | 5 (3) | 12 | L0/5 (mixed) | imports banbot |
| `web` | HTTP/WS/MCP servers, live+dev APIs, UI | 53 | 53986 | 6 (3) | 29 | L7 | imports banbot |

观察：

- 根部 13 个目录不足 600 行（`_testcom 77 sched 79 series 164 rtenv 205 colls 278 cliui 294 textx 303 audit 340 sysx 342 btime 409 preflight 424 notify 439 marketstate 531`），其中 `series/rtenv/marketstate` 是 L2 运行时共享件，其余多为通用库或被单一调用方使用。
- 真正的叶子库（fan-in 高、不依赖业务）：`core(91) btime(39) calendar(38) config(61) stats(29) fsx(20) colls(17) textx(14) cliui(13)`；它们是依赖方向的底座，**不应**因目录整理而被打散。
- 仅 1–2 个调用方的“应用级”包：`preflight`(entry)、`runtimeplan`(cli)、`audit`(cli,web)、`tools`(cli,entry,opt)、`quant`(factor,lab)。它们位于根部只因历史原因，应归入唯一/主要调用方的子树。
- `pkg`-类包在今天已满足“只 import `core`、`btime`、`internal/registry` 与彼此”（`banio→btime,core,sysx`、`cliui→btime,core`、`fsx→btime,cliui,colls,core,textx`、`stats/corr→fsx`、`quant/risk→internal/registry,stats`、`sched/colls` 无内部 import），可用一条新守卫固化（见 §4.3）。

## 2. 问题

### 2.1 放错位置的包（领域逻辑与工具库并排在根部）

| 包 | 问题 | 归属 |
|---|---|---|
| `control`(3523) | 远程命令/审批/熔断/平仓，是业务层包（`bizDirection` 里与 `tools/dataio` 同级），却在根部；调用方 `web`(5) `entry` `runtime` | `biz/control` |
| `tools/dataio`(biz 之上一级) | `layers_test` 已把它当 biz 层处理，路径却在 `tools/` | `biz/dataio` |
| `audit`(340) | 读取 execution/factor/orm 生成审计产物，L5 业务；调用方仅 cli、web | `biz/audit` |
| `preflight`(424) | 实盘启动前账户体检；依赖 biz、rpc；唯一调用方 `entry` | `entry/preflight` |
| `tools`(2562，根包) | tick 转换、文件绩效、xlsx；根包只被 `cli/tool`、`cli/tick`（及 entry/opt 经 `tools/dataio`）使用；名字与 `opt/tools`、`tools/dataio`、`cli/tool` 四处冲突 | `cli/tool/offline` |
| `runtimeplan`(1037) | 数据计划编译；唯一调用方 `cli`；与 `runtime`、`rtenv` 三个近名并列 | `runtime/plan` |
| `rpc`(3969) | 实际是通知渠道（telegram、wework、webhook、email、signal push），与 `execution/hub` 的 RPC 无关；与 `notify`（端口）分居两处 | `notify/channel` |
| `derive`(1123) | 在 `DataSeries` 对齐 bar 上编译/求值标量表达式，依赖 `orm`+`stats`；L2；属数据模型的一部分 | `orm/derive` |
| `quant`(1545) | 目录内只有 `quant/risk` 一个包（协方差、HRP、最小方差），仅 `factor`、`lab` 使用；纯数学 | `pkg/stats/risk` |

### 2.2 过小而应合并/归并的包

`sched(79) colls(278) cliui(294) textx(303) sysx(342) fsx(872) banio(2728) stats(1481)`：互相独立、都是“无业务含义的库”，却各占一个顶层目录，把真正的领域目录淹没。归入同一个 `pkg/` 父目录即可（保持各自独立包，不合并成 `util`），顶层少 8 项且依赖方向变成可检查的规则。

### 2.3 近名/职责重叠（逐项结论）

| 名字组 | 实际关系 | 结论 |
|---|---|---|
| `series` vs `orm/series` vs `cli/series` | `series`(164) 是 data↔strat 的契约端口（`DataSub`、`FinDemand`、`StrategyState`），`orm/series` 是序列存储，`cli/series` 是命令组；三者职责不同但同名 | W11-SERIESPKG 复核后保留：并入 `rtenv` 会让 Env 句柄包依赖 `orm/fin`、承载 StrategyState 等端口，且需改写 257 处 `series.DataSub`；并入 `data` 会让 `strat` 反向依赖 `data`；`orm/series` 是存储层（L2 之下的 orm 子层），不应含 strat 端口。7 个同时 import `orm/series` 的文件已用别名区分 |
| `btime` vs `calendar` | `btime` 是时钟（真实/模拟时间、bar 时间），`calendar` 是交易日历与分桶，不重叠 | 保持；`btime` 为 SDK 公开路径（banstrats 8 次、banstagy 22 次 import） |
| `derive` vs `factor/expr` | 两个表达式编译器：`derive` 面向策略派生序列的标量程序，`factor/expr` 面向因子 DAG | 目录上归 `orm/derive`。W11-EXPR 已完成评估：词法/解析/AST/限额/元数与常量折叠统一进 `pkg/exprlang`（stdlib-only，已在最终路径，无需移动），两个编译器各保留引用解析、函数目录与执行器——函数语义（NaN 传播、窗口有效性、ddof、`ema` 播种、有效性模型）互不兼容，合并目录会改变既有结果，证据见 `factor.md` FAC-14 |
| `quant/risk` vs `factor/stat` vs `stats` | `stats` 通用数值/指标；`factor/stat` 生产统计内核（配对、Johansen、Copula、PCA、随机森林），与 factor 类型耦合；`quant/risk` 组合风险数学 | `quant/risk` 并入 `pkg/stats/risk`；`factor/stat` 留在 factor |
| `research` vs `lab` vs `factor/research` vs `cli/research` | `lab` 是离线研究工具箱（L8，生产包不可 import）；`research`(4499) 是外部时序策略 schema-3 工作流（L7，cli/web 使用）；`factor/research` 是因子研究 | 职责不同，**不合并**；`research` 目录含技能/脚本资产（`research/strategy-research/`、`research/workspace/`），改名收益小，列为可选 |
| `rtenv` vs `runtime` vs `runtimeplan` | `rtenv`(L2) 是不可变 `Env` 句柄；`runtime`(L6) 是装配与实盘外壳；`runtimeplan` 是 `runtime` 的一个子功能 | `runtimeplan→runtime/plan`；`rtenv` 保留（`biz/data/goods/strat` 的 Deps 都内嵌它，名字已稳定，放进 `runtime/` 会反转层次） |
| `control` vs `runtime` | `control` 是被 `runtime` 装配的业务控制面 | `control→biz/control` |
| `audit` | 一个只读产物生成包，没有独立入口 | `biz/audit` |
| `preflight` | 只服务 `entry` 的启动检查 | `entry/preflight`（不进 `biz`：它 import `rpc`，`biz→rpc` 为禁止边） |
| `sched` vs `marketstate` | 无重叠：`sched` 是 cron 封装（L0，无内部 import），`marketstate` 是按 sid 的价格缓存与爬取进度（L2，依赖 orm）。真正的问题是 `doc/project/README.md` §3 把 `marketstate` 与 L0 基础包放在同一行 | `sched→pkg/sched`；`marketstate` 保持根部，文档按 L2 重新分组 |
| `notify` vs `rpc` | 端口与实现被拆在两个顶层 | 实现并入 `notify/channel`（禁止边 `biz→rpc` 随之变为 `biz→notify/channel`） |

### 2.4 陈旧目录与非 Go 杂物

- `tmp/`：只含 `go.mod`（`.gitignore` 放行它，其余内容忽略），它是“本地草稿不进入主模块 build/test”的嵌套模块边界，由 `scripts/module_isolation_test.go` 守卫。**不是**陈旧目录，保留；若要去掉根部可见度，需同时改该测试与 `.gitignore`（代码改动，超出本任务）。
- `_testcom/`：已完成（W11-SERIESPKG）：字面量改为带键并移到 `internal/testenv/klinefx`（包名 `klinefx`，测试专用 L8，仅 `strat/all_test.go` 使用），根部不再有该目录，工具清单无需处理。
- 非 Go 目录：`bandoc`(2.6 MB，线上文档站 docs.banbot.site 的源)、`doc`、`docker`、`kb`（Go 包，内嵌知识库文档，被 `script/cli/web/packaging/mcp` import）、`packaging`（Claude Code 插件与 MCP 打包）、`scripts`（开发脚本 + typed-nil 守卫测试 + 本工具）。`docker` 与 `packaging` 都是部署资产，可选并入 `deploy/`（`doc/*.md`、`docker/*.yml` 里有互相引用，收益小）。
- 根文件：`DESIGN.md`、`PRODUCT.md` 是设计技能约定放在仓库根的上下文文件，保留。`go.work.sum` 已被跟踪但仓库没有 `go.work`，是遗留文件，可单独删除（与目录整理无关）。

## 3. 目标布局

### 3.1 结构

```
core  config  btime                    L0 基础（SDK 公开路径，不动）
pkg/                                   L0 通用库：只 import core、btime、internal/registry 与彼此
    colls fsx textx sysx cliui banio sched
    stats  stats/corr  stats/risk      （risk 来自 quant/risk）
market/                                L1 纯市场模型（stdlib + banexg 仅限 ohlcv/profile）
    calendar  calendar/ohlcv  rule  rule/profile  pricing
notify/  notify/mail  notify/channel   通知端口(L0) 与渠道实现(L5，biz 禁止 import channel)
marketstate  rtenv  series             L2 运行时共享件（不动）
orm/ (+ orm/derive)  exg  data  execution  factor     数据与执行域
strat  goods  script  opt              L5 策略 SDK / 选品 / 脚本 / 回测
biz/ (+ biz/control biz/dataio biz/audit)             L5 业务层
runtime/ (+ runtime/plan)              L6 装配
entry/ (+ entry/preflight entry/datadir)  cli/ (+ cli/tool/offline)  web/    L7 应用层
lab  research                          L8 研究 / L7 外部策略研究工作流
internal  cmd  kb
bandoc  doc  docker  packaging  scripts  tmp   非 Go / 守卫
```

依赖方向不变（仍是 L0→L8 单向）；只有路径变化，层表按移动后的路径改写。

### 3.2 移动清单

价值：**A** = 修正错位（领域包离开根部，值得做）；**B** = 整合（顶层数量/可发现性收益，机械且低风险）；**C** = 纯美观（可从 `moves.txt` 注释掉，不影响其他项）。

| 旧路径 → 新路径 | 价值 | 理由 |
|---|---|---|
| `control` → `biz/control` | A | 业务层控制面；archtest `bizDirection` 本就把它放在 biz 序列里 |
| `tools/dataio` → `biz/dataio` | A | 同上，`bizDirection` 的同级成员 |
| `audit` → `biz/audit` | A | L5 业务只读产物 |
| `preflight` → `entry/preflight` | A | 单一调用方 `entry`，且依赖 `rpc`，不能进 `biz` |
| `rpc` → `notify/channel`（包名 `rpc`→`channel`） | A | 名字误导；端口与实现归并；禁止边 `biz→rpc` 改写为 `biz→notify/channel` |
| `runtimeplan` → `runtime/plan`（包名 →`plan`） | A | 单一调用方 `cli`；消除 rtenv/runtime/runtimeplan 三近名 |
| `tools` → `cli/tool/offline`（包名 →`offline`） | A | 根包只被 cli 使用；消除 `tools` / `opt/tools` / `tools/dataio` / `cli/tool` 重名 |
| `derive` → `orm/derive` | B | 依赖 `orm` 的 `DataSeries`，L2 与 `orm` 前缀一致（无需新层条目）；调用方 strat、biz、web |
| `quant/risk` → `pkg/stats/risk`，删除 `quant` | B | 单包目录；纯数学，仅 factor、lab 使用 |
| `colls` `fsx` `textx` `sysx` `cliui` `banio` `sched` `stats`(含 `stats/corr`) → `pkg/<name>` | B | 顶层少 8 项；`pkg/` 内规则可由守卫固化 |
| `calendar` `rule` `pricing` → `market/<name>` | C | 三者是纯市场事实包；`calendar` 有 38 个调用包，改动面大但纯机械；若担心 diff 噪声可先注释这三行 |

包名保持目录末段的移动不需要改标识符；三处改名（`channel`、`plan`、`offline`）由工具改包声明与所有 `pkg.X` 限定符，若新名在文件内已被占用则自动加旧名别名（试验中 23 处限定符全部通过编译）。

### 3.3 不动的路径（及原因）

对照 banstrats（84 个 Go 文件）、banstagy/grid（含生成代码）与 `bandoc` 的 import：

| 路径 | 原因 |
|---|---|
| `core` `config` `btime` | 策略作者 import 最多（`strat` 51、`config` 47、`core` 25、`btime` 8 次；banstagy 中 `core/config/strat` 各约 5700 次）；`btime` 同时有 39 个内部调用包 |
| `strat` `strat/engine` `strat/kit` `strat/perf` | 公开 SDK；`bandoc/api` 与 `kb` 文档逐字引用 |
| `orm` `orm/ormo` | banstrats 27/13 次、banstagy 1300 次 `orm/ormo` |
| `factor`、`factor/runner`、`factor/research`、`factor/expr` | banstrats 19/13/3 次；`kb_factor_*` 引用 |
| `biz` `data` `entry` `exg` `opt` `goods` `cli` `runtime` | banstrats/banstagy 直接 import（`biz` 10、`data` 6、`entry` 5、`exg` 4、`goods` 3）；`bandoc` 描述其命令/配置 |
| `kb` | Go 包 + 内嵌文档，`script/cli/web/packaging/mcp` import，路径被 `go:embed` 与技能引用 |
| `script` / `scripts` | 近名但职责不同（JS 引擎 vs 开发脚本）；改名牵涉 `bandoc`、`kb`、配置键 |
| `marketstate` `rtenv` `series` | L2 共享件；`marketstate` 依赖 orm，放入纯 `market/` 会破坏“纯”的含义；三者可在后续设计里再合并，但需要改符号 |
| `research` `lab` | 职责不同；`research/strategy-research` 含技能/脚本资产，路径被文档引用 |
| `tmp` | 见 §2.4（`_testcom` 已移到 `internal/testenv/klinefx`） |
| `bandoc` `doc` `docker` `packaging` | 线上文档站与部署引用；`docker`+`packaging`→`deploy/` 仅为可选美观 |

注意：banstrats/banstagy 已经引用了不存在的路径（`utils`、`llm`、`factor/statistics`、`factor/backtest`、`com`、`ormo`），说明它们本就落后于 bridge；本方案没有移动任何它们引用的现存路径，因此不会制造新的断裂。

## 4. 迁移工具 `scripts/dirmove`

### 4.1 用法

```
go run ./scripts/dirmove -dry-run            # 只打印计划，不写任何文件
go run ./scripts/dirmove                     # 应用 scripts/dirmove/moves.txt
go run ./scripts/dirmove -docs               # 另外改写 doc/*.md、README.md、AGENTS.md、各包 README、kb 中的路径
go run ./scripts/dirmove -moves other.txt    # 使用别的清单
```

清单格式（`scripts/dirmove/moves.txt`）：`<旧> <新> [pkg=<新包名>]`、`rm <路径>`、`forget <路径>`（从层表删除 `"<路径>": N,`）。子树随根目录一起移动；子目录可单独改去向（`tools/dataio` 先随 `tools` 移动再由工具迁到 `biz/dataio`）。

### 4.2 做了什么

1. `git mv`：按旧路径深度从浅到深执行，记录已完成的移动以定位子目录当前位置；移动后清理空父目录（`quant/`）。
2. Go 文件：把 `github.com/banbox/banbot/<旧>[/子路径]` 改为新路径（含测试文件、`go list` 过滤串、注释），随后 `gofmt`（`go/format`，会重排 import 块）；`pkg=` 移动同时改包声明（含 `_test` 外部测试包）并用 `go/ast` 改写各导入方的 `old.X` 限定符；`"<file>.go|<site>"` 形式的白名单键（`scripts/typednil_test.go`）一并改写。
3. `internal/archtest`：层表、`pureAllowed`、`bizDirection`、`sidewaysForbidden`、`modPath + "/..."`、`"./calendar/..."` 形式的字面量；`*_allowlist.txt` 中以文件路径或 `<package>:` 开头的行；`forget` 条目。
4. 文档：`doc/project/README.md` §3 始终改写；`-docs` 时改写其余 Markdown（`bandoc/`、`doc/arch_review/`、`doc/architecture_refactor_plan.md` 作为历史/外部文档不改）。只改写含 `/` 的 code span 路径记号、import 路径与相对链接；裸词（如 ``calendar`` 配置键）视为正文不动。
5. 幂等：源目录不存在而目标存在则跳过；旧路径不再出现则改写为空操作；已移动的树上重跑输出 `0 files with rewritten imports`（试验已验证）。不触碰 `.worktrees`、`.git`、`node_modules` 与所有点目录。

### 4.3 工具之外仍需人工的收尾（最终波里一起做）

- `doc/project/README.md` §3 的行会被机械改写成正确路径，但行内分组（例如“基础包”一行）应手工整理为 `pkg/ market/` 两组；`doc/architecture.md` §1 的包布局图/依赖方向叙述与目录总览表手工更新。
- `internal/archtest` 新增一条守卫，例如 `TestPkgImportsOnlyFoundation`：`pkg/**` 只许 import `core`、`btime`、`internal/registry` 与 `pkg/**`（试验树上已满足）。
- `xc7_test.go` 的 `xc7Skip` 只保留 `tmp`（`_testcom` 已不存在）。
- `archtest/globals_allowlist.txt` 等按包路径键控，工具已改写；并发分支若同时删除这些行，合并时会在这些行冲突（解决方法：先合并分支，再重跑工具）。
- 若 `README.md`/`bandoc` 的代码块里有旧 import 路径（`bandoc` 与 `doc/arch_review` 不被工具改写），按需手工替换；扫描结果显示 `bandoc` 里只引用了不动的路径（`strat`、`config`、`core`、`btime`、`factor/*`、`exg/*`）。

### 4.4 试验结果（工作树 `w11-dirplan`，试验后已 `git reset --hard`）

| 项 | 结果 |
|---|---|
| `-dry-run` | 列出 20 个 `git mv`（其中 `tools/dataio` 先随 `tools` 移动再迁出；清单里没有 `rm`），590 个 Go 文件、23 处限定符改写、5 个 archtest 文件、README §3；约 1.5 秒（含编译） |
| 应用（`-docs`） | 约 1–2 秒；648 个路径变更（含重命名）；`-docs` 另改 22 个 Markdown |
| 顶层目录 | 52 → 35 |
| `go build ./... && go vet ./...` | 通过；热缓存约 9 秒 |
| `go test ./internal/archtest/ ./scripts/` | 通过（层规则、biz 方向、pure 包、globals/complexity/xc7/clone 全绿；工具自身也满足 complexity 与 clone 守卫） |
| 受影响包测试 | `./pkg/... ./market/... ./biz/control ./biz/audit ./biz/dataio ./entry/preflight ./orm/derive ./notify/... ./runtime/plan ./cli/tool/... ./strat/ ./scripts/` 全部通过；另跑 `./cli/... ./goods/... ./biz/... ./opt/... ./strat/... ./orm/... ./data/... ./notify/...`：54 个有测试的包全部 ok，无 FAIL/panic（`./web/...`、`./runtime`、`./entry`、`./factor/...`、`./execution/...` 未跑，由 `go vet ./...` 保证其与测试文件一并编译通过，全套 `go test` 留给最终波） |
| 重跑（幂等） | `0 files with rewritten imports, 0 package-qualifier renames`，无改动 |


## 5. 执行计划

### 5.1 与并发工作的关系

| 并发任务 | 触及 | 与移动的交集 |
|---|---|---|
| W11-BANEXG | `exg` | `exg/calendarsync`、`exg/rulemap`、`exg/*` import `calendar`/`rule`/`textx`/`config`；移动只改它们的 import 行 |
| W11-TSORDER | `biz/orders`、`runtime` | `runtime` import `control rpc sched colls fsx`；`biz/orders` 与 `control` 互不 import，但 `biz/control` 与 `biz` 同树会增加合并时的路径冲突面 |
| W11-FACCORE | `factor` | `factor` import `calendar stats quant/risk`（共 10+6+1 个包） |
| W11-SINGLETONS | 多个包的全局变量 | 会删除 `globals_allowlist.txt`、`xc7_*_allowlist.txt` 中按路径键控的行；这些行正是工具改写的对象 |

### 5.2 建议

1. **整体放在 W11 各分支合并之后的最后一波**，并在干净的 `bridge` 上直接执行 `go run ./scripts/dirmove -docs`：工具只依赖当前树，不依赖任何分支历史，因此不会和并发分支产生 import 冲突；各分支在移动前合并即可。
2. 可以提前做的（调用方不在上述并发区内，仅 `cli/entry/web/opt`）：`preflight`(entry)、`runtimeplan`(cli)、`audit`(cli,web)、`tools` 与 `tools/dataio`(cli,entry,opt)。但它们会改写 `globals_allowlist.txt`/`complexity_allowlist.txt` 中 `tools/dataio:` 与 `tools/*`、`runtimeplan/*` 的行，和 W11-SINGLETONS 在同一文件冲突；收益只是少一次最终波的体量，不建议单独提前。
3. 最终波步骤：
   1. 所有 W11 分支合并，`go test ./...` 全绿；
   2. `go run ./scripts/dirmove -dry-run` 复核输出；
   3. `go run ./scripts/dirmove -docs`；
   4. `go build ./... && go vet ./... && go test ./internal/archtest/ ./scripts/`，再跑全套 `go test -p 4 ./...`；
   5. 手工收尾（§4.3：README §3 分组、architecture.md §1、新增 `pkg` 守卫）；
   6. 单独一个提交，信息只写目录移动；因为是纯 `git mv` + import 改写，`git log --follow` 与 blame 仍然有效。
4. 若想降低最终波风险，可先在 `moves.txt` 注释掉 C 档（`calendar rule pricing → market/`）分两步执行；工具对“已完成的移动”幂等，可分批多次运行。
5. 之后再考虑（需要改符号，不属于机械移动；`series` 合并已评估并否决，见 §2.3）：改名 `series→datasub`、改名 `research`（`derive` 与 `factor/expr` 的前端统一已由 W11-EXPR 完成，函数目录按 `factor.md` FAC-14 保留分离）。
