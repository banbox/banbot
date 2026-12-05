# VectorBT 调研

调研日期为 2026-12-04。社区版以 GitHub 提交 `16eae937db92ce990db544af5ac9434b1b1f4226` 为准，源码版本为 `1.2.2`。PRO 能力依据官方公开功能页，未运行会员版。Dash 布局和交互依据源码及仓库截图。 [社区版快照][repo] · [版本文件][version] · [版本能力对照][edition] · [Dash 截图][dash-shot]

## 1. 引擎与工作流

### 1.1 从数据到组合分析

| 层 | 实现与职责 | 证据 |
| --- | --- | --- |
| 数据 | `Data.download()` 按品种获取 Series/DataFrame，统一时间索引和列，按配置处理对齐后缺失项。用 `get()` 提取字段，用 `update()` 返回更新后的数据对象。内置适配器集中在 `custom.py`。 | [data/base.py][data] · [data/custom.py][providers] |
| 维度 | 时间沿行，品种和参数组合沿列，常用 pandas MultiIndex 保留列标签。`ArrayWrapper` 在数组与带索引的结果之间转换，广播把价格、参数和信号对齐到目标形状。 | [base/array_wrapper.py][wrapper] · [Portfolio 广播][pf-broadcast] |
| 指标与信号 | `IndicatorFactory` 为输入、参数、计算函数和输出生成统一接口。`run` 计算一组或一批参数，`run_combs` 适合快慢均线配对。指标输出可直接做交叉判断，得到入场和出场布尔矩阵。 | [indicators/factory.py][factory] · [BitcoinDMAC.ipynb][dmac] |
| 模拟 | `Portfolio` 建构方法填充默认值、广播输入并调用模拟内核。内核在时间和品种维度推进现金与持仓状态，处理成交、忽略或拒绝，记录成交及可选日志。 | [Portfolio 工作流][pf-flow] · [portfolio/nb.py][pf-nb] |
| 分析 | 同一个 `Portfolio` 能查看订单、交易、持仓与回撤，派生收益和风险指标。可按参数列或组切片，再看相应统计及图表。 | [Portfolio 统计][pf-stats] · [Portfolio 绘图][pf-plots] |
| 加速 | Numba 是基础路径。可选 Rust 内核按操作和输入支持情况分派，`auto` 可回退 Numba，显式选 `rust` 遇到不支持的调用会报错。随机操作的 `auto` 保留 Numba 以兼容既有随机序列。 | [rust/README.md][rust] · [vectorbt/_engine.py][engine] |

### 1.2 三个回测入口

1. **`Portfolio.from_orders`** 接收预计算的数量、价格、费用等。适合上游已给出交易指令的策略，也便于批量检查不同执行假设。
2. **`Portfolio.from_signals`** 接收入场和出场信号，交给引擎处理仓位方向、重复入场、信号冲突、止盈止损等规则。适合从指标实验进入常规策略回测。
3. **`Portfolio.from_order_func`** 按当前上下文回调生成订单，可读取现金、仓位等路径状态。回调适合动态仓位和再平衡，走 Numba 模拟路径。

三个入口产出同一类组合对象。即使信号和参数能成批生成，现金、仓位和订单仍按模拟顺序推进。启用 `cash_sharing` 后，同一组列会竞争现金，调用顺序可能改变成交结果。对比独立参数组合时，需明确每组资金是否独立。 [模拟入口][pf-modes] · [现金共享][pf-group] · [模拟内核][pf-nb]

### 1.3 日常研究与样本外验证

1. 下载或读入历史价格，确定品种、频率和时间范围。均线示例先取预热窗口，再把可交易范围切回研究区间。
2. 批量生成指标和信号。示例先画单个快慢均线组合与交叉点，再扩展为参数网格。
3. 运行组合回测，先看参数面和基准差异，再定位到某一列检查入场、出场、回撤和费用。
4. 滚动验证示例用 `.vbt.rolling_split()` 生成窗口，按训练段挑选参数，再把选中的参数用于后续测试段，并展示各窗口表现。社区版示例由 Notebook 编排这一过程，PRO 提供更完整的切分与交叉验证组件。 [BitcoinDMAC.ipynb][dmac] · [WalkForwardOptimization.ipynb][wfo] · [官方 Usage][usage] · [PRO 时间序列交叉验证][pro-cv]

信号时间、用于撮合的价格和收益估值价格需要分别核对。`from_signals` 的说明提示，若信号依赖收盘价，应考虑移动信号并使用发生在信号之后的价格。Dash 示例把信号数量后移一根，以开盘价模拟执行。它另用成交 bar 的最高价计算滑点；若把同一代码用于评估开盘时可知的成本，最高价在该时点尚不可知。 [from_signals API][pf-signals] · [Dash simulate_portfolio][dash-sim]

### 1.4 持续研究、模拟盘与实盘执行

- **社区版**可用 `DataUpdater.update_every()` 与 `ScheduleManager` 定时更新数据，继承 updater 添加计算和通知。Telegram 示例用 CCXT 获取行情，更新后检查布林带并发送提醒，也支持用户定义的查询指令。 [data/updater.py][updater] · [utils/schedule_.py][schedule] · [TelegramSignals.ipynb][tg]
- **PRO**文档展示数据、指标与组合各自维护状态。数据更新区分追加与修订，指标可更新所需窗口或继续流式计算，`pf.update()` 延续模拟现金、持仓和未决止损或限价单。文档还展示逐 bar 更新与整段模拟结果的对照。 [PRO Live simulation][pro-live]
- **真实执行**由外部执行层路由订单、接收成交及对账。PRO 建议使用已闭合 bar 发信号，区分下一开盘前的下单决定和事后模拟成交，并防止历史 bar 修订造成重复发送。公共文档明确把经纪商发单交给使用方的执行层。 [PRO Connecting to a broker][pro-broker]

## 2. UI 与操作形态

### 2.1 Python、Notebook 与终端

| 入口 | 用户怎么操作 | 输出形态 |
| --- | --- | --- |
| Python / Notebook | 将取数、信号、模拟、诊断写成可逐段重跑的单元。调用 `stats()`、`plot()`，或者按参数索引切到具体运行。 | pandas 表、Plotly 图、Notebook 内嵌输出。 [官方 Usage][usage] |
| 图表 API | 组合图可选择子图、传入基准样式和列，通用绘图构建器默认共享时间轴，可配置成 `Figure` 或 `FigureWidget`。 | 订单标记、交易、收益和回撤可沿同一时间轴查看，图形对象可继续叠加轨迹。 [Portfolio 绘图][pf-plots] · [generic/plots_builder.py][plots] · [utils/figure.py][fig] |
| 社区版终端 | 执行自己的 Python 脚本，或启动 Jupyter 镜像与 Dash 示例。社区版项目打包文件未声明通用命令入口。 | 脚本输出、浏览器 Notebook 或示例应用。 [pyproject.toml][package] · [Jupyter Dockerfile][jupyter] · [Dash README][dash-readme] |
| PRO 终端 | `vbt` 以 Typer 提供聊天、知识检索和 MCP 调用，可直接在终端查看文档问答。 | 与 Python 和 MCP 共享工具入口，适合编辑器与脚本使用。 [PRO Workflow automation][pro-cli] |

### 2.2 Dash 示例的单页布局

仓库自带一个 **Candlestick Patterns** 研究应用。桌面宽屏按 Bootstrap 8/4 列分配结果与设置，小屏各占 12 列。它围绕蜡烛图形态实验组织页面。 [Dash 布局][dash-layout] · [Dash 截图][dash-shot]

| 区域 | 交互与信息分工 |
| --- | --- |
| 左上 **OHLCV and signals** | 显示 K 线、量和形态信号，附图表选项。用户可以在图上选择感兴趣的信号，选区会参与回测输入。 |
| 左中 **Portfolio** | 选择要显示的组合子图，检查订单、交易、组合表现等。按窗口宽度和子图数设置图形高度。 |
| **Stats** | 同一表格列出持有基准、随机策略中位数、主策略和相对随机分布的 Z 分数，可切换未平仓纳入方式与交易/持仓口径。 |
| 下方 **Metric stats** | 下拉选择单项统计，比较主策略、持有基准和随机样本的分布。 |
| 右侧 **Settings** | 折叠分组涵盖行情来源参数、日期范围、入场/出场形态、TA-Lib 阈值、自定义信号与模拟设置。重置按钮还原初始设置。 |

数据、图表配置与表格及指标分布的分工可在布局和回调中对照。 [Dash 布局][dash-layout] · [统计回调][dash-stats] · [指标分布回调][dash-metric]

### 2.3 从筛选到对比

1. 输入 Yahoo Finance 品种，选周期与频率。回调缓存获取结果，把数据与日期写入隐藏状态，切换下游设置时可复用行情。
2. 拖动日期范围，选择入场、出场形态，或按日期补充自定义信号。K 线标记给出候选位置，图上选择的信号可限制模拟范围。
3. 设置方向、手续费、滑点、信号冲突与随机基线参数。模拟回调对齐主策略和随机策略的初始资金，持有基准复用该资金。
4. 在收益、风险和交易统计中挑出异常指标，查看随机分布，再回到图上检查信号。切换指标主要消费已算好的统计，避免为展示另一项指标再次跑回测。 [取数回调][dash-data] · [信号及模拟][dash-sim] · [统计与分布][dash-stats]

Dash 示例的数据来源和表单围绕单一形态研究。源码提供实时联动式试验页，仓库的通用研究入口仍是 Python 与 Notebook。生产中的回测队列、账户监控和订单生命周期需要各自的界面与数据。 [Dash README][dash-readme] · [官方 Usage][usage] · [社区版与 PRO 对照][edition]

## 3. Agent、AI、MCP 与自动化

### 社区版

社区版公开能力是可组合的 Python API、文档、示例 Notebook，以及数据调度与 Telegram。Agent 可编写并运行研究脚本，消费 pandas 表或导出的图形。公开源码版本的项目入口和官方版本对照均未列出社区版原生 MCP、ChatVBT 或 `vbt` CLI。 [pyproject.toml][package] · [版本能力对照][edition] · [Telegram 示例][tg]

### PRO

- **检索与定位**用 `search` 查文档、API、示例和讨论，`find` 聚合指定对象资料，`resolve_refnames` 把别名解析成完整路径，`get_source` 查看安装版本的源码。另有概念映射、技能发现、分页与结果预算。
- **运行与复查**通过 `get_environment` 获得解释器和版本。stdio 提供 `run_code`，使用持久 Jupyter 内核，可在追问中复用数据和组合对象。默认绑定本机的 Streamable HTTP 提供 MCP 工具，文档明确把 `run_code` 限定在 stdio。
- **入口复用**让兼容客户端接 MCP，终端使用 `vbt mcp`，Python 使用 `vbt.mcp`。ChatVBT 在 Python/Notebook 或终端结合检索回答问题，`vbt.interact` 可给支持工具调用的模型提供检索、源码或代码运行能力。
- **过程知识**通过 `list_skills` 与 `get_skill` 提供研究步骤，官方举例包含参数搜索、训练/测试分段、指标预热，以及参数切换时如何处理未平仓位。 [PRO MCP 工具][pro-mcp] · [ChatVBT][pro-chat] · [知识检索][pro-search] · [CLI][pro-cli]

## 4. 对 banbot 的借鉴与取舍

### 4.1 日常研究

1. **先看参数面，再定位交易。** 在现有 `optimize` 页展示双参数热力图，允许切换收益、最大回撤和交易数，其余维度用筛选器固定。点击单元格跳到对应回测详情，保留区间、品种、成本、参数和窗口来源。缺失点标明未跑、失败或样本不足，便于区分。 [参数扫描示例][dmac] · [banbot optimize][ban-opt]
2. **同屏对照实验和基准。** 在现有回测详情加入策略、持有基准或上一可比运行的同轴曲线及指标差值，比较时显式标出时间范围、资金与费用口径。点回撤区间或订单行，把 K 线定位到同一时间片。 [Dash 对比实现][dash-stats] · [banbot 回测详情][ban-bt]
3. **把样本外过程做成可下钻结果。** 在滚动优化结果展示每个窗口的预热区间、训练区间、样本外测试区间、入选参数和测试结果，点窗口查看训练网格。为运行保存可解析配置、版本及数据范围。 [WalkForwardOptimization.ipynb][wfo] · [banbot Web 任务与优化][ban-web]

### 4.2 实盘单节点 UI

1. **首屏聚焦当前账户。** 在现有 `/dash` 放连接状态、行情时间、持仓、挂单、日内权益与风险事件。点击策略、品种、订单时保留账户和时间上下文，下钻到现有 `order`、`perf`、`kline`、`series` 和 `log`。 [banbot 仪表盘路由][ban-dash] · [banbot 实盘 API][ban-web]
2. **共享时间轴与事件关联。** 借用 Portfolio 子图的联动，让成交点打开订单及所属策略，订单记录定位到 K 线、当时的扩展时序和对应日志。明确标记信号时刻、委托时刻和场所实际成交时刻，回放模式显示自身的时钟。 [Portfolio 绘图][pf-plots] · [banbot 仪表盘路由][ban-dash]
3. **区分结算事实与模拟。** 以实际成交和账户状态为实盘视图的数据源；如果引入纸面组合对照，单列模拟余额、未决订单与对账差异。行情停更或连接断开时显示最后更新时间，避免用户误判旧快照。 [PRO Connecting to a broker][pro-broker] · [banbot 执行文档][ban-exec]

### 4.3 Agent 接入

1. **先提供可定位的只读工具。** 让 Agent 查 API、配置字段及 RunSpec 示例，返回安装版本和文档/源码锚点。交易查询带节点、账户、绝对时间范围、分页与结果更新时间，方便回答后回到同一仪表盘条目。 [PRO MCP 工具][pro-mcp] · [banbot 实盘 API][ban-web]
2. **研究工具复用任务队列。** 用结构化输入做预检、提交回测、查询状态、取回指标和成交。以任务 ID 串起参数、阶段、错误及报告链接。重试使用幂等键，长任务返回可轮询状态而非依赖聊天上下文。现有开发 Web 已有任务入库、子进程与进度采集。 [banbot Web 任务][ban-web]
3. **把研究步骤写成可检索说明。** 给 Agent 提供成本口径、预热、样本外验证、时间戳与缺失字段说明。报告用可复查的结果 ID 替代只存在于会话的变量。若另有代码执行需求，将研究环境与含交易凭据的进程分开。 [PRO Agent skills 与运行环境][pro-mcp] · [banbot 执行文档][ban-exec]

### 4.4 不适用之处

- **数组是分析视图。** 借鉴参数和资产维度的标签以及切片体验，保留 banbot 的 `orm.DataSeries.Values map[string]any`、自定义字段类型与 NULL 语义。跨品种对齐时保留缺测与可用时点信息。Dash 内的 yfinance 和 TA-Lib 接法属于示例特定数据路径，banbot 的交易所差异继续由 banexg 封装。 [ArrayWrapper][wrapper] · [Dash 取数][dash-data] · [banbot 数据存储][ban-data]
- **同步回调有规模边界。** 图表筛选适合即时反馈，完整回测和大规模扫描走现有异步任务。Dash 的随机基线是实验参照，依赖随机信号模型、频率和成本假设。用于正式比较时需要固定种子并说明基线口径，样本外结果单独展示。 [Dash 模拟][dash-sim] · [banbot Web 任务][ban-web]
- **模拟记录无法承担实盘订单状态机。** 部分成交、撤单、重连补录、风险限额与失败恢复继续由 banbot 执行层处理。Agent 可查询实盘状态，生产写操作沿现有账户授权与审计路径。PRO 的持续内核适合保留研究上下文，真实订单仍依赖可恢复的执行状态。 [PRO Connecting to a broker][pro-broker] · [banbot 执行文档][ban-exec]

[repo]: https://github.com/polakowo/vectorbt/tree/16eae937db92ce990db544af5ac9434b1b1f4226
[version]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/_version.py
[edition]: https://vectorbt.dev/getting-started/upgrade/#vectorbt-vs-pro
[data]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/data/base.py
[providers]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/data/custom.py
[wrapper]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/base/array_wrapper.py
[factory]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/indicators/factory.py
[pf-flow]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L33-L70
[pf-modes]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L72-L204
[pf-broadcast]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L265-L318
[pf-group]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L331-L387
[pf-signals]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L2306-L2316
[pf-stats]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L624-L770
[pf-plots]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/base.py#L1291-L1498
[pf-nb]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/portfolio/nb.py
[rust]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/rust/README.md
[engine]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/_engine.py
[usage]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/docs/docs/getting-started/usage.md
[dmac]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/examples/BitcoinDMAC.ipynb
[wfo]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/examples/WalkForwardOptimization.ipynb
[updater]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/data/updater.py
[schedule]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/utils/schedule_.py
[tg]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/examples/TelegramSignals.ipynb
[plots]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/generic/plots_builder.py
[fig]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/vectorbt/utils/figure.py
[package]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/pyproject.toml
[jupyter]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/Dockerfile
[dash-readme]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/README.md
[dash-shot]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/assets/screenshot.png
[dash-layout]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/app.py#L184-L896
[dash-data]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/app.py#L915-L976
[dash-sim]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/app.py#L1223-L1345
[dash-stats]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/app.py#L1348-L1515
[dash-metric]: https://github.com/polakowo/vectorbt/blob/16eae937db92ce990db544af5ac9434b1b1f4226/apps/candlestick-patterns/app.py#L1517-L1590
[pro-cv]: https://vectorbt.pro/features/optimization/time-series-cross-validation/
[pro-live]: https://vectorbt.pro/features/backtesting/live-simulation/
[pro-broker]: https://vectorbt.pro/features/backtesting/live-simulation/#connecting-to-a-broker
[pro-cli]: https://vectorbt.pro/features/tooling/workflow-automation/#cli
[pro-mcp]: https://vectorbt.pro/features/ai/mcp-server/
[pro-chat]: https://vectorbt.pro/features/ai/ai-research-assistant/
[pro-search]: https://vectorbt.pro/features/ai/knowledge-search/
[ban-opt]: ../../web/ui/src/routes/(dev)/optimize/+page.svelte
[ban-bt]: ../../web/ui/src/routes/(dev)/backtest/item/+page.svelte
[ban-dash]: ../../web/ui/src/routes/dash/
[ban-web]: ../project/08_entry_opt_web_rpc.md
[ban-exec]: ../project/06_execution.md
[ban-data]: ../project/02_data_storage.md

## 5. 借鉴落地情况与后续工作

核对基准：`proposal.md`、`result-wp1..9.md` 与 2026-12-04 工作区源码（WP 改动尚未提交）。各 WP 均未连接真实账户、真实模型供应商或真实行情库完整联调，下表的「已落地」指代码与测试存在，不代表实盘验证通过。

### 5.1 借鉴点逐条核对

| 借鉴点 | 状态 | 依据 |
| --- | --- | --- |
| 4.1.1 双参数热力图，切换指标，其余维度固定，缺失点分类 | 部分（WP2） | `(dev)/optimize/+page.svelte` 可选 X/Y 轴，切换收益、回撤、成交数，其余参数用下拉固定，区分未采样、失败、样本不足。点击单元格只在页内展开试验明细（原始 JSON），没有跳到带订单和曲线的回测详情，也没有携带区间、品种、成本的跳转上下文 |
| 4.1.2 同屏对照基准与可比运行，回撤/订单定位 K 线 | 部分（WP1） | `/backtest/compare` 与 `web/dev/bt_ext.go` 提供 2 至 8 个任务的输入差异和相对首项的指标差值，口径字段含时间窗、费用、数据源、策略版本。未落地：持有基准曲线（`web/dev`、`opt/reports.go` 中无 buy-and-hold 实现）、「上一可比运行」自动选取、同轴曲线（资产曲线仍是 iframe HTML）、回撤区间或订单行到 K 线的定位（详情页订单行点击打开弹窗） |
| 4.1.3 样本外过程可下钻 | 部分（WP2） | `opt/web_trials.go` 的 `WorkbenchWindow` 含训练/测试区间、入选参数、测试成交数和累计指标，点窗口可把试验表与热力图过滤到该窗口；任务目录保存 `config.yml`。未落地：预热区间未单列，结果中没有 banbot 版本与数据范围戳，测试指标只有累计口径 |
| 4.2.1 首屏聚焦当前账户并保留下钻上下文 | 部分（WP4） | `/dash/board` 有进程、行情新鲜度、执行连通、对账四项状态及更新时间，余额随事件刷新。持仓、在途订单、风险在 `/dash/exec`、`/dash/risk` 而非首屏；无日内权益曲线和风险事件列表；状态链接不带预设筛选（WP4 自述），`lib/dash/context.ts` 不保存时间上下文 |
| 4.2.2 共享时间轴与事件关联 | 未落地（仅原有能力） | `/dash/kline` 原本就能选订单并定位 K 线，`/dash/perf` 有到 K 线的链接。订单到扩展时序和日志的联动、信号/委托/成交三个时刻的标注、回放时钟均未实现，也不在任何 WP 范围内 |
| 4.2.3 区分结算事实与模拟，显示最后更新时间 | 已落地（WP4） | `web/live/status_api.go` 以账本和运行时为源，`dashboardSignal` 带 `updated_ms` 与正常/停滞/异常/未知四态，缺证据字段返回空值，`executionStatus` 带 `mode`、`environment`。纸面组合对照未引入，原文为条件句，相应部分不适用 |
| 4.3.1 可定位的只读工具 | 部分（WP6、WP7） | 开发端有 `get_config_schema`、`get_kb`、`get_strategy_source`、`get_strategy_params`；`web/mcp/registry.go` 的 `Source` 带版本、时区、任务 ID、起止时间、分页游标。实盘 `list_orders` 按账户分页（`before_id`、`limit`）。未落地：文档/源码锚点、RunSpec 示例检索、结果更新时间与节点标识，`list_orders` 无绝对时间范围参数 |
| 4.3.2 研究工具复用任务队列 | 已落地（WP6、WP9） | `backtest_preflight`、`submit_backtest`、`get_task`、`cancel_task`、`compare_backtests`、`submit_optimize`、`get_optimize_trials` 复用 `ormu.Task`，相同幂等键返回原任务，订单和日志分页，错误为阶段/字段/原因结构。边界：stdio 提交的任务依赖宿主进程存活，下载任务无详情页 |
| 4.3.3 研究步骤写成可检索说明 | 已落地（WP8） | `kb/skills/banbot-{research,optimize,live-ops}.md` 经 `list_skills`、`get_skill` 提供，覆盖成本口径、预热、样本外、Unix 毫秒、NULL 含义和任务 ID 引用。未提供代码执行工具，「研究环境与凭据进程分开」因此不适用 |
| 4.4 数组是分析视图 | 不适用（约束已遵守） | `query_series` 原样返回 `Values`，WP6、WP7 测试覆盖自定义字段与 NULL；未引入数组化模型或示例数据路径 |
| 4.4 同步回调有规模边界 | 不适用（约束已遵守） | 回测、网格、优化均走异步任务。随机基线未引入，因此无种子与口径说明需求；`opt/hyper_opt.go` 采样器种子固定为 0 |
| 4.4 模拟记录不承担订单状态机 | 不适用（约束已遵守） | 实盘写操作经 `biz.RemoteCommandService`（幂等、限频、审计），MCP 写工具需幂等键和确认，助手面板丢弃模型给出的确认字段 |

### 5.2 本调研文档待补充

**需要联网复核**

1. 社区版「源码版本 1.2.2」和「可选 Rust 内核」（`rust/README.md`、`_engine.py`）与常见认知的 0.2x 版本线及纯 Numba 实现差距大。需在固定提交上重新确认版本文件、Rust 内核覆盖的操作范围和发布状态，并补 PyPI 发布版本号。
2. 所有 `vectorbt.pro/features/...` 链接和 `vectorbt.dev/getting-started/upgrade/` 锚点是可变页面，未存档。MCP 工具名（`search`、`find`、`resolve_refnames`、`get_source`、`run_code`、`list_skills`）、传输限制和 `vbt` CLI 命令需对照当前文档复核并记录访问日期或存档链接。
3. Dash 应用的行号区间（`app.py#L184-L896` 等）绑定提交，结论可信，但 1.3 节「滑点用成交 bar 最高价」需重读对应代码确认表述准确。
4. 许可证未记录。社区版与 PRO 的许可条款决定能否参考实现细节，需补一行。

**证据不足的论断**

1. PRO 部分全部来自功能页，未运行。`pf.update()` 延续未决订单、逐 bar 与整段结果一致等说法应标为厂商声明。
2. 4.2 节实盘 UI 的三条借鉴，VectorBT 自身没有实盘界面，证据只有 Portfolio 绘图和 PRO 接入建议，属于类推。建议在正文注明，或把这三条的主要依据改指 `ref-nautilus.md`、`ref-lean.md`。
3. 没有任何性能或规模数据（参数组合数、内存占用、单次回调耗时），「同步回调有规模边界」缺少量化支撑。

**遗漏的维度**

1. 记录层：`Records`/`MappedArray`（orders、trades、positions、drawdowns）及其 `stats()`、`plot()`，是「从指标下钻到单笔」的数据基础，正文只在分析行一笔带过。
2. 统计与绘图的可配置性：`StatsBuilderMixin` 的指标注册、过滤和自定义指标，`PlotsBuilderMixin` 的子图注册。这直接对应 banbot 对比页指标列和报告子图的扩展方式。
3. 交易级诊断图：交易盈亏散点、回撤 Top-N 及恢复时长、MAE/MFE（PRO）、持仓时长分布。
4. 信号分析：signals accessor 的间隔、分区、排名统计，以及 `RAND`、`RPROB` 等随机信号生成器的口径（Dash 随机基线的来源）。
5. 收益分析：returns accessor、滚动指标、QuantStats 适配。
6. 可视化组件：`vbt.plotting` 的 Heatmap、Volume（三参数切片滑块）、Gauge、Indicator 等 widget，对三参数以上热力图的交互有直接参考价值。
7. 结果持久化与复现：`save`/`load`、配置对象、PRO 的参数化装饰器与分块缓存。
8. 分组与资金口径：`group_by`、`cash_sharing`、`call_seq` 对参数对比结论的影响，正文只提了一句。

**可深挖的子系统**

1. Dash 应用的状态管理（隐藏 Store、回调依赖图、缓存键），用于评估 banbot 页面「切换指标不重跑」的缓存策略。
2. `rolling_split`/`range_split` 及 PRO `Splitter` 的窗口定义与可视化，对照 banbot 滚动优化的 `review_period`/`run_period`。
3. PRO MCP 的结果预算与分页约定，对照 `web/mcp` 的 `Source.NextCursor`。

### 5.3 仍值得做的功能

| 功能 | 价值 | 是否涉及核心改动 |
| --- | --- | --- |
| 热力图单元格/试验行「以此参数建回测」，跳到带订单与曲线的回测详情，并携带区间、品种、成本 | 高。补齐 4.1.1 的下钻闭环 | 否。前端加 `web/dev` 复用 WP1 提交接口与优化任务的 `config.yml` |
| 回测详情与对比页的持有基准曲线和超额指标 | 高。当前无任何基准参照 | 轻度。可在 `web/dev` 读报告时用已有 K 线计算；若要写入报告则改 `opt/reports.go` |
| 原生资产/回撤曲线替换 iframe，点回撤区间或订单行定位 K 线 | 高。实现 4.1.2 的同轴联动 | 否。前端为主，需报告接口返回资产序列 |
| 滚动优化窗口补预热区间、单窗口测试指标、版本与数据范围戳 | 中 | 轻度。`opt/web_trials.go` 增字段，不改优化行为 |
| 试验与批次的指标分布和参数邻域稳健性（高原/孤峰提示） | 中。降低过拟合选参风险 | 否。基于现有试验表计算 |
| 随机入场基线与 Z 分数，固定种子并标注口径 | 中。需先定义随机模型 | 否，若以内置随机策略加网格批次实现；进入报告口径则涉及 `opt` |
| 交易级诊断：回撤 Top-N 与恢复时长、持仓时长分布、MAE/MFE | 中 | 前两项否；MAE/MFE 需订单记录持仓期极值，涉及 `biz`/`opt` 订单统计 |
| 实盘订单的信号、委托、成交三时刻与延迟标注，订单联动日志和扩展时序 | 中高。实现 4.2.2 | 是。需确认订单模型是否保留三个时间，可能涉及 `ormo` 与 `biz` |
| 总览状态项带筛选跳转，首屏并入持仓、在途订单与日内权益 | 中。WP4 遗留 | 否。日内权益若无现成序列需新增只读快照 |
| MCP 结果补更新时间和节点标识，`list_orders` 支持绝对时间范围，`get_config_schema` 附文档锚点，新增文档检索工具 | 中。补齐 4.3.1 | 否。限于 `web/mcp`、`web/dev`、`web/live` |
| 回测报告头部明示信号 bar、撮合价格与估值价格口径，网格/对比页标注各组资金是否独立 | 低到中。防止误读 | 否。展示层 |
| 纸面组合与实盘对账差异视图 | 低。依赖 dry_run 并行运行 | 是。涉及 `execution` 账本 |
