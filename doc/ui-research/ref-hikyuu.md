# Hikyuu 调研

调研对象为 `fasiondog/hikyuu`。使用 `git clone --depth 1` 克隆到 `/tmp/ref-hikyuu`，
以 `master` 提交 `58c80954a806f82123012c5b719ce8cdfa9c062e`（2026-11-27）为准。
当前界面依据 Qt 布局和事件处理代码还原，官方入门截图展示的是早期版本。行情导入、券商接入及授权插件均为静态核对。
文中的 Hikyuu 路径均相对于该快照根目录。 [源码快照][source] · [官方手册][manual]

## 1. 引擎架构与工作流

### 1.1 数据、计算、交易与组合

| 层 | 实现与职责 | 证据 |
| --- | --- | --- |
| 运行入口 | C++ 实现核心逻辑，pybind11 暴露 Python 对象，Python 层提供加载、绘图和研究工具。 | `hikyuu_pywrap/main.cpp`、`hikyuu/core.py`、`hikyuu/__init__.py` |
| 数据索引 | `StockManager` 装载证券、市场、板块及配置的周期缓存。驱动工厂分别提供基础信息、板块与 K 线数据访问。 | `hikyuu_cpp/hikyuu/StockManager.cpp`、`hikyuu_cpp/hikyuu/data_driver/DataDriverFactory.cpp` |
| 数据查询 | `Stock` 配合 `KQuery` 按索引或日期取 `KData`，查询包含周期和复权方式。 | `hikyuu_cpp/hikyuu/KQuery.h`、`hikyuu_cpp/hikyuu/KData.cpp` |
| 研究计算 | `Indicator` 在行情上下文中组合计算。`Factor`／`FactorSet` 组织因子，`MultiFactor` 支持截面评分和组合。 | `docs/zh/factor.md`、`docs/zh/trade_portfolio/multifactor.rst` |
| 单策略 | `System` 组合环境（EV）、有效条件（CN）、信号（SG）、资金管理（MM）、止损（ST）、止盈（TP）、盈利目标（PG）与滑点（SP）。 | `hikyuu_cpp/hikyuu/trade_sys/system/System.cpp`、`docs/zh/trade_sys/system.rst` |
| 账户与绩效 | `TradeManager` 管现金、持仓、成交和成本。`Performance` 从账户计算指标，结果可转为 DataFrame。 | `docs/zh/trade_manage/TradeManager.rst`、`hikyuu/trade_manage/trade.py` |
| 组合 | `MultiSystem` 用驱动时间轴组织子系统，处理选择、调仓及账户关系。 | `hikyuu_cpp/hikyuu/trade_sys/system/imp/MultiSystem.cpp`、`hikyuu/examples/notebook/010-MultiSystem.ipynb` |

组合的三个模式改变了资金与决策归属。A 由父级汇总信号并统一下单，
B 由父级分配额度、子系统自主交易，C 由子系统直接共享父级账户。
评估子系统贡献前需先确认账户模式，以及看到的是子系统模拟账本还是组合实际归集结果。
当前迁移指南用 `MultiSystem` 承接旧 `Portfolio`／`AllocateFunds` 的用法，
阅读旧示例时以当前迁移章节和实现为准。 [组合迁移指南][strategy-doc]

### 1.2 日常研究与回测

1. 用 `HikyuuTDX` 准备数据源、落盘和预加载设置，也可用 `importdata` 复用配置执行导入。
   研究会话通过 `from hikyuu.interactive import *` 触发 `load_hikyuu()`。
   [快速入门][quickstart] · [交互式入口][interactive]
2. 从 `sm` 选证券，按区间、周期和复权方式取 K 线，再输出指标曲线、截面因子或表格。
   交互层提供 `K/O/C/H/L/A/V` 上下文简写，适合快速探索。脚本和批量研究可显式传入数据上下文。
   [Notebook 索引][notebooks] · [加载代码][loader]
3. 以 `crtTM` 建模拟账户，以 `SG_Flex`、`MM_FixedCount` 等构建 `SYS_Simple`，
   调用 `sys.run(stock, query)`。`System.cpp` 将每根 K 线拆为开盘和收盘两个阶段，
   区分信号计算所用的复权行情和实际价格口径，买卖延迟参数会改变撮合时点。
   [入门示例][overview-nb] · [回测循环][system-code]
4. 回测后从 TM 读成交、持仓和资金序列，以 `sys.plot()` 看成交位置，以 `Performance` 看统计；
   多标的筛查可走 `analysis_sys_list(_multi)`，多因子研究另有评分及组合示例。
   [绘图入口][draw] · [批量分析][analysis] · [多因子示例][mf]

### 1.3 行情与实盘接入

行情采集由桌面工具或 `hikyuu/gui/spot_server.py` 运行。采集器以 FlatBuffers 封装快照，
通过 NNG 的 IPC／TCP 发出，C++ `SpotAgent` 接收后更新行情。历史导入、行情发布和策略运行
各有独立入口。 `dataserver` 提供行情缓存访问，`shmserver` 是另一个面向同机多进程的共享内存入口。
[采集实现][spot] · [C++ 订阅端][spot-agent] · [缓存服务][dataserver] · [共享内存服务][shm]

`StrategyContext` 指定证券、周期和预加载数量。`Strategy.start()` 启动事件循环，
回调可按单证券变化（`on_change`）、整批行情到达（`on_received_spot`）、
日内间隔（`run_daily`）或每日定点（`run_daily_at`）触发。
原始行情通知与按交易时间调度分别配置。文档要求从脚本启动运行时，并提供策略时钟与数据读取方法，
让回放和实盘使用相同的数据可见性口径。 [实盘接口][strategy-doc] · [事件循环][strategy-code]

系统复用入口是 `crt_sys_strategy` 和 `crt_multi_sys_strategy`。单策略适配器将回测 TM 换为
`BrokerTradeManager`，移除回测滑点，向券商适配器读取资产并传递交易请求。
`crtOB` 包装 Python broker，也提供只打印买卖信息的 `TestOrderBroker`。
仓库的 `strategy_demo3.py` 展示第三方 EasyTrader 接线。官方将这些接口定位为实盘对接示例，
券商连接和生产运行能力由接入方承担。 [单策略适配][live-adapter] · [券商接口][broker] · [实盘示例][demo]

## 2. 界面与交互

### 2.1 HikyuuTDX 桌面数据工具

安装入口 `HikyuuTDX` 打开 PySide6 窗口“数据导入工具”。主区域是页签，底部是跨页签的执行日志。
首次使用的路径是选源、选存储、执行导入。预加载和采集有各自的长期运行配置。
导入页内部还有按任务记录的明细区。 [安装入口][entry] · [Qt 布局][ui] · [入门截图][quickstart]

| 页签 | 输入与操作 | 呈现结果 |
| --- | --- | --- |
| 导入设置 | 选 Pytdx 下载或通达信盘后目录，勾选证券类别、K 线周期、分笔／分时、权息、财务和板块，设置各周期首次导入日期。 | 登记导入范围和数据来源。 |
| 存储设置 | 选 HDF5、MySQL 或标注捐赠权益的 ClickHouse，按后端显示目录或连接参数，数据库提供测试连接。 | 将接入配置与实际导入拆开，连接错误可先定位。 |
| 执行导入 | 一次手工执行或启用定时导入，定时区包含执行时间。 | 显示耗时、各数据类型的进度、记录数及异常输出。 |
| 预加载设置 | 按周期开启预加载并设缓存上限，部分低周期可选授权的懒加载。 | 控制研究进程启动时的读取量和内存开销。 |
| 行情采集服务 | 选 QQ／QMT 源、采集间隔和两个执行时间段，可选代理，提供启动按钮。 | 采集线程独立运行，状态和输出可从窗口观察。 |
| 项目捐赠 | 查看捐赠入口和当前授权信息。 | 授权状态和运维配置各有入口。 |

上述页签可在 `MainWindow.ui` 逐项核对。`HikyuuTDX.py` 将导入线程消息路由到进度条、明细和执行日志，
让长任务有即时反馈。源码中的部分结束处理会在报告异常后继续追加“导入完毕”，
对 banbot 而言，任务终止和任务成功应有各自的状态及文案。 [控件定义][ui] · [线程消息处理][ui-events]

### 2.2 Notebook、图形和命令行

- **Notebook 是研究工作区。** Jupyter 的文件树负责打开或下载示例，单元格内依次编写输入、
  执行分析、查看表格和图形。教程按证券、K 线、指标、组合图、账户、系统策略、实时行情和组合回测推进。
  同一任务可复制 Notebook 后换标的或部件，也可从普通 Python 环境执行对应代码。 [教程索引][notebooks] · [Jupyter 页面截图][quickstart]
- **行情图与成交图有不同数据来源。** `kplot` 上方放蜡烛图及主图指标，下方放成交量及副图指标。
  ECharts 的 `sysplot` 从 TM 成交列表把 B／S 标记叠到对应 K 线上；`SignalBase.plot` 提供独立的信号观察入口。
  这两个入口对应“策略何时发出信号”和“账户何时实际成交”。 [ECharts 实现][echarts] · [绘图分派][draw]
- **绩效视图逐层展开。** ECharts 版本先展示策略与基准收益曲线，再给收益、回撤、胜率等摘要以及详细统计。
  长序列提供缩放。传统 Matplotlib 后端支持共享时间轴的多子图，并有收益热图等呈现。
  `use_draw_engine` 提供 Matplotlib、ECharts、Bokeh 入口，各后端的可用绘图方法有差异。 [ECharts 绩效][echarts] · [Matplotlib 实现][mpl]
- **CLI 面向数据任务和服务。** 正式安装入口包括 `importdata`、`dataserver` 和 `shmserver`。
  源码另有 `hkushell.py`，其 `server` 命令涉及本机 `hkuserver` 的启停、状态和日志级别。
  能看到本机 HTTP 客户端代码，不能据此确认公开完整的研究 REST API 或交易 Web 控制台。 [安装入口][entry] · [Shell 服务客户端][shell]

在本快照的安装入口、Qt 界面、研究教程和实盘文档中，未发现随仓库交付的浏览器交易控制台。
仓库中可确认的浏览器体验是 Jupyter 编辑器与图表输出。 [快速入门][quickstart] · [实盘接口][strategy-doc]

## 3. Agent、AI、MCP 与自动化

- **可枚举的策略部件。** `PartRegistry` 暴露查找、搜索、工厂创建和 `to_json()` 元数据导出。
  元数据包含名称、类别、来源、版本、标签，以及参数类型、默认值、必填和嵌套部件标识。
  这足以给外部适配器提供部件发现和表单生成的输入。 [Python 注册表绑定][registry]
- **Python 扩展与 Hub。** `register_python_part` 验证部件名称、类型和参数元数据后注册 Python 工厂。
  `HubManager` 兼顾内置部件、本地目录和远程 Git Hub，提供搜索、描述和实例化。部分入口会导入模块或运行构建。
  Hub 是部件分发机制，调用方需自行确定哪些工厂可以执行。 [Python 桥接][bridge] · [Hub 代码][hub] · [Hub 文档][hub-doc]
- **AI 用例是局部替换。** README 用单独替换止盈部件、读取 TM 账户状态及历史回放说明适配思路。
  可由外部程序探索参数或替换部件，并读回结构化绩效与交易记录。仓库未展示随包交付的模型编排、训练环境或工具调用循环。
  [README 的 AI 说明][readme] · [交易结果结构][records]
- **现成自动化接口。** Python 脚本可连起数据查询、部件创建、回测和结果导出。数据导入支持 CLI 和定时任务，
  策略运行时支持调度与行情回调。行情服务走各自的数据接口，`shmserver` 的共享内存实现依赖授权插件。
  [数据导入 CLI][import-cli] · [策略接口][strategy-doc] · [共享内存边界][shm]
- **MCP 调研结论。** 在固定提交的文件名、依赖、安装入口、源码与手册中检索了 MCP、模型 SDK 和工具调用，
  未找到官方 MCP server／client 或工具／资源清单。第三方适配器及未公开插件超出本次核验范围。
  接入点可从 Python API 和 JSON 元数据着手，由外部适配器定义工具协议。 [源码快照][source] · [安装入口][entry] · [注册表绑定][registry]

## 4. 给 banbot 的交互与设计建议

### 4.1 日常研究

1. 在 `web/ui/src/routes/(dev)/backtest/new/+page.svelte` 把标的集、时间区间、周期、数据源、策略版本和参数
   汇成可复用的运行配置。回测详情已有加载配置的入口，可加“复制为新回测”，预填并突出差异项。
   这样能复用 Notebook 同一个实验换一组输入的操作。 [Notebook 示例][overview-nb]
2. 利用现有回测详情的资产图、订单、日志和配置视图，共享时间选区。点一笔成交时定位到对应 K 线，
   在同一侧栏列出触发标签、发单时间、成交时间、价格、数量及费用。存在信号数据时可另叠标记，
   以便解释信号和撮合之间的差异。基准与计算口径可随运行配置保存。 [成交与绩效绘图][echarts]
3. 在 `(dev)/data` 和 `(dev)/backtest` 之间保留导入结果到回测配置的入口。可在提交前展示所选数据的
   覆盖区间、缺口、时区和扩展列，然后在任务详情给出分阶段进度、记录数和失败原因。
   图和导出共用 `orm.DataSeries.Values` 的字段类型及 NULL 语义，允许任意字段成为叠加序列。 [数据工具布局][ui]

### 4.2 实盘单节点 UI

1. 把 `web/ui/src/routes/dash/board/+page.svelte` 用作单节点入口。首屏并列显示行情最近接收时间、
   策略最近一次执行和下一次调度、交易连接与账户同步时间。每项可以独立显示正常、停滞、异常或未知，
   避免行情在线掩盖策略停滞。连接故障可直接跳到该节点的日志。 [采集页][ui] · [调度与回调][strategy-code]
2. 沿用 `dash/strat_job`、`dash/order`、`dash/kline`、`dash/log` 的现有分工，用策略、标的和时间窗串起导航。
   从任务定位到最近发单，从订单定位到图上价格及相关日志。交易状态由节点的运行记录和回报驱动，
   同一事件链能区分产生信号、提交委托、交易所确认和部分／全部成交。 [Hikyuu 成交来源字段][records] · [券商适配][live-adapter]
3. 参考 HikyuuTDX 的操作与进度相邻布局，将节点状态、启停按钮和最近一次操作结果放在同一处。
   启停走节点现有管理接口，明确账户及策略范围。状态页区分暂停新开仓、停止任务和数据连接故障。
   交易所差异继续经 banexg 的统一接口处理。 [桌面事件处理][ui-events]

### 4.3 Agent 接入

1. 从 banbot 现有策略和参数定义衍生只读的目录及描述接口，返回稳定 ID、版本、字段类型、约束和数据要求。
   开发 UI 表单和 Agent 读取同一份定义，避免 Agent 从截图或日志猜参数。 [Hikyuu 注册表绑定][registry]
2. 将回测入口做成结构化的“校验配置 → 提交任务 → 查询状态与结果”。提交返回任务 ID，支持重试去重。
   查询返回错误原因、配置与数据摘要、指标、成交和产物引用。可利用 `web/dev/api_dev.go` 的既有入口，
   先确认工具契约，再让 MCP 成为协议适配层。 [Python 批量分析][analysis] · [账户结果类型][records]
3. 给实盘观察提供独立的只读能力，按节点、策略、标的和时间筛选状态、日志与订单。
   保留调用来源和权限范围，研究任务的身份与节点交易写接口分开授权。 [Hikyuu 行情与交易文档][dataserver] · [策略接口][strategy-doc]

### 4.4 不适用之处

- **数据模型。** Hikyuu 的 `Stock`／`KData`、全局研究上下文和按周期缓存适合它的证券研究流程。
  banbot 有多源任意时序数据，固定 OHLCV、全局标的或隐式复权会丢掉扩展字段和查询语义。
  [K 线查询定义][query] · [banbot 数据模型](../project/02_data_storage.md)
- **市场假设。** 实盘适配工厂中的 SH 市场及日线定时、ECharts 绩效默认的沪深基准都属具体市场口径。
  banbot 应按配置解释交易时钟、周期和基准，保留 Go 引擎现有回放与实盘事件语义。 [实盘适配][live-adapter] · [绩效实现][echarts]
- **生产系统形态。** 本地 Qt 数据工具、依赖特定券商客户端的样例和授权共享内存，均缺少直接替代 SvelteKit
  节点控制台的依据。可借用分工、阶段进度和时间定位，部署与接入边界沿用 banbot 的服务端架构。 [券商示例][demo] · [授权边界][shm]
- **自动化信任边界。** Hub 的动态导入和构建适合可信研究代码。Agent 工具目录应来自已注册能力，
  且通过类型校验调用，避免把远程仓库构建或任意 Python 执行当作常规研究工具。 [Hub 实现][hub] · [Python 注册入口][bridge]

[source]: https://github.com/fasiondog/hikyuu/tree/58c80954a806f82123012c5b719ce8cdfa9c062e
[manual]: https://hikyuu.readthedocs.io/zh-cn/latest/index.html
[quickstart]: https://hikyuu.readthedocs.io/zh-cn/latest/quickstart.html
[strategy-doc]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/strategy.rst
[interactive]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/interactive.py
[loader]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/__init__.py#L244
[notebooks]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/examples/notebook/zh/000-Index.ipynb
[overview-nb]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/examples/notebook/zh/001-overview.ipynb
[system-code]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_cpp/hikyuu/trade_sys/system/System.cpp#L433
[draw]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/draw/drawplot/__init__.py#L92
[analysis]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/analysis/analysis.py#L117
[mf]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/trade_portfolio/mf_example.ipynb
[spot]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/gui/spot_server.py#L169
[spot-agent]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_cpp/hikyuu/global/GlobalSpotAgent.cpp
[dataserver]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/vip/dataserver.rst
[shm]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/vip/shm_server.rst
[strategy-code]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_cpp/hikyuu/strategy/Strategy.cpp#L136
[live-adapter]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_cpp/hikyuu/strategy/RunSystemInStrategy.cpp
[broker]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/trade_manage/broker.py
[demo]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/strategy/strategy_demo3.py
[entry]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/sub_setup.py#L122
[ui]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/gui/data/MainWindow.ui
[ui-events]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/gui/HikyuuTDX.py#L1056
[echarts]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/draw/drawplot/echarts_draw.py#L403
[mpl]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/draw/drawplot/matplotlib_draw.py
[shell]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/shell/cmdserver.py
[registry]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_pywrap/part/_PartRegistry.cpp#L47
[bridge]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/part_bridge.py#L44
[hub]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/hub.py
[hub-doc]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/hub.rst
[readme]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/readme.zh.md#L254
[records]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/docs/zh/trade_manage/record_struct.rst#L79
[import-cli]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu/gui/importdata.py
[query]: https://github.com/fasiondog/hikyuu/blob/58c80954a806f82123012c5b719ce8cdfa9c062e/hikyuu_cpp/hikyuu/KQuery.h

## 5. 借鉴落地情况与后续工作

以本地 `main`（`4b2e533`）核对实现。环境验收与发版见 [proposal §0](proposal.md#0-实施状态总览)。

### 5.1 借鉴点落地对照

| 借鉴点 | 状态 | 依据 |
| --- | --- | --- |
| §2.1 任务终止与成功分开状态和文案 | 已落地 | `web/dev/bt_ext.go`、`service_cancel.go` 区分回测／优化取消和成功，取消报告不可读。下载和导入的统一取消仍缺。 |
| §4.1-1 运行配置复用、「复制为新回测」、突出差异 | 已落地 | `web/ui/src/routes/(dev)/backtest/item/+page.svelte` 可用历史配置新建，`new/+page.svelte` 做 YAML 文本差异，对比页展示输入差异。 |
| §4.1-2 成交定位 K 线并展示标签、时间、价格、数量 | 已落地 | `web/ui/src/routes/(dev)/backtest/item/+page.svelte` 绘制入出场，`web/ui/src/lib/order/OrderLifecycle.svelte` 展示有证据的事件和成交时间、价格、数量并定位 K 线。 |
| §4.1-2 资产图、订单、日志共享时间选区 | 部分 | `web/ui/src/routes/(dev)/backtest/item/+page.svelte` 共享权益、回撤、订单与图表选区，日志仍独立分页。 |
| §4.1-2 信号标记与成交标记分层 | 已落地 | `opt/backtest_signals.go` 可选记录普通时序回测信号和模拟成交，`web/ui/src/lib/backtest/SignalLayers.svelte` 分层开关。混合、因子与优化试验未采集。 |
| §4.1-2 基准与计算口径随运行配置保存 | 部分 | `web/dev/research_report.go` 按已完成任务读取现有行情计算持有基准，`web/dev/bt_ext.go` 提供费用和输入指纹。基准选择及完整指标口径未固化到运行产物。 |
| §4.1-3 数据页到回测配置的入口 | 已落地 | `web/ui/src/routes/(dev)/data/item/+page.svelte` 带品种、周期和窗口建草稿，后端在 `web/dev/research_draft.go`。 |
| §4.1-3 提交前展示覆盖区间、缺口、时区、扩展列 | 部分 | `web/dev/research_coverage.go` 与新建页展示显式时序覆盖、缺口与有效配置。动态／因子覆盖、扩展列与时区的集中呈现仍缺，schema 可经 `web/dev/mcp_tools.go` 单查。 |
| §4.1-3 任务详情分阶段进度、记录数、失败原因 | 部分 | `web/dev/download_task.go` 与 `web/ui/src/routes/(dev)/data/download/+page.svelte` 展示任务状态、进度和错误，统一阶段、记录数和取消状态待补。 |
| §4.1-3 图与导出共用 `Values` 字段类型及 NULL，任意字段可叠加 | 部分 | `web/ui/src/lib/series/SeriesViewer.svelte`、`web/dev/mcp_tools.go` 保留自定义字段、类型与 NULL。回测 K 线任意列叠加待补。 |
| §4.2-1 首屏独立状态项（行情、连接、同步），四态 | 已落地 | `web/live/status_api.go` 与 `web/ui/src/routes/dash/board/+page.svelte` 有四项四态和时间。 |
| §4.2-1 策略最近一次执行与下一次调度 | 已落地 | `web/live/strategy_status.go` 与 `web/ui/src/routes/dash/board/+page.svelte` 显示最近 K 线、停滞和连续交易市场的下根估算。交易时段日历待补。 |
| §4.2-1 故障直接跳到该节点日志 | 已落地 | `web/ui/src/routes/dash/board/+page.svelte` 跳当前节点的日志主题，`web/ui/src/routes/dash/log/+page.svelte` 应用过滤并可下钻执行页。 |
| §4.2-2 用策略、标的、时间窗串起任务→订单→K 线→日志 | 部分 | `web/ui/src/routes/dash/order/+page.svelte` 支持订单 ID 深链，`web/ui/src/lib/order/OrderLifecycle.svelte` 能定位 K 线。任务到订单及日志、时序仍缺连贯的 URL 上下文。 |
| §4.2-2 事件链区分信号、提交、确认、部分／全部成交 | 部分 | `execution/order_lifecycle.go` 提供受理、提交、确认和部分／全部成交，普通时序回测信号见 `biz/backtest_signals.go`。实盘独立信号及部分原始时间未持久化。 |
| §4.2-3 状态、操作按钮、最近操作结果相邻 | 部分 | `web/ui/src/routes/dash/strat_job/+page.svelte` 并列状态与暂停／恢复，历史操作结果在 `web/ui/src/routes/dash/audit/+page.svelte`。 |
| §4.2-3 区分暂停新开仓、停止任务、数据连接故障 | 部分 | `biz/remote_command_job.go` 任务暂停限制新入场，`web/live/status_api.go` 独立报告连接故障，`web/live/lifecycle.go` 观测进程停机。独立的停止任务动作未落地。 |
| §4.2-3 交易所差异经 banexg | 已落地 | `web/live/status_api.go` 使用统一接口和账本，缺失风控字段留空。全仓交易所分支审查待核实。 |
| §4.3-1 只读策略目录与参数描述接口 | 已落地 | `factor/runner/definition_metadata.go` 提供因子稳定 ID、声明版本、类型和数据要求，`web/dev/service_preflight.go`、`mcp_tools.go` 接入目录和参数查询。旧注册的未声明元数据可能缺失。 |
| §4.3-1 UI 表单与 Agent 读同一份定义 | 部分 | `web/ui/src/lib/backtest/FactorParameters.svelte` 与 `web/dev/mcp_tools.go` 共用因子声明，实盘任务复用 `biz/remote_command_job.go`。时序回测的新建参数仍以 YAML 为主。 |
| §4.3-2 校验→提交→查询，任务 ID、重试去重、结构化结果 | 已落地 | `web/dev/service_submit.go`、`mcp_tools.go`、`mcp_research_tasks.go` 共用预检、提交、查询和幂等，返回任务 ID 与结构化错误。 |
| §4.3-3 实盘独立只读能力，来源与权限分离 | 已落地 | `web/live/mcp_tools.go`、`mcp_writes.go` 提供独立鉴权和分级读写，`biz/remote_audit.go` 记录来源。 |
| §3 部件注册表元数据（`PartRegistry.to_json`） | 部分 | `factor/runner/definition_metadata.go` 与 `web/dev/service_preflight.go` 提供策略级注册元数据，部件级目录待补。 |
| §1.1 MultiFactor 评分与组合、子系统贡献口径（proposal D1 引用） | 部分 | `web/live/factor_api.go`、`factor/runner/live_dashboard.go` 和 `web/ui/src/routes/dash/factor/+page.svelte` 展示 Hub 已接受目标、虚拟持仓和配对，子策略贡献账本口径未单列。 |
| §4.4 数据模型、市场假设、生产系统形态 | 未落地 | 固定 OHLCV 与桌面工具按方案 §1 排除，运行数据采用 `orm/series.go` 的 `DataSeries.Values`。 |
| §4.4 自动化信任边界（Hub 动态导入） | 未落地 | Hub 动态导入按 §4.4 排除。`web/dev/agent_api.go`、`mcp_tools.go` 的源码保存和构建受 `--mcp-write` 及路径校验。 |

### 5.2 本调研文档待补充

**遗漏的维度**（本节出现而正文未引用的 Hikyuu 类名未对照快照核实，补充时先确认）

- `Performance` 的统计项清单与口径（年化、回撤、盈亏比的定义），可对照 banbot 报告与对比页指标。
- 参数寻优与滚动：`analysis` 的参数组合评估、`OptimalSelector` 或同类滚动寻优部件未提及，与 WP2 直接相关。
- 交易成本与撮合模型：`TradeCost`、滑点部件、涨跌停和停牌处理、分红除权对账户的影响。
- 截面研究：`MultiFactor` 的标准化、行业中性化、IC 与分组收益等因子评估视图，以及 `Selector`、`AllocateFunds` 的界面呈现，§1 只列了名称。
- 策略运行期的可观测性：日志、异常与断线后的处理、回放与实盘的状态持久化。
- 性能与规模：全市场预加载的内存与耗时、并行回测方式，这决定哪些交互在 banbot 的数据量下可行。
- 文档的时间戳、时区与交易日历处理未写，§4.4 只以「市场假设」带过。

**证据不足或可能过时**

- 全文为静态核对，未运行。§2.1 页签内容来自 `.ui` 文件，运行时的显隐、禁用和授权分支未验证，全文没有当前版本截图。
- §2.1「异常后继续追加导入完毕」只引到 `HikyuuTDX.py#L1056` 一处，未说明触发条件，应补具体分支或降级为「疑似」。
- §2.2 ECharts 绩效视图「先曲线后摘要再明细」是按代码顺序推断的，未渲染确认；三套绘图后端的方法差异没有列出。
- §3 `PartRegistry` 元数据字段取自绑定代码，未给出一份真实 `to_json()` 输出样例。
- §3「未找到官方 MCP」只对应 2026-11-27 的单一提交，且排除了第三方与授权插件；Hikyuu 更新频繁，结论有时效。
- ClickHouse、懒加载、`dataserver`、`shmserver` 属捐赠／授权功能，文中只读了文档，能力边界未核实。
- §4 的 banbot 侧论断（如「回测详情已有加载配置的入口」）写于各 WP 之前，现状以 §5.1 为准。

**需要联网复核**

- `master` 在 `58c8095` 之后是否新增 MCP、Agent 或 Web 界面，README 的 AI 章节是否有变化。
- 官方手册 `latest` 是否与快照一致（文中 manual、quickstart 链接未固定版本）。
- 是否存在独立的 Hub 仓库、社区 Web 前端或第三方 MCP 适配器。
- 授权插件的公开说明与许可范围。

**可深挖的子系统**

- `System` 的开盘／收盘两阶段与买卖延迟参数：对应 banbot 回测中信号时点与成交时点的可视化。
- `MultiSystem` 三种账户模式的账本结构：对应因子与时序策略共用账户时的贡献归集。
- `Strategy` 的时钟抽象与回放／实盘同口径数据可见性。
- `Performance` 与 `TradeRecord` 字段（成交来源、计划价与实际价）：对应订单事件链。
- `HubManager` 的部件描述格式，可作为策略目录字段设计的参照。

### 5.3 仍值得做的功能

| 功能 | 价值 | 是否涉及核心改动 |
| --- | --- | --- |
| 串联任务→订单→K 线→日志与扩展时序，保留策略、标的和窗口 | 高。`dash/board` 已带日志主题，`web/ui/src/lib/order/OrderLifecycle.svelte` 已能定位详情内 K 线 | 否，前端与只读查询参数 |
| 预检扩大到动态、因子覆盖和扩展列 | 高。`web/dev/research_coverage.go` 已支持显式时序，数据详情可新建回测 | 部分，取决于动态品种和因子数据身份 |
| 补实盘独立信号及原始确认、改单与分拆时间 | 高。`execution/order_lifecycle.go` 已提供可读账本证据，变更提示已接入 `web/live/events_ws.go` | 是 |
| 扩展信号观测到混合、因子或优化试验 | 中高。普通时序回测已由 `opt/backtest_signals.go` 分层采集 | 是 |
| 时序回测的声明驱动表单与策略目录完整度 | 中高。因子表单已在 `web/ui/src/lib/backtest/FactorParameters.svelte` 落地 | 部分，需要时序元数据时涉及核心 |
| 日志共享权益与订单选区 | 中。`web/ui/src/routes/(dev)/backtest/item/+page.svelte` 已联动权益、回撤、订单和 K 线 | 否 |
| 策略进度支持交易时段日历 | 中。`web/live/strategy_status.go` 已显示连续交易市场最近与预计下一根 K 线 | 部分，需要交易日历来源 |
| 数据下载／导入补阶段、记录数和取消态 | 中。`web/dev/download_task.go` 已提供详情、进度与失败原因 | 部分，涉及任务状态与采集 |
| 固化基准选择与指标口径 | 中。`web/dev/research_report.go` 已提供按窗口计算的持有基准 | 部分，涉及报告产物 |
| 字段级配置差异（替代首尾行文本对比） | 低到中 | 否。前端解析 YAML 后比较 |
| 最近一次操作结果显示在操作按钮旁 | 低到中 | 否。复用审计查询 |
| 回测详情 K 线叠加任意 `Values` 字段 | 中。发挥任意时序能力 | 否。前端复用 `query_series`，保持类型与 NULL |
