# 数据、矩阵和产物

## 数据

基础 YAML 和市场快照由 `research init` 复制进私有 `workspace/data`。配置数据库只读账号及本地历史行情。Banbot 的任务 SQLite、市场规则和报告均在该 run 的数据目录。保持严格回测、禁止下载和信号记录。

- 用 MCP `list_symbols` 查实际 SID，`get_data_coverage` 查已登记的范围。范围为空时，用 `query_series` 查实际起止、闭合和字段，也可用下方物理表探针。K 线用 UTC 毫秒和左闭右开窗口。
- 使用 TimescaleDB 的物理表证据时，配置与 YAML 同库的 libpq `PGSERVICE` 或 `PGHOST`、`PGPORT`、`PGDATABASE` 等环境变量。用 `coverage.py START END --sid ID …` 查实体桶。4h/8h 用 1h 来源。加 `--funding` 同时查 `(START, END]` 的实际结算首末时刻和去重条数，按 `funding_rate_8h.end_ms` 计。无记录显示 0。仍需按策略窗口核查结算间隔和缺口。
- 用现有可追溯市场快照。提交首个短跑前，逐一比对所有下单腿、参考腿及候选复验标的的冻结快照条目和所需行情。新增标的应在创建 run 前准备完整快照，核对合约类型、精度、成交限制和费率。缺少原资产时参考转换指南映射。
- 未指定 libpq 连接时，成交和资金费复算通过只读 MCP 的 `query_series` 读取工作区数据源。成交门禁记录 `missing_bar` 并降低等级。资金费结算复算需实际可读的历史结算记录。

## 构建与执行

`build` 使用工作区 go.mod 指定的 Banbot 发布版本或初始化时指定的源码。设置输出 `banbot`，Windows 使用 `banbot.exe`。MCP `get_strategy_source` 返回 digest，`save_strategy_source` 接收相对路径、完整内容和该 digest。构建后重新连接工作区新二进制。矩阵和复验推进会比较运行进程与工作区目标的 SHA-256，摘要不同时返回 `binary` 阶段错误。

一次构建只跟踪真实进程 ID。编译或回测修复改变二进制时，保留已有试验 JSON 和引擎原始报告，从新的 run 重跑。仅配置错误时局部修复，记录错误与配置差异。

接续时先读 `research_status` 的最后动作，再查对应日志、冻结输入和已有 trial。阶段卡住时从退出码和最近的报错找原因。发现期权、盘口等依赖时，按[适配及阻断规则](conversion.md#数据与机制缺口)核对。有可执行的主体时继续转换，提交 `blocked` 时在 note 开头写白名单编号。资产名称不匹配时核对配置市场和本地覆盖。

常规试验用 `research_advance` 提交或查一次任务状态。运行中保持承载调度器的本地 MCP 进程存活。连接提前关闭时，先查已记录的任务 ID 和日志。已运行任务由原调度器的恢复规则处理。

## 试验协议

冻结时间窗前，分别记录物理覆盖端点、可用连续区间和实际选用窗。遇到断档、资金费或参考腿缺失时，注明受影响的品种与周期。试验主动选短窗时记录原因，使后续会话能判断延长窗口是否可行。

短窗 probe 位于训练窗内。先查预热、K 线和资金费覆盖，按 `train_months` 和 `holdout_months` 选择按时间顺序且不相交的窗口。启动 optimize 后提交 `train_start`、`train_end`、`holdout_start`、`holdout_end`、`skipped_timeframes`（周期到原因）及 `visibility_sources`。首个 screen 冻结这些字段。数据不足时用可核验的窗口，并在报告列出覆盖缺口、实际天数和置信度。记录策略声明的真实默认、类型、范围、单位及约束。使用适配默认值时，同步记录其来源假设及敏感性区间。样本、费用、钱包、年化、报告开关独立固定。

完整的 `experiment.json` 示例，展示提交主留出前的内容。

```json
{
  "train_start": "2024-01-01T00:00:00Z",
  "train_end": "2025-01-01T00:00:00Z",
  "holdout_start": "2025-01-01T00:00:00Z",
  "holdout_end": "2025-07-01T00:00:00Z",
  "skipped_timeframes": {"1d": "日线无法保留源策略的日内入场时段"},
  "visibility_sources": [],
  "selected_timeframe": "15m",
  "selection_reason": "15m 默认组的训练 UPI 为 1.6，四个子区段均为正，闭仓 180 笔。",
  "frozen_trial": "tune-1",
  "parameter_grid": {"0:period": [8, 10, 12, 14, 16]}
}
```

| 字段 | 写入与冻结时点 |
| --- | --- |
| `train_start`、`train_end`、`holdout_start`、`holdout_end` | 核对覆盖后、首次 `screen` 前写入，首次 `screen` 冻结。 |
| `skipped_timeframes` | 首次 `screen` 前填写排除周期及原因，首次 `screen` 冻结。 |
| `visibility_sources` | 首次 `screen` 前填写需记录可见时刻的不同来源名，无额外来源时用空数组。首次 `screen` 冻结。 |
| `selected_timeframe`、`selection_reason` | 完成全部可用周期的默认筛选后写入，首次 `tune` 冻结。 |
| `frozen_trial` | 完成训练比较后、提交主留出前写入，首个 `holdout` 冻结。 |
| `parameter_grid` | 邻域试验前声明各轴的离散值，用于审计相邻档位。 |

用 `research_plan` 的 `plan` 参数或 `banbot research plan RUN_DIR PLAN.json` 提交 JSON 对象。用 `experiment` 更新计划，用 `trials` 提交显式试验。每行以 `id`、`phase`、`config` 声明一次试验。配置覆盖按基础配置、试验配置顺序加载。时间用显式 RFC 3339 UTC，数据库及快照留在私有基础配置。示例为单行骨架。

```json
{"trials":[
  {
    "id": "screen-15m",
    "phase": "screen",
    "config": {
      "time_start": "2024-01-01T00:00:00Z",
      "time_end": "2025-01-01T00:00:00Z",
      "pairs": ["BTC/USDT:USDT"],
      "run_policy": [
        {"name": "ResearchStrategy", "run_timeframes": ["15m"]}
      ]
    }
  }
]}
```

用 `trials` 提交 probe。省略 `bt_slippage_bps` 时使用协议的 `probe_slippage_bps`。用 `tuning` 按试验 ID 生成调参行，值为逐 policy 的参数覆盖数组，例如 `{"tune-1":[{"period":12}]}`。先完成默认筛选并记录选中周期，完成调参后再写冻结 trial，设置 `holdout: true` 与可选的 `prefix_end` 生成后续试验。

1. `screen` 用同一训练窗、品种和执行设置。省略 `params`，由策略工厂给默认值。完成所有可用周期后写 `selected_timeframe` 和 `selection_reason`。
2. `tune` 用选定周期和同一训练窗。一次调整少量真实参数，优先影响大的轴。按 `rating.trades_per_group` 估算参数组上限，按 `rating.min_trades` 判断样本置信度。用 `parameter_grid` 声明各数值轴的局部离散值，例如 `{"0:range_end_min":[135,140,145,150,155]}`，其中 `0` 是 policy 下标。围绕冻结组固定其他参数，逐轴检查 `rating.neighbor_steps` 指定的档位。双侧有证据且目标指标均为正才算稳。缺档、缺少预先定义的步长或边界只有单侧时标未证实。非正或未定义的已测试邻居计为不稳。细查训练日权益子窗、回撤及单笔集中度。
3. 写 `frozen_trial`，指向选定周期已完成的 `screen` 或 `tune`。同一参数、品种和执行设置直接运行 `holdout`。若留出表现差，记录差异，冻结记录继续有效。
4. `stress` 只提高同一留出上的 `bt_slippage_bps`。 `prefix` 只缩短主留出终点。把失败尝试和补跑原因写进报告。

`research_advance` 每次预检并提交一行或轮询一个任务，保存 `trials/<id>.json`。重复调用沿用试验输入、幂等键及已有任务 ID。收到 `running` 或 `timeout` 后可继续调用，`failed` 时查看原任务日志。确认任务终态后，可单独提交 `{"replace_failed":{"id":"旧试验","trial":{"id":"新试验","phase":"原阶段","config":{}}}}` 的规划请求，其中 `config` 填实际补跑配置。原记录进入 `trial_history/`，仍占预算。CLI 用工作区二进制调用 `research advance RUN_DIR`，在前台等待本次任务。

调低预算、关闭 phase 或更换候选周期后，若推进指出计划行与协议冲突，可单独提交 `{"withdraw":{"id":"screen-15m","reason":"当前协议移除该周期"}}`。MCP 把该对象放入 `plan`，CLI 把它作为 `PLAN.json`。撤销要求该行从未提交且无试验记录，只有预检记录时也须按原幂等键恢复。成功后原行与理由进入 `matrix-withdrawals.json`，试验名额释放，ID 可重新规划。重新推进前检查依赖该行的后续计划。

研究包用显式矩阵执行预算内的离散候选，每个试验都有普通回测产物。Banbot 原生 `submit_optimize` / `get_optimize_trials` 支持 TS 网格、采样和滚动窗口，入口见 `bandoc/zh-CN/guide/hyperopt.md` 与 `kb/skills/banbot-optimize_en.md`。其 sampler loss/picker 排序与完整日权益 UPI 需分辨，试验快照也可能缺少信号。普通矩阵用 `compare_backtests` 辅助比较，`get_backtest_signals` 读取信号，`compare_backtest_results` 用于同配置的全窗确定性比较。不同终点的截短一致性由 `research_audit` 核对。

短跑第一笔成交前，用生效配置和账户初始权益回执核对冻结的钱包币种、初始权益与杠杆。若策略以权益为定仓或风控基数，再复算首笔下单量。发现模板默认覆盖冻结值时，归档旧结果，更正配置并从 probe 重跑。

### 默认周期筛选

完成 probe 和行情覆盖检查后，启动 optimize，提交含 `experiment` 与 `screen: true` 的计划。提前在 `skipped_timeframes` 写明物理撮合或时段不兼容的原因。生成器复用已有 screen 或 probe 配置，去掉显式参数。probe 缩减了品种或执行设置时，用 `base` 指定完整试验配置。先核对训练品种、参考腿与费用覆盖。

推进筛选试验后，用 `research_summary` 或 `banbot research summary RUN_DIR` 读取全训练窗指标、集中度和四段重基 UPI。四段用于比较训练试验。用 `summary --registered RUN_DIR...` 按 run ID 汇总已登记指标。根据目标值、区段、订单支撑及策略时钟写 `selection_reason`，再提交调参矩阵。

## 冻结复验

主留出完成且 optimize 仍在 running 时，按覆盖和协议的 `revalidation_min` 选择额外 walk-forward 窗口。优先选择后续窗口或本地有覆盖的不同品种。每窗按 `holdout_months` 和 `rating.min_trades` 衡量样本。相同品种的窗口与训练、主留出及其他复验互不重叠。冻结参数、周期及成本设置沿用主留出。历史回溯窗口标明时间方向，同期跨品种窗口注明可能相关。报告逐窗列品种、起止、收益、交易数和 UPI，给出 UPI 中位数与最差值，标明负值、未定义值和低样本窗。最差窗口为非正时判稳定性未通过。合格窗口不足时，列出已执行窗口及覆盖限制，稳定性标低置信。

用 `research_revalidate` 的 `plan` 或 `banbot research revalidate RUN_DIR PLAN.json` 登记。省略计划参数时推进一次。补跑使用原计划和任务 ID。复验在原工作区执行，产物记入 `revalidation/trials/`。

以下示例假定主留出 ID 为 `holdout`，冻结市场快照含所示两个品种。复验记录包含计划与主留出绑定摘要。

```json
{
  "primary_trial": "holdout",
  "windows": [
    {
      "id": "btc-later",
      "pairs": ["BTC/USDT:USDT"],
      "time_start": "2025-07-01T00:00:00Z",
      "time_end": "2026-01-01T00:00:00Z"
    },
    {
      "id": "eth-concurrent",
      "pairs": ["ETH/USDT:USDT"],
      "time_start": "2025-01-01T00:00:00Z",
      "time_end": "2025-07-01T00:00:00Z"
    }
  ]
}
```

## 成本与 UPI

TS 结果的 `detail.json` 含 `orderNum`、`totProfitPct`、`showDrawDownPct`、`totFee`、`ulcerIndex`、`ulcerPerformanceIndex`、`ulcerSource`、`dailyEquity`。MCP `get_backtest_summary.data.detail` 返回同源报告。组合级使用 `daily_equity`，分组的 `daily_order_equity` 只做归因。UI 是从累计高水位的日净值回撤 RMS（百分点），UPI 是减去年化无风险收益后的 CAGR 除以 UI。引擎用 UTC 日末和起始净值，按 365.2425 天年化，Rf=0。UI=0 时 UPI 为 null，保留负值。爆仓后的零权益依引擎口径保留。定义与边界见 Banbot 源码中的 `doc/ulcer_metrics_sources.md`。

`maxDrawDownPct` / `maxDrawDownIntrabarPct` 是真实最大回撤，用于风险评估；`showDrawDownPct` 是图表降采样点上的回撤，有意用于评估长期整体稳定性；两者用途不同、各自保留、互不替代。

`bt_slippage_bps` 是 market/stop 单边不利滑点，`bt_net_cost` 是执行延迟秒数。在对应策略的 `run_policy` 项内设置 `refine_tf`。短跑从生效策略配置和实际成交使用的物理 bar 核对细化周期、缺档回退与同刻事件顺序。TS `orders.csv` 的 `exitFee` 已剥离单列的 `funding`，`totFee` = 手续费 + 有符号资金费。`bt_funding_apr: 0` 关闭近似费率，历史资金费仍可出现。成本压力应在同配置中改变一个成本因素，并比较实际费用和成交价格。

按 [成交与交付核查](audit.md) 执行通用审计、前缀与滑点对照，再补充策略信号证据。

## 结果文件约定

主要文件随初始化、试验、交付和清理逐步生成。

```text
run_dir/
├── run.json                   # research init 写入运行清单与冻结输入摘要。
├── protocol.json              # 协议、偏离和调整历史。
├── stages.json                # 阶段状态与操作历史。
├── source.md                  # research init 复制并冻结外部策略源文件。
├── conversion.md              # agent 记录转换映射、适配和覆盖证据。
├── compile.log                # agent 将构建诊断保存到此文件。
├── backtest.md                # agent 记录短跑结果及诊断。
├── experiment.json            # 训练、留出和选择协议。
├── matrix.json                # 按顺序执行的试验行。
├── matrix-withdrawals.json    # 有撤销时记录时间、理由与原试验行。
├── trials/                    # 主矩阵任务、输入及摘要。
├── revalidation/              # agent 建立冻结复验目录。
│   ├── plan.json              # agent 填写主留出 ID 及复验窗口。
│   └── trials/                # 冻结复验任务、输入及摘要。
├── audit.json                 # 逐试验审计和前缀、滑点对照。
├── execution-evidence.json    # 主留出成交证据。
├── report-evidence.md         # 报告所链接的核查表。
├── metrics.json               # 主矩阵、冻结复验和偏离。
├── metrics-registration.json  # 验收后的指标与评级。
├── suspicion.json             # 旗标与评级。
├── report.md                  # agent 写入交付报告。
├── pruned.json                # 应用清理时保存的收据。
└── workspace/                 # research init 创建私有 Go 项目。
    ├── strategy.go            # research init 写入模板，agent 实现策略。
    ├── main.go                # research init 写入程序入口。
    ├── build.sh               # research init 写入构建脚本。
    ├── banbot                 # build.sh 成功后发布工作区二进制。
    └── data/                  # research init 创建私有数据目录。
        ├── config.yml         # research init 写入私有基础配置。
        ├── markets.json       # research init 复制冻结市场快照。
        └── backtest/          # Banbot 回测引擎写入试验结果。
```

完成并登记后用 `research_prune_preview` 或 `banbot research prune RUN_DIR` 预览。用 `research_prune` 或加 `--apply` 清理已验证的工作区二进制，并压缩未被报告引用的已审计大型信号及可见性日志。先写待处理收据，再验证摘要和压缩结果，中断后可重新应用。验收支持读取相邻 `.gz` 里的订单、信号和可见性证据。

因子/统计套利的统一引擎输出为 `run/run.json` 和事件/权益记录，口径由执行模式及完整性决定。当前核查器和汇总自动抽取器已验证 TS `detail.json` 及 `orders.csv`。用 TS 底层表达多腿时直接复用该链路。选择统一引擎时要为真实 ledger/NAV 增加适配并验证组合级 UPI 及成交成本证据，不能把权重调仓次数当成真实订单数。

## 匹配持仓时长的随机基准

可选 Python 分析扩展 `random_entry_baseline.py` 接收 UTC 的 Banbot 时序 `orders.csv[.gz]`，以及从只读行情导出的 `symbol,time_ms,open,close` 和可选的 `symbol,time_ms,rate` CSV。资金费时间是实际结算 UTC 毫秒。行情输入须覆盖完整试验窗的整点网格。终止成交用结束时刻前的最后一根 bar 收盘。实际和随机入场使用同一价格网格、单边滑点及订单隐含手续费率。单笔金额按原入场名义额固定，资金费按该额和持仓方向应用；缺失费率不填值并在报告给出覆盖。每笔保留币种、方向、原始交易时长及日内时钟。同一入场时间桶的多笔订单一起平移整天。每个桶独立均匀抽取有可用端点行情的日期，包括原日期。

```sh
python3 -B path/to/random_entry_baseline.py \
  --orders orders.csv --bars ohlc.csv.gz --funding funding.csv.gz \
  --start 2025-01-01T00:00:00Z --end 2025-07-01T00:00:00Z \
  --step-ms 3600000 --cohort-ms 3600000 --slip-bps 2 \
  --draws 9999 --seed 701 --output monte_carlo.json
```

以同网格观察净抵押币盈亏为统计量，输出单侧 `(超过或等于观察值的次数 + 1) / (抽样次数 + 1)`、随机分布分位数、交易数、桶数及可平移日期数。每份抽样和观察账本分别剔除自己的最大正收益一笔或三笔。原始成交盈亏与网格估算的差异应同时披露。该检验的零假设是给定成交方向、大小与持仓时长后，替代入场日期可交换。跨桶串行相关、市场状态、可用余额及复利可能影响解释。随机订单之间可重叠，不能据此推断能以原钱包重放整个组合。记录预处理、输入哈希及种子，并引用 Phipson 与 Smyth（2010，DOI 10.2202/1544-6115.1585）的含观察值计数。

起止必须与 UTC 价格网格对齐。JSON 中 `input_sha256` 对应实际读取的订单、行情及可选资金费文件，压缩输入按原始文件字节计算。记录资金费每个币种的首末结算时刻与缺段，物理覆盖边界可用略宽的只读诊断窗口检查毫秒偏移，盈亏仍按实际结算时刻和 `(入场, 出场]` 纳入。只读端点查询返回无数据时记录缺档，改用较粗网格时让观察与随机使用同一网格。

先冻结候选与检验方案。分别报告主留出、时间不重叠的独立前向窗、成本压力、去最大赢家复算，以及各窗同网格单侧 p 值和实际可平移日期。固定币种迁移组与时间复验分别登记。少笔、缺失档位或资金费、几乎不可平移的结果需标置信度，并分别登记未测、不可评估、未通过。跨窗双正只用于选深验候选。综合判定同时考虑样本量、独立时间窗、成本、赢家集中与预先约定的多重比较口径。

要汇总跨窗与匹配随机入场的联合通过数，按预注册的三段时间窗逐窗登记 UTC 起止、闭仓数、基准与压力净收益及 UPI、去最大赢家净收益、原始及校正后的 p 值。区分流程筛出的探索线索和正式检验。已在窗长、笔数或成本门槛淘汰的候选可以结束复核，随机基准仍登记为未测。订单重排和盈亏重抽样只能说明给定账本的路径敏感度，随机入场要在匹配方向、规模及持仓时长后重估入场日期的价格和费用。
