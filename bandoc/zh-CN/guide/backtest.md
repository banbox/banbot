---
title: "BanBot 回测指南"
---

回测（Backtesting）是在历史数据上模拟运行交易策略，是进行策略优化和评估的重要步骤。BanBot回测引擎有下面特点：

- 事件驱动历史回放；策略逻辑、数据可见性与品种选择仍需自行避免未来信息。
- 支持任意复杂度的时间序列策略，无需修改用于实盘。
- 高性能指标库banta，更快的回测速度。
- 灵活组合不同品种、策略和时间周期；

## 快速开始

### 从WebUI回测
banbot提供了用于回测研究的WebUI，您可以在WebUI中直接编写策略、配置参数并运行回测。

只需编译您的golang项目为可执行文件，然后启动即可运行WebUI：
```bash
go build -o bot
./bot web --datadir /path/to/data
```

侧边栏依次为[策略]、[回测]、数据页面和部署。

您可先在[策略]中编写策略，如果您想要使新修改或添加的策略生效，您需要在右上角点击[编译]按钮（刷新图标）。编译失败时，提示框显示编译输出的前几行（含文件和行号），完整输出在任务中心。

然后在[回测]中配置参数并运行回测。需要设置回测区间（`time_start`、`time_end`）、品种（`pairs`）、策略与周期（`run_policy`）、初始资金（`wallet_amounts`）和单笔金额（`stake_amount`）。行情场所提供公开 K 线时，缺失的部分在回测开始时下载（开启 `bt_no_kline_download` 时除外）。

回测结束后您可进入回测报告页面，查看详细的回测报告。

WebUI 提交的每个回测默认在独立子进程中运行：策略崩溃只让该任务失败，WebUI 继续服务；取消任务会结束对应进程。交易所连不上时，回测改用库中已保存的品种信息和本地 K 线离线运行，不下载缺失数据，任务目录的 `out.log` 会记录一条警告。如需让回测在 WebUI 进程内执行（每个任务约省 0.25 秒，但策略自起 goroutine 中的 panic 会使 WebUI 整个退出），启动前设置环境变量 `BANBOT_BACKTEST_EXECUTOR=inprocess`。

#### 在报告中下钻

- 列表中的回测区间按 UTC 显示，与配置中填写的日期一致；其他时间使用显示时区。完成但没有任何成交的回测标记为**无订单**。没有处理任何 K 线的回测没有结果：报告会说明原因并隐藏指标。
- 收益、风险、胜率和手续费等主要指标的信息图标给出简短解释。收益为整个区间扣除手续费后的净值；年化收益、Sharpe、Sortino 均为年化值，不足一年得出的年化收益会标注为外推。
- 在资产曲线上拖选或输入起止时间，然后打开运行日志、订单或订单分析查看同一时间窗。日志按正文中可识别的回放时间筛选。清除选区可查看完整日志。
- 在概览导出绩效、分组指标，在订单页导出匹配的订单和累计成交，格式均可选 CSV 或 JSON。启用了 `bt_record_signals` 的回测还可从分析页下载模拟成交事件。
- 在订单分析打开「叠加时序字段」，查询本地 K 线扩展列或已注册的自定义时序。数值可以绘图，原始取值表保留 NULL 和字段类型。
- 资产页和对比页提供月度收益、30 日滚动 Sharpe 和日收益分布。对比页可用本地持有基准计算共同 UTC 日末区间的累计超额收益、跟踪误差和信息比率。旧报告缺少逐日权益或成交记录时，页面会显示相应提示。
- 报表按品种自己的交易日统计（A 股的日线按交易日而非 UTC 日，收盘后成交归入当日），金额统一折算为账户基础货币（`base_currency`）。某币种缺少汇率时，对应订单不会按 0 计入，而是被排除并在报告中标注 `fxUnavailable`（指标表 `FX Unavailable`）。Sharpe/Sortino 的年化因子取自市场日历：加密货币等 24x7 市场为 365，单一市场为其每年交易日数（美股约 252，A 股约 243）；混合市场组合取各市场交易日的并集，因子为并集每年的日期数（含 24x7 品种恒为 365）。`detail.json` 的 `annualDays` 给出所用因子，`rejectCounts` 按原因（如 `below_lot`、`no_short`、`insufficient_funds`）统计被拒订单。

### 从命令行回测
在`BanDataDir`环境变量指向目录下打开 `config.local.yml`（或`config.yml`），对重要的回测参数进行配置：

```yaml
markets:
  crypto: {venue: binance, type: linear, kind: perp, quote: USDT}
leverage: 10
time_start: "20251101"
time_end: "20251112"
stake_amount: 30
pairs: [BTC, ETH]
wallet_amounts:
  USDT: 1000
run_policy:
  - engine: time_series
    name: ma:demo
    run_timeframes: [1h]
```

这是回测配置片段；`ma:demo` 必须是程序中已注册的策略，数据库和其他公共设置仍需准备。上面的杠杆值仅是示例，应按实验目标设置。不要将此片段当作 Hub 实时配置，实盘需按[执行指南](./execution.md)单独准备。然后编译并运行：
```bash
go build -o bot
./bot backtest --datadir /path/to/data --out /path/to/report
```

回测完成后，纯时序默认报告在 `<datadir>/backtest/<配置哈希>/`，可用 `--out` 指定目录。配置分层见[配置指南](./configuration.md)。

```bash
bot backtest --datadir /path/to/data --config experiment.yml --timerange 20250101-20250401 --pairs BTC/USDT:USDT
bot backtest --datadir /path/to/data --config experiment.yml --separate
```

`--separate` 仅用于把纯时序的策略条目分别回测；默认一起运行形成组合报告。还可使用 `--timestart` / `--timeend`（后者要求前者）、`--stake-amount`、`--prg`（或用 `--progress-format json` 输出 JSON 行进度，见 [CLI JSON 契约](./cli_json.md)）和 `--bt-strict`；以 `bot backtest --help` 为准，不支持的其他子命令参数不能混用。

## 数据准备与下载限制

普通时序回测可按需补齐 K 线并写入数据库，需可用的数据源和网络。先准备策略周期、`refine_tf` 及预热区间的数据。`bt_no_kline_download: true` 可独立使用，禁止回测隐式下载，静态筛选/周期打分也改用库内数据；它单独开启时可能只使用已有的不完整数据，不是完整性证明。`--net-off` 也不能代替覆盖检查。

更改品种、周期、字段或区间后重新核对数据。未知上市时间的品种在非严格模式可能仅告警；库内已有数据不能证明该数据在历史决策时已可见。严格历史合同见下文。

### 没有行情快照的离线回测 {#offline-master}

非加密场所（股票、期货等）没有公开的市场表，也可以不配置 `venues.<场所>.market_snapshot`：加 `--net-off` 运行回测且场所自己取不到市场表时，市场表由数据库里存储的品种主表合成，规则（价位、数量步长、最小量/额、手数、日历）按 bar 时间取当时的版本。品种要先经过一次联网的市场同步（或 `banbot instrument import-rules`）才有这些事实；只有身份、没有事实的品种（`facts_pending`）会让回测以 `FactsMissing` 失败，错误列出每个品种缺的事实。联网运行仍读场所的市场表。

需要把回测钉在固定的市场表上时导出快照：`banbot tool market-snapshot --venue <场所> --type spot`，把输出的路径和 `sha256` 填到 `venues.<场所>.market_snapshot` 与 `market_snapshot_sha256`。合成的市场表只含主表里的事实，不含适配器私有扩展（期货合约规格、费率/保证金规格）。

## 回测注意事项

### 疑似失真警告 (`distortionWarnings`)

回测不能提前规避的失真，会在结束时汇总进 `detail.json` 顶层的 `distortionWarnings`（无警告为 `[]`；旧文件没有这个键），同时以红色（high）/黄色（medium）/青色（low）醒目行打印在 CLI 汇总里，显示在 `assets.html` 页面顶部横幅，并列在 Web 回测报告概况页的指标上方（advice 类警告显示在 AI 参与块中）。每项：`code`、`severity`（`high`/`medium`/`low`）、`message`（英文）、`messageZh`、`detail`（数字证据）、可选 `suggest`（如 `{"refine_tf":"1m"}`）。阈值是引擎常量（`opt/distortion.go`）。

| code | 严重度 | 触发 | 处置 |
|---|---|---|---|
| `COARSE_BAR_NO_REFINE` | high | 未设 `refine_tf`、主周期大于 1m，且主周期 ≥15m 或有止损/止盈触发；受影响订单（入场 bar 内离场、出口价落在入场 bar 内、止损止盈同 bar 都可触及，以及同一品种同 bar 成交多个止损/限价入场、OCO 入场两侧同 bar 都可触发、同 bar 有入场因资金不足被拒时一起成交的入场——这些成交先后和谁能拿到保证金都由假设路径决定，等需要 bar 内路径假设的订单，去重）占已成交订单（历史订单记录数，分批平仓的子单分别计）的比例 ≥5%（常量 `DistCoarseMinRatio`）且不少于 3 笔（`DistCoarseMinCount`：1～2 笔看不出规律，避免小样本误报） | 先用主周期回测；出现此警告再用 `refine_tf: 1m` 复核。不要预先开启，小周期撮合有明显性能损耗；低于 5% 的零星订单不告警也不给 `suggest` |
| `AUX_CALLBACK_ORDER_DROPPED` | high | 辅助回调（Info/Trades/Depth/Live）里下单却没调用 `ProcessJobOrders`：订单被丢弃，策略交易少于代码所写 | 在回调里调用 `orders.ProcessJobOrders(s)`（顶部 `defer`） |
| `NO_DATA` | high | 本次回测没有处理任何 K 线，不存在结果；0% 收益与各项比率不代表任何结论 | 下载该区间的数据（`banbot kline down` 或 MCP `submit_data_download`），或换到有数据的区间后重跑 |
| `AUX_TF_ORDER_DECISION` | low | 有来自辅助周期回调的订单，已按决策周期撮合 | 仅提示 |
| `UPI_METRIC_ARTIFACT` | high | `upiDaily / upiIntrabar > 20`，或在市时间占比 <5% 且 `upiDaily > 200` | 采用 `upiIntrabar` |
| `EQUITY_DEPLETED_NOT_LIQUIDATED` | high | bar 级权益回撤 ≥90% 却未爆仓 | 检查杠杆与 `bt_liquidation_intrabar`，用 `refine_tf` 复核 |
| `INTRABAR_LIQUIDATION` | high | 账户在 bar 内不利价触发爆仓 | 结果为 -100%，检查杠杆与仓位 |
| `ADVERSE_FALLBACK_WHOLE_BAR` | medium | 入场 bar 缺少可用的 `bt_intrabar_adverse_tf` 周期 K 线（缺失或与该 bar 不吻合），adverse 裁决在这些 bar 上退回整根 bar | 补齐该周期数据，或设 `bt_intrabar_adverse_tf: bar` 明确采用整根 bar |
| `HIGH_TURNOVER_LOW_EDGE` | high | 成交额/初始权益 >100，且毛利 < 手续费+滑点，或手续费+滑点 ≥ 毛利的 80% | 提高单笔优势或降低换手 |
| `CAPACITY_VOLUME_PARTICIPATION` | medium | 有成交超过所在 bar 成交额的 5%（给出最大值、p90、笔数） | 降低规模，或用 `bt_volume_cap_pct` 截断 |
| `ZERO_SLIPPAGE` | medium | `bt_slippage_bps` 为 0 且订单数 >5000 | 设置合理滑点 |
| `REJECT_HEAVY` | low | 拒单数 > 成交订单数的 50%（不含 AI 建议拒绝的开仓）。`insufficient_funds` 同时包含挂单成交时因余额不足被自动取消的订单，引擎目前无法按原因码区分“挂单竞争”与“真正的开仓被拒”，所以只作低级提示 | 可能是预期的挂单竞争（先成交者胜，其余因余额不足取消）；如关心路径依赖再增大本金或降低仓位复核 |
| `LEVERAGE_OVER_LIMIT` | medium | 有订单杠杆高于配置杠杆（通常是策略用 `strat.Leverage` 指定了更高的杠杆） | 配置杠杆并非实际生效杠杆，确认是否有意 |
| `CONCENTRATION` | medium | 订单数 <200，且利润前 3 笔订单或前 3 个 UTC 日占总利润 >60% | 结果不稳健 |
| `NEG_STOP_PARAM` | medium | 止损/止盈阈值为负数，已按绝对值生效（Freqtrade 约定）；0 仍表示关闭 | 修正参数范围 |
| `ADVICE_REPLAY_PARTIAL` | high | 回放的 AI 决策录制没有覆盖整个回测，且 `ai_advice.replay.on_miss` 为 `block`：范围外的开仓全部被跳过 | 缩短回测区间或导出更长的录制，见 [AI 建议](./ai_advice.md) |
| `ADVICE_REPLAY_GAPS` | high | 回放的录制有空档：其中的开仓被拒，策略读取姿态也落空。`detail.entryShare`、`detail.viewShare` 是各占全部开仓与读取的比例，`share` 取较大者 | 检查是提问失败、录制程序未运行，还是记录缺失 |
| `ADVICE_BEFORE_MODEL_CUTOFF` | high | 回放区间早于作答模型的知识截止日期，模型可能已知道结果 | 只回放截止日期之后录下的决策 |
| `ADVICE_NOT_APPLIED` | low | 配置的 `ai_advice.mode` 是 `shadow` 或 `paper`，在回测中不生效：AI 未参与，结果等同于 `off` | 需要回测 AI 决策时用 `replay` |
| `ADVICE_PROPOSALS_IGNORED` | high | 录制中有 AI 开仓提议，但 `ai_advice.propose.enabled` 为 false：均未应用，结果不是录制时的运行 | 打开 `propose.enabled`，见 [AI 建议](./ai_advice.md#propose_replay) |
| `ADVICE_PROPOSAL_MISS` | high | 有开仓提议不在录制中（`on_miss: block`），未开仓：策略、`Facts` 或数据与录制时不同 | 用录制时的策略与数据回放，或重新录制 |
| `ADVICE_PROPOSAL_UNUSED` | medium | 回放时间范围内有录下的提议从未被提问：回测在那些 bar 上的持仓与录制时不同，开仓结果与录制时的运行不一致 | 把结果当作另一次运行看待，见[回放提议](./ai_advice.md#propose_replay) |
| `ADVICE_REVIEW_DIVERGED` | medium | 启用 `ai_advice.review.apply` 时，回放的复核与录制时的运行不一致：开仓没有记录、结果不同或记录从未用到 | 查看 `advice.json` 的 `reviews` |

`bt_volume_cap_pct`（默认 0 关闭）：大于 0 时入场成交量不超过成交 bar 成交额的该百分比（所有入场单，不限于显式 Notional），超出部分不成交，余量低于最小手数按 `below_lot` 拒单。成交额取该 bar 的计价币成交额，无成交额的数据不受限。毛利按 利润+手续费 计，换手按 2×入场名义累计，滑点按 `bt_slippage_bps` 估算。

### 挂单与余额：默认允许挂单超过余额，`bt_reserve_pending_margin` 为可选严格模式

**设计意图（默认）**：挂单离成交较远时不会提交到交易所，只在本地记录，快成交时才提交；因此可以同时挂很多单，哪个先成交算哪个，其余挂单之后由 `StopBars` 自动取消，或成交时因余额不足自动取消。这是默认行为，大多数策略依赖它，不是缺陷。

可选严格模式 `bt_reserve_pending_margin: true`（默认 false，`bt_compat: v0.9` 恒关）让限价/触发入场单按余额提交、余额不足禁止挂单：从下单起占用初始保证金与入场手续费，直到成交（转为持仓保证金）、撤销或过期；扣除其他在途入场单后自由资金不足时下单即被拒，原因码 `insufficient_funds_pending`（进入 `rejectCounts`）。只对保证金品种的限价/触发入场单生效，市价单与现金（全额支付）品种不变。用它可以评估更接近“交易所冻结委托保证金”的容量，但这是更严格的口径，不代表默认结果不可信。它与只影响策略可见余额的 `pending_entry_reserve` 相互独立。

### 订单撮合周期 (`refine_tf`)

默认情况下，BanBot 在策略的 K 线周期（`run_timeframes`）上撮合订单。例如，如果策略在 `1h` 周期上运行，订单的成交价将基于 `1h` K 线进行撮合。然而，这在某些场景下可能与实盘不符，例如：

- **高频波动**：K线价格剧烈波动时，可能同时满足止盈和止损，单个K线丢失了内部细节，banbot为避免偏差，会优先触发止损（仅在同一根撮合 K 线内生效，撮合周期越细，这种偏差越小）。
- **回撤分析**：无法观察到在一个大周期 K 线内部的更细粒度的资金回撤情况。

为了解决这个问题，BanBot 引入了 `refine_tf` 配置项，允许在更小的时间周期上进行订单撮合，以模拟更真实的市场行为。

在 `config.yml` 的 `run_policy` 中为指定的 `job` 添加 `refine_tf`：

```yaml
run_policy:
  - engine: time_series
    name: ma:demo
    run_timeframes: [1h]
    refine_tf: "1m" # 或 4, "3-6"
```

`refine_tf` 支持多种格式：

- **固定周期 (字符串)**: 如 `"1m"`, `"5m"`。直接指定一个精确的撮合周期。
- **相对倍数 (整数)**: 如 `4`。表示将 `run_timeframes` 周期进行 N 等分。例如，`run_timeframes` 为 `1h`，`refine_tf` 为 `4`，则撮合周期为 `15m`。
- **相对倍数范围 (字符串)**: 如 `"3-6"`。程序会自动在范围内选择一个常见的周期。例如，`run_timeframes` 为 `1d`，`refine_tf` 为 `"3-6"`，则会选择 `4h` (24h / 6) 作为撮合周期。

`run_policy` 中的 `refine_tf` 优先；未设置时使用策略自身声明的 `Spec.RefineTF`（`strat.RefineTo("5m")`、`RefineSplit(4)`、`RefineRange(3, 6)`，含义相同）。运行周期为 `1m` 时不细化。无法解析的值会记录错误并回退到主周期。

使用要点：

- 需提前准备撮合周期的 K 线（含预热区间）；`bt_no_kline_download: true` 时不会补下载。
- 某个时刻撮合周期的 K 线尚未到达时，自动回退为主周期撮合。
- 策略周期 bar 收盘时，与它同时结束的最后一根撮合周期 bar 先于策略回调被撮合：该 bar 内的成交和 `StopBars` 到期在回调之前完成，回调看到的挂单状态与不设 `refine_tf` 时一致（`StopBars=1` 的限价单在下一根回调前已到期，可在该回调里重新挂单）。
- 同一时刻收盘的多个周期的回调按从大到小触发：辅助周期（如 5m 策略的 `Ref("", "30m")`）先于同一时刻的策略周期回调，是否设置 `refine_tf` 都一样；唯一的例外是 `refine_tf` 细周期本身，它先撮合（见上一条）。
- 订单回调（`OnOrderChange`）里新建的挂单只用创建时刻（含 `bt_net_cost` 延迟）之后的剩余价格路径撮合，不会成交在回调之前的价格上。
- 在辅助周期（`Ref`/Info 订阅，如 1m）回调里调用 `Enter/Exit` 并 `orders.ProcessJobOrders(s)` 时，该策略在这个品种上的订单会自动改用该辅助周期的 K 线撮合（即便没有配置 `refine_tf`）：成交价取自决策时刻之后的辅助周期 K 线，成交时间与所用价格一致，不会用到决策之后才形成的主周期 K 线的最高/最低/收盘。若决策来自其他品种的辅助序列、本品种没有该细周期 K 线，则订单顺延到下一根主周期 K 线开盘撮合。`bt_compat: v0.9` 不复现旧版这种前视行为，这类策略的结果会比旧结果更保守。
- 撮合粒度更细只减少同一根 K 线内无法判定先后的情况，不等于逐笔成交。
- 多个品种在同一根 K 线收盘后同时开仓时，入场的资金校验按成交时间排序：同一根 K 线里较晚才触发的止盈/平仓释放的保证金，不会提前给 K 线开盘附近成交的其他品种入场使用（受杠杆上限约束的并发持仓数因此不会被虚增）。
- 同样地，其他品种持仓按当根 K 线收盘价计算的浮盈亏、以及现货在同一根 K 线内较晚卖出释放的现金，也不会被 K 线开盘附近成交的入场提前使用；这些入场只使用成交时刻之前已知的收盘价。`bt_compat: v0.9` 同样生效。
- 入场成交后的止盈/止损在其价格路径的真实时间点成交，策略在 `OnOrderChange` 里撤销同 bar 的对侧挂单（如 Buy Stop 与 Sell Stop 的 OCO）不会早于对侧单本应成交的时点；双边先后触发的情形因此会如实双边成交。
- 粗周期 K 线内的合成成交路径不会越出该 K 线的最高价、最低价（开盘小幅反向回调的幅度被夹在 `[最低, 最高]` 内）。
- 下单时限价已穿越当时参考价的限价单（可立即成交）按 taker 费率并计 `bt_slippage_bps` 滑点（不超过限价）成交；仅挂在价外、之后以限价成交的限价单才是 maker。

### 撮合语义

回测按 K 线内的 O→H→L→C 价格路径撮合订单，同一根（主周期或 `refine_tf` 子周期）K 线内的先后顺序按路径判定。

| 订单类型 | 回测行为 |
| --- | --- |
| 限价/市价 | 限价单触及即成交且不加滑点；市价单按 `bt_slippage_bps` 向不利方向偏移 |
| Stop-Limit 入场（`Stop` + `Limit`） | 价格先触及 `Stop` 激活，再按 `Limit` 限价成交或转为挂单；市价止损入场同样加滑点 |
| 本地止损/止盈（`Spec.LocalStopLoss` / `Spec.LocalTakeProfit` 为 `true`） | 不预挂交易所条件单，由本地价格监控触发；回测与实盘都生效 |
| 止损/止盈 | 同一根 K 线内同时命中时止损优先；止损成交不优于开盘跳空价 |
| 多级止盈（`TakeProfits`） | 按入场均价解析每级目标，由近及远逐级部分平仓；某级设置 `MoveSLToBreakeven` 后，剩余仓位止损收紧至不差于入场均价，并在同一根 K 线剩余路径上继续评估后续级 |
| 追踪止损（`CallbackPct` / `ActivationPrice`） | 价格达到激活价后开始跟踪，从最优价回撤 `CallbackPct`% 触发退出；出场标签 `trailing_stop` |
| OCO 组（`OCOGroup`） | 同账户、品种、策略、组名的待入场挂单中，同一根 K 线内按价格路径最早触发的一条成交，其余立即撤销，退出标签 `oco_cancel` |

**bar 内顺序的歧义与 `bt_intrabar_policy`**：粗周期（5m 至 8h）bar 的合成路径按收盘颜色排序（阳线 O→L→H→C，阴线 O→H→L→C），而挂在 bar 之前的 Stop 入场、止盈、止损在决策时并不知道颜色，窄止损配宽止盈的突破策略因此会系统性偏乐观，撮合周期越粗越明显。默认的 `adverse` 做悲观裁决，分辨率由 `bt_intrabar_adverse_tf`（周期 A，默认 `5m`）决定。bar 周期 T 比 A 粗时：在 bar 内入场成交的订单，只要库内首个价格范围包含入场价的 A 周期子 bar 触及其止损（按数据定位，不用合成路径给出的入场时间），就按止损出场（该子 bar 的整个范围视为入场之后发生，出场时刻紧随入场），且先于该子 bar 的止盈；其后的 A 周期子 bar 按真实时序，由库内 A 周期数据决定止损与止盈谁先，入场之前的 A 子 bar 里形成的低点/高点不再计入。只有止损/止盈价落在 bar 范围内的入场 bar 才会读取 A 周期 K 线；缺失的 A 周期 K 线先用对齐 A 边界的完整 1m K 线聚合补齐；仍不完整（或没有 A 子 bar 包含入场价）时退回整根 bar，并在结果中给出 `ADVERSE_FALLBACK_WHOLE_BAR`。T 等于 A 时窗口就是整根 bar；T 比 A 更细时不施加裁决（按 legacy 的颜色顺序：bar 内的歧义小于分辨率），`refine_tf` 细化撮合的 bar 也落在这一档。`bt_intrabar_adverse_tf: bar`（或 `0`）恒用整根 bar；可取任意合法周期，如 `1m`、`15m`。追踪止损同理：窗口触及激活价且同窗口达到止盈价时，按“激活价回撤 `CallbackPct`%”预先武装追踪止损（该窗口触及则先于止盈成交；窗口已触及原有止损时不武装；已持仓订单以整根 bar 为窗口）。只有一个事件的 bar 与已持仓订单不受影响。默认 `adverse`（悲观裁决）；`bt_intrabar_policy: legacy` 或 `bt_compat: v0.9` 为按颜色的旧路径。`detail.json` 以 `intrabarPolicy`、`intrabarAdverseTF` 记录实际生效的裁决。窄止损策略的粗周期结果仍应用 `refine_tf: 1m` 复核。

字段含义和校验见[自定义策略](./strat_custom.md)。滑点只作用于市价类入场、止损止盈出场和强平；限价单不加滑点。

### 数据空洞与退市强平

`bt_gap_bars > 0` 时启用：品种相邻两根 K 线间缺口同时超过 `bt_gap_bars` 个周期和 `bt_gap_min_hours` 小时（默认 48）时，其未平仓订单被强平，退出标签 `data_gap`（有交易日历的品种只数日历内应有而缺失的 bar，休市、夜盘、周末与节假日不算缺口；成交价取缺口前最后收盘价与缺口后首个开盘价中对持仓更不利的一个）；数据已终止的品种按 6 小时的模拟时间巡检，强平标签 `delist`，成交价为最后有效 bar 收盘价再按 `bt_delist_penalty_bps` 向不利方向偏移（两类强平之后还会再加 `bt_slippage_bps`）。仅回测生效，实盘忽略。这两类退出由缺数据引起，不应当作策略信号。

### 连续合约

连续合约品种在回测中按换月表逐段读取各合约日线，策略看到拼接后的连续价格，订单落在真实合约、按原始价成交。换月时旧腿在换月 K 线上按旧合约的原始 K 线正常撮合（涨跌停、停牌与时段生效），新腿在同一根 K 线以新合约开盘价成交；旧腿无法成交时按 `close_retry_bars` 重试。规则与细节见[连续合约 · 换月时的持仓](./continuous_futures.md#roll_policy)，到期保护见[到期保护](./continuous_futures.md#expiry_guard)。


## 高级回测功能

### 超参数优化

超参数优化（Hyper-Optimization）可以自动寻找策略参数的最优组合。详情请参阅 [超参数优化](./hyperopt.md) 文档。

### 滚动回测

滚动回测（Rolling Backtesting）是一种更严谨的回测方法，它将数据分为多个时间窗口，在每个窗口上进行“训练”（参数优化）和“测试”，以模拟策略在不同市场环境下的适应性。详情请参阅 [滚动回测](./roll_btopt.md) 文档。

## 多因子与截面引擎

`bot backtest` 加载一份 `run_policy` 并调度时序、因子或混合引擎。因子回放模式依次取 `--mode weights|events`、`execution.mode`、默认 `events`。根命令 `bot research` 输出成熟标签和诊断。纯因子 weights 是近似数量账本，混合回放必须 events；events 需要 tick/event 或 1m 可观察价格、标准 instrument 单位及风险限制。最新值数据库需显式 data.pit_policy: static-approximation；严格 PIT 需要版本归档/受验证 provider。

因子普通回测输出 `config.yml`、`resolved.json`、`events.jsonl`、`run.json`，以及账户目录的 manifest 和 event/posting Gob。默认根目录为 `<datadir>/backtest/factor`，输出冲突时加编号后缀，也可用 `--out` 选择根路径；以日志打印的实际目录为准。`events.jsonl` 包含 panel/decision/diagnostics/summary 等记录；`run.json` 汇总完成状态。数据尾部标签尚未成熟会计入 `Unresolved`，即使命令未报执行错误也应核对状态和未完成数量。不能仅使用时序 `orders.gob` 判断因子结果。

参见[多因子与截面指南](./factor.md)和因子 API。

## 严格回放与历史覆盖

普通回测（包括优化试验）已采用稳定执行顺序，同一 bar 内多品种使用由时间、品种和 `bt_bar_order_seed`（默认 0）决定的哈希顺序。修改 seed 可检查资金竞争下的顺序敏感性；`bt_legacy_*` 仅用于复现旧版回测结果（见下文“复现旧引擎结果”）；稳定顺序本身不证明无偏或无未来信息。`bt_strict: true` 用于严格历史覆盖校验，不是开启确定性顺序的必要条件，也不会冻结数据库内容。回测任务同时配置 `bt_no_kline_download: true` 和有效的 `historical_coverage`，才启用带覆盖合同的严格历史回放。缺失数据应在运行前准备，不能依赖回放时隐式下载。

`historical_coverage` 记录 `baseline_end_ms`、可选 `historical_result_end_ms`，以及按标的/周期分组的 `bars`、`physical_bars`、`listing_prefixes`。区间使用 `[start_ms, stop_ms)`；baseline 必须晚于回测起点且不晚于终点，result end 位于 baseline 与回测终点之间。不能把当前物理表所有数据直接视为历史时点已授权的覆盖。

严格读取按当前任务的字段、区间和覆盖合同校验，不是整个数据库的只读开关。数据预备、source bootstrap 和回放是不同阶段。刷新品种/订阅会重新准备需求并初始化 loader；不能借刷新绕过授权覆盖去隐式补数据。因子 provider 还必须满足归档版本与可见性/PIT 合同，K 线的开关不能代替因子数据证明。

### 复现旧引擎结果（`bt_compat`）

需要让新构建复现 v0.9.x 时序引擎的结果时，设置预设：

```yaml
bt_compat: v0.9
bt_strict: true               # 严格历史回放（可选）
bt_no_kline_download: true
```

`bt_compat: v0.9` 复现 v0.9.7 的回测，一次打开六项：`bt_legacy_exit_price`（出场按未取整的模拟成交价入账；v0.9.x 只把入场价取整到价格 tick，默认出场也取整）、`bt_legacy_open_equity`（权益曲线按“余额 + 各未平订单利润”计，重复扣除一次未平订单的入场费；默认用账本权益）、`bt_legacy_stability`（`detail.json` 的 `stability` 沿用 v0.9.x 的归一化系数笔误）、`bt_legacy_tf_score`（只有一个 `run_timeframes` 的固定品种池也按 K 线质量分数剔除品种，见 [配置](./configuration.md) 的 `min_tf_score`；默认这种固定池保留全部品种）、`bt_legacy_date_groups`（报告的日期分组 `dateGrps` 按订单入场时间；默认按出场时间）、`bt_legacy_equity_sampling`（权益曲线在每个 bar 时间的第一根 bar 处理完后采一次，同一 bar 时间的其他品种仍按上一根 bar 的收盘价估值，多品种回测的曲线与回撤因此滞后一根 bar；默认在该 bar 时间的所有 bar 都处理完后采样，按该 bar 时间的收盘价估值）。显式写出的单项键优先于预设，例如 `bt_compat: v0.9` 加 `bt_legacy_exit_price: false` 只保留其余五项。

v0.9.7 的默认值已经包含 hash 同 bar 顺序、新鲜权益、双边对称近似资金费和当前的 bar 内价格路径，所以预设**不**打开 `bt_legacy_intrabar`（v0.4.2 之前的更早路径）、`bt_legacy_order_metrics`、`bt_legacy_approx_funding`、`bt_bar_order: symbol`、`bt_fresh_equity: false`；这些键只用于复现更早的版本，需要时单独设置。已知残余差异（无开关）：资金占用统计 `maxFundOccup`/`maxOccupForPair` 与 v0.9.7 相差约 1%（探针用例 0.87%）。新引擎的可用资金是“账户权益 − 按标记价的保证金”；v0.9.7 的可用资金是旧钱包的 `Available`，保证金每根 bar 重算，并先用未实现盈亏充当保证金、亏损时还会追加保证金，这是旧钱包内部状态的副产物，无法在新引擎里不重写旧钱包而复现，因此不提供开关。订单、权益曲线和其余汇总指标不受影响。旧的 `bt_legacy_wallet_price` 键已删除，由 `bot tool migrate-strategy` 转换配置时移除。

预设也**不**复现 v0.9.x 的一处前视缺陷：在辅助周期回调里下单、订单按主周期整根 K 线的合成路径成交（见上文“订单撮合周期”）。该行为已在所有模式下修正，因此在辅助周期回调里发单的策略，即使开启 `bt_compat: v0.9`，结果也与旧版不同（更保守）。

没有开关的差异（稳定遍历顺序、爆仓以 0 结束、资金费截止到回测结束、带日期的交易规则等）不会被预设撤销；`bt_rules_before_first: earliest` 可近似旧版单一规则。完整的开关与各 `BtFeatureLevel` 差异清单见项目文档 `doc/project/01_foundation.md`。旧版的 `orders.gob`、`detail.json` 和配置快照可被新版直接读取。

## 成本、权益与结果检查

以下为时序回测字段；因子成本见[因子指南](./factor.md)，两套费用模型不能混用。

```yaml
bt_net_cost: 15
bt_slippage_bps: 5
bt_funding_apr: 10
bt_delist_penalty_bps: 20
bt_fresh_equity: true
charge_on_bomb: false
```

这些成本值仅是敏感性实验示例，不是推荐或真实市场估计。`bt_net_cost` 是秒级下单延迟（默认 15），不能代替滑点；`bt_slippage_bps` 为市价、止损/止盈出场和强平成交的单边不利滑点，单位 bp，限价单不加滑点。`bt_delist_penalty_bps` 是退市强平时在基础滑点之外的额外不利 bp；费用可由交易所配置覆盖。

`bt_funding_apr` 是线性合约的近似年化资金费，单位为百分比/年（`10` 即 10%/年），多空对称：正值时多头支付、空头收取，1:1 对冲的净资金费为 0；币本位合约不计。库内资金费只读取结算时间不晚于回测结束时间的记录。若回测数据中存在真实资金费率结算记录（存储表 `funding_rate_8h`，或回放流），则优先按持仓期间跨越的真实结算点计费（入场成交之后、出场成交及之前的结算点，名义价值按结算时最近一根 K 线的收盘价计），不再使用该近似值。`bt_legacy_approx_funding: true` 恢复仅对多头计费的旧口径，只用于复现旧结果。

数据空洞守卫见上文“数据空洞与退市强平”，并检查 `gapExits` / `delistExits` 及对应绝对利润占比。各 `bt_*` 键的默认值见[配置指南](./configuration.md)。

`bt_fresh_equity` 默认开启：权益曲线、日权益、回撤和风险指标使用余额加未平仓订单当下浮盈。现货 base 币已在钱包市值中，不重复加合约浮盈。设为 false 仅用于对比旧缓存浮盈曲线；破产判定仍使用新鲜权益。比较不同构建的报告时应记录此设置和数据版本。

`charge_on_bomb: false` 时，账户强平或权益耗尽正常结束回测，退出码可为 0；最终收益为 −100%、最大回撤 100%、后续权益为 0，不再开仓。`detail.json` 可出现 `liquidated`、`liquidated_at_ms`、`liquidated_symbol`、`liquidated_reason` 和 `liquidated_cause`（`margin_liquidation` / `equity_depleted`）。`liquidationResidual` 是订单明细推算的爆仓后账户价值（初始资金加订单盈亏之和；最终收益被钳为 −100%，所以订单盈亏之和 = `totProfit + liquidationResidual`）：正值表示钳位偏悲观，负值表示账户已为负、钳位偏乐观。`charge_on_bomb: true` 会重置余额继续，相当于追加本金；不可把这种报告当作固定本金结果。

回测中余额不足时，`detail.json` 会出现 `fundShortage`：`entryRejects`（因资金不足取消的入场，不出现在订单列表中）、`entryReduced`（按 `min_open_rate` 缩量开仓），`events` 记录前 1000 条明细。出现这些记录时，结果已受资金约束影响。

### 保证金模式 `margin_mode`

`margin_mode` 取 `cross`（全仓，默认）或 `isolated`（逐仓），只对合约（保证金）品种生效，现货、股票等全额支付品种忽略。优先级：`markets.<标签>.margin_mode` > `accounts.<名>.margin_mode` > 根级 `margin_mode` > `cross`。同一账户同一品种只有一种模式；不支持按单（`Enter`）或按策略切换。

- 全仓：自由资金 = 权益 − 各持仓初始保证金，浮盈可用，爆仓按整个账户判定。
- 只按每根 bar 的收盘价估值的爆仓检测会漏掉粗周期 bar 内的影线爆仓（`refine_tf: 1m` 下可能整仓爆掉而 5m 下不爆）。默认开启的 `bt_liquidation_intrabar` 让每根 bar（含撮合用的细周期 bar）按不利价检测：多头用最低价、空头用最高价，同一时刻处理的各持仓同时取不利价，权益低于维持保证金（逐仓为该持仓自身保证金不足）即按上述规则触发；是保守估计（bar 内入场的持仓也按整根 bar 的不利价计）。`bt_liquidation_intrabar: false` 或 `bt_compat: v0.9` 恢复只看收盘价。
- 逐仓（回测与本地账本）：每个持仓在开仓时从现金预留自己的保证金（成本 / 杠杆；入场手续费计入准入所需资金，成交时从现金扣除）；自由资金 = 现金 − 各持仓预留保证金，**不计浮动盈亏**；单个持仓亏损以其保证金为限，其保证金加浮动盈亏低于其维持保证金（沿用规则集的维持保证金/杠杆分档）时只强平该持仓（`exitTag: liquidation`），账户继续运行；超出保证金的亏损被记回订单盈亏（`info.margin_cap`）。手续费与资金费都从账户现金结算，不占用也不消耗持仓保证金。显式 `Amount` 的入场在两种模式下都受自由资金约束，不足时按 `min_open_rate` 缩量或拒绝。
- 实盘：`prod` 经 banexg 的 `SetMarginMode` 在账户上线时（杠杆之前）设到交易所；交易所不支持切换则启动报错（`cross` 例外，视为交易所默认）。未配置 `margin_mode` 时不触碰交易所设置。`dry_run` 的模拟账户（execution 路径）只模拟全仓，配置 `isolated` 会在启动时报错；要看逐仓结果请用回测。
- 策略里 `Wallet().Available()` 在逐仓下是现金扣预留保证金，在全仓下是权益扣初始保证金；`Wallet().Equity()` 两种模式都是现金加全部浮动盈亏。`s.Wallet().MarginMode()` 返回 `"cross"`、`"isolated"`，全额支付品种返回空串。以 `Wallet().Available()`/`Wallet().Equity()` 定仓或满仓的策略在两种模式下结果会不同。`Wallet().Available()` 默认不计已创建但未成交的入场单（资金在成交时检查并占用，与 v0.9.7 一致）；配置 `pending_entry_reserve: true` 后，这些入场单的初始保证金与入场手续费会从中扣除，同一根 bar 上先后发出的入场不再按同一笔资金定仓。

### 记账模型

规则集与手数、T+N、费用的说明见[交易规则](./trading_rules.md)，报告字段见[回测报告](./reports.md)。

回测对所有市场使用同一套账本，规则来自品种所属市场的规则集（profile）：

- 下单金额（`stake_amount`，基准货币）先按汇率换成品种的结算货币，再按手数/数量步长向下取整；价格、涨跌停与持仓一律用未复权的原始价，策略读到的价格是否复权见[复权](./adjustment.md)。
- 现金品种（股票、现货）用结算货币的已结算现金买入，不自动换汇；保证金品种（合约、外汇）共用账户的自由保证金（权益 − 全额持有品种市值 − 已占用初始保证金）。权益跌到维持保证金时账户强平。
- 账本拒绝的订单带类型化原因（如 `below_lot` 不足一手、`not_sellable` T+1 未到可卖、`no_short` 不可做空、`insufficient_funds`、`fx_unavailable` 缺汇率），写入订单 `Info.Reject` 并在日志中首次以 WARN 给出；按原因汇总的统计见[报告 · 拒单统计](./reports.md#rejects)。
- 手续费逐项记录（佣金、印花税、过户费、交易所费），资金费、隔夜利息与分红单独计入订单盈亏，见订单 `Info.Ledger`；费用汇总见[报告 · 费用明细](./reports.md#fees)。
- 换日、期货逐日盯市、资金费、分红除权/派息、拆股、到期/退市了结由行情与日历数据驱动；缺少汇率或标记价时账户估值报告为不可用，不会按 0 计（见[报告 · 缺少汇率时](./reports.md#fx_unavailable)）；分红与拆股的处理见[公司行为](./corp_actions.md)。跨币种估值的汇率来自 `fx_rates` 或本地已存的该货币对品种价格。

输出文件的完整清单见[报告 · 输出文件](./reports.md#files)。普通时序报告包含 `detail.json`、订单 CSV/Gob 和资产/入场 HTML 等。`orders.csv` 的 `funding` 是近似资金费，`exitFee` 不包含它。写不出最终 `detail.json` 会返回非零错误；无效浮点指标可能为 JSON null，不能视为 0。因子/混合结果使用它们自己的状态、NAV 和账本字段，不能套用所有时序字段。

### 指标的采样单位

比较报告时先检查指标单位，年化与风险指标的采样见[报告 · 采样单位](./reports.md#sampling)。`opt.BTResult.WinRatePct` 是百分数，实盘统计接口的 `winRate` 是 0–1 比例。`CalcExpectancy` 将非负样本计为胜：期望值为胜率×平均盈利−败率×平均亏损绝对值，等于输入样本的算术平均；期望比率为 `(1 + avgWin/avgLoss) × winRate - 1`，无亏损样本时返回 0。

实盘面板传入的是每日收益 `dayProfits`，因此该期望值按日采样，不能标为每笔交易收益。当前 `opt.BTResult` 没有导出 expectancy 字段；不要把实盘面板字段当作所有回测报告的固定输出。因子 weights、events 和研究 IC/标签的结果单位也不同，见[因子指南](./factor.md)。

### 回测 Runtime

普通入口为每次任务创建独立 Runtime、时钟、策略作业及账户执行状态；配置 Snapshot 只读。开发 WebUI 通过工厂创建任务，不应以包级 config/core/btime 状态切换并行回测。嵌入程序须按资源所有权执行 `Close` 后 `Join`；见 Runtime API。
