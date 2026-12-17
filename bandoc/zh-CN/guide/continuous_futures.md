---
title: "连续合约与自动移仓"
---

定期期货合约会到期，单个合约的历史太短，无法直接用于指标计算。banbot 让策略运行在**连续合约**上：K 线、指标和信号来自按换月表拼接并复权的价格序列，订单和持仓落在当前生效的真实合约上，换月时由框架按策略的移仓策略处理持仓。

## 基本概念

- **连续合约**：品种目录中 `Combined` 为真、类型为期货并带有品种代码 `Product` 的品种（由行情场所的品种表提供）。它自己没有 K 线，读取时按换月表逐段取各真实合约的 K 线拼接。
- **换月表**：记录连续合约在每个时间段交易哪一个真实合约，以及拼接所需的价格因子。
- **信号与成交分离**：策略任务（`job`）绑定连续合约，看到的价格按 `markets.<label>.adjust` [复权](./adjustment.md)；订单、持仓、成交、手续费与账本都在真实合约上，使用原始价。撮合用的是当前生效合约未调整的 K 线。

## 选择品种

在市场的品种池里用 `future` producer 选择期货，完整写法见[品种池](./universe.md)：

```yaml
markets:
  cn_future:
    data: tushare
    asset: future
    universe:
      future: {product: ag, mode: main}
```

| 键 | 含义 |
| --- | --- |
| `product` / `products` | 品种代码，单个或列表 |
| `mode` | `main`（默认）：市场目录里有该品种的连续合约时产出连续合约，否则产出当时的主力合约。`chain`：只产出具体的到期合约（按到期日升序，回测按当时已上市的合约重建），从不产出连续合约 |
| `depth` | `chain` 模式只取最近的 N 个合约，0 为全部 |
| `min_days` | `chain` 模式丢弃 N 天内到期的合约 |

直接交易具体到期合约（`chain` 模式或在 `pairs` 中写合约代码）时没有换月，只有[到期保护](#expiry_guard)生效。

## 换月表 {#roll_table}

换月表保存在[因子表](./adjustment.md#factors) `adj_factors` 中：`sid` 为连续合约，`sub_id` 为自 `start_ms` 起交易的真实合约，`factor` 为累计价格因子，`share` 恒为 1。每次换月 `factor` 乘以「旧合约收盘价 ÷ 新合约收盘价」（决策日的收盘价），拼接缺口由此按比例抹平。

换月规则在 `markets.<label>.roll` 配置：

| 键 | 默认 | 含义 |
| --- | --- | --- |
| `rule` | `lead` | `lead`：另一合约在成交量**和**持仓量上都严格领先，连续 `lead_days` 个交易日后切换；不会切回更早到期的合约；持有的合约到期或停牌时立即替换。`calendar`：交易第 `rank` 近的未到期合约。`venue`：跟随场所公布的主力合约 |
| `rank` | 1 | 1 = 主力/最近月，2 = 次主力/次近月，依此类推；`rank >= 2` 时按日决定 |
| `lead_days` | 1 | `lead` 规则的确认交易日数 |
| `expiry_days` | 0 | 大于 0 时，持有的合约距到期不足 N 个交易日也换月（换到到期更晚的最优合约） |
| `guard_days` | 1 | 到期保护的交易日数，负数关闭，见[到期保护](#expiry_guard) |
| `close_retry_bars` | 5 | 旧合约平仓无法成交时的重试 K 线数（回测与实盘共用），负数不重试，见[换月时的持仓](#roll_policy) |
| `on_close_fail` | `hold` | 仅实盘：重试用尽后 `hold` 保持持仓并停止自动移仓，`retry_next_session` 在下一交易日再给一轮重试 |

**没有前视**：D 日收盘后做出的决定在 D+1 交易日的第一个时段生效。有夜盘的日历在前一晚的夜盘开始时生效；只有日盘的日历在下一交易日的本地零点生效；全天候市场在下一个 UTC 零点生效。交易日与时段见[交易日历与时段](./calendar_sessions.md)。

**换月表的生成**：

- `lead` 与 `calendar` 由本地已保存的各合约日线（成交量、持仓量）推导，因此需要下载该品种各到期合约的日线。回测与 `bot kline down` 在合约 K 线下载完成后自动增量推导。
- 实盘/模拟盘由行情进程负责：每个交易日收盘 10 分钟后，补齐各活跃合约当日的日线再追加换月表；到下一次开盘前 1 分钟仍有合约缺数据时，带告警照常同步。进程重启后在预热之前先补齐。
- 换月表只追加，已保存的点不会被改写；与已保存的点冲突的结果只在日志中报告。
- 连续合约的换月表引用的真实合约必须都在品种目录中，否则读取 K 线时报错。

可用 `bot kline adj-export --out <目录> --pairs <连续合约代码>` 导出换月表（合约代码、日期、因子）核对。

## 换月时的持仓 {#roll_policy}

换月发生时，框架先把映射切到新合约、按价格比换算策略的止损/止盈与挂单价位，再按 `run_policy[].roll` 处理持仓，然后向策略投递 `EvtContractRoll`，最后（`pre` 复权下）重放预热窗口，见[复权 · 重锚](./adjustment.md#reanchor)。回测、模拟盘与实盘使用同一个处理函数。

| `roll` | 行为 |
| --- | --- |
| `auto`（默认） | 以退出标签 `roll` 平掉旧合约上的订单，再在新合约上按相同方向、数量和入场标签重新开仓，止损/止盈按价格比换算。两腿都计手续费，平今/平昨按规则集处理。旧合约上尚未成交的入场单被撤销，不会在新合约重挂 |
| `close_only` | 只以标签 `roll` 平掉旧合约，是否重新入场由策略决定 |
| `manual` | 框架只更新映射并投递 `EvtContractRoll`，订单留在旧合约上，由策略自行移仓 |

`auto` 的细节：

- 总是先平旧腿再开新腿，新腿等旧腿平掉后才下达，不会出现两个合约同时持仓。
- 新腿走正常的下单准入（手数、最小数量、涨跌停、资金，见[交易规则](./trading_rules.md)）。被拒时策略收到带原入场标签的 `EvtOrderRejected`，旧腿保持已平，该品种此时空仓。

## 到期保护 {#expiry_guard}

任何有持仓的定期期货合约（不含连续合约本身），当剩余交易日数不超过 `guard_days`（全天候市场按自然日）时，以市价平仓，退出标签 `expiry_guard`，不会留到实物交割。它覆盖三种情况：策略直接交易到期合约、移仓策略为 `manual` 或换月表缺失。使用 `auto` 时通常由换月表（`expiry_days`）更早移仓。现金交割的合约如果仍持有到期，由账本按结算价了结（退出标签 `expiry`），这是最后的兜底。

## 策略接口

| 接口 | 说明 |
| --- | --- |
| `job.Ins` | 连续合约（`job.Ins.Combined` 为真）；`job.Facts().Continuous()` 判断任务是否运行在连续合约上 |
| `job.Facts().Mapped()` | 当前生效的真实合约；非连续合约时即 `job.Ins`；第一根 K 线之前为 `nil` |
| `job.Facts().RollPolicy()` | 策略的移仓策略：`auto` / `manual` / `close_only` |
| `job.Facts().ContractSymbols()` | 任务持有订单的合约代码，当前生效的排在最前 |
| `job.Orders().On(symbol)` | 任务在某个合约上的未平订单 |
| `od.SignalSid()` / `od.SignalSymbol()` | 订单的信号来源，即连续合约；`od.Symbol` 是真实合约。任务按信号来源拥有订单，`Exit` 按它过滤 |
| `EvtContractRoll` | `TradeStrat.OnEvent` 在跨越换月点的那根 K 线之前收到；`evt.Corp`（`*orm.AdjEvent`，`Kind` 为 `orm.AdjEventRoll`）中 `PrevSubIns` / `SubIns` 是旧、新合约，`PriceRatio` 是新合约价 ÷ 旧合约价 |

## 完整示例

以下配置与 `doc/config.yml` 的示例 6（`continuous_future`）一致：

```yaml
name: continuous_future
env: dry_run
markets:
  cn_future:
    data: tushare
    asset: future
    roll: {rule: lead, lead_days: 1, expiry_days: 3, guard_days: 1}
    universe:
      future: {product: ag, mode: main}
venues:
  tushare: {api_key: your-tushare-token}
base_currency: CNY
wallet_amounts: {CNY: 1000000}
stake_amount: 100000
time_start: "20230101"
time_end: "20240101"
run_timeframes: [1d]
run_policy:
  - name: examples:ma_cross
    markets: [cn_future]
    roll: auto   # auto / manual / close_only
    params: {fast: 5, slow: 20}
database:
  url: postgresql://admin:quest@127.0.0.1:8812/qdb?sslmode=disable
```

市场、场所与账户的配置见[多市场配置](./multi_market.md)。策略代码不需要为连续合约做特殊处理：

```go
func Demo(pol *config.RunPolicyConfig) *strat.TradeStrat {
    return &strat.TradeStrat{
        Spec: strat.Spec{
            WarmupNum: 30,
        },
        Handlers: strat.Handlers{
            OnBar: func(job *strat.StratJob) {
                // 指标与信号基于连续合约（拼接、已复权）的 K 线
                if job.Env.Close.Get(0) > ta.SMA(job.Env.Close, 20).Get(0) && job.Orders().Count(strat.Long) == 0 {
                    job.Enter(strat.Long, strat.Tag("ma_up"), strat.Notional(20000))
                }
            },
            OnEvent: func(job *strat.StratJob, evt *strat.Event) {
                switch evt.Kind {
                case strat.EvtContractRoll:
                    // evt.Corp.PrevSubIns / SubIns 是旧、新合约；job.Facts().Mapped() 已是新合约
                    // auto 下框架已平旧开新；manual 下应在此自行移仓
                case strat.EvtOrderRejected:
                    // 新合约一侧被拒（手数/价格限制/资金）：旧合约已平，此时空仓；evt.Reject.Tag 是入场标签
                }
            },
        },
    }
}
```

`manual` 下由策略自己移仓，例如在 `OnBar` 中发现持仓不在当前生效的合约上时先平仓，之后的入场会落在新合约：

```go
OnBar: func(job *strat.StratJob) {
    m := job.Facts().Mapped()
    if m == nil {
        return
    }
    for _, od := range job.Orders().List(strat.Long) {
        if od.Symbol != m.Symbol { // 持仓仍在旧合约上
            job.Exit(strat.Tag("my_roll"))
            return
        }
    }
    // 正常的入场逻辑：新订单落在 job.Facts().Mapped()
},
```

## 回测与实盘

| | 回测 | 实盘 / 模拟盘 |
| --- | --- | --- |
| 行情 | 按换月表逐段读取各合约已保存的 K 线 | 行情进程订阅映射到的真实合约，按换月表把 K 线重标为连续序列；提前订阅即将生效的合约，旧合约在换月 10 分钟后退订 |
| 旧腿平仓 | 在换月 K 线上用旧合约该时刻的原始 K 线正常撮合（涨跌停、停牌、时段都生效），按开盘价加滑点成交 | 先预检再发送：旧合约原始 K 线的 `limit_up`/`limit_down`、场所的涨跌停快照（经 banexg `PriceLimitFetcher`，按交易日缓存）、最新价、停牌与时段；已知封板、停牌或时段外则不下单，记为一次 K 线尝试。限价取可成交价，对齐最小变动价位并限制在涨跌停带内；涨跌停未知则照常发送 |
| 旧腿无法成交（涨跌停封板、停牌、非交易时段、可重试的场所拒绝） | 平仓保持挂起，之后每根 K 线重试，至多 `close_retry_bars` 根，每次推迟策略收到 `EvtRollClose`（`stage=deferred`）；用尽后按旧合约最后价强平并记 WARN，策略收到 `EvtRollClose`（`stage=forced`）与 `EvtOrderRejected`（`evt.Reject.Reason` 为 `roll_close_deferred`）。旧合约在换月 K 线上没有数据时，立即按最后价平仓并记 WARN | 同样每根交易时段内的 K 线重试一次，至多 `close_retry_bars` 根（休市期间不计次）；每次推迟策略收到 `EvtRollClose`（`stage=deferred`）。用尽后持仓保留在旧合约，策略收到 `EvtRollClose`（`stage=failed`）与 `EvtOrderRejected`（`roll_close_failed`），记 ERROR 告警，该仓位不再自动移仓，到期保护仍然生效。不可重试的拒绝（如只减仓被拒、权限不足）立即失败，不占用重试次数 |
| 新腿开仓 | 与旧腿在同一根 K 线以新合约开盘价成交，两腿之间没有空仓 K 线也没有重叠 | 旧腿全部确认平仓后才下达，且只下达一次（命令 ID 幂等，重启不重复）；两腿之间存在一根 K 线以内的敞口空档。旧腿只平掉一部分时，新腿只开已平数量 |
| `manual` 下退出旧合约 | 旧合约不再有新 K 线，策略发出的退出按该合约最后价立即成交 | 按正常订单执行 |
| 重启 | 不适用 | 移仓状态（`pending_close` → `closed_pending_open` → `done`/`failed`）、重试次数与命令 ID 持久化：重启后在任何状态都从原处继续，不会重复平仓或开仓 |

Hub 托管账户同样运行移仓处理。账户的执行品种声明（`execution.instruments`，见[共享账户与 Hub](./execution.md)）必须包含连续合约会用到的各个真实合约：换月表已经引用而账户没有声明的合约会让启动失败，其余未声明的合约只给出告警。

回测报告中，移仓与到期保护产生的订单可按退出标签 `roll`、`expiry_guard`、`expiry` 区分，见[报告](./reports.md)。

## 限制

- 只支持乘法（比例）拼接，不支持 panama/加法复权。
- `venue` 规则没有本地历史推导：实盘在每个交易日收盘后读取数据场所公布的主力合约并追加换月点（场所必须支持合约链，否则记警告并重试）；下载只在换月表为空时按 `lead` 规则播种。场所只公布当前的主力合约，没有历史，无法用于历史回测。
- `rank >= 2` 的换月按日决定。
- 实盘的旧腿与新腿之间存在敞口空档：旧腿确认平仓前持仓仍在旧合约（`job.Facts().Mapped()` 已指向新合约，策略只收到一次 `EvtContractRoll`），确认后才在新合约开仓；封板或停牌期间敞口停留在旧合约。涨跌停预检依赖行情中的 `limit_up`/`limit_down` 或场所快照，两者都没有时按未知处理并照常发送。尚未在真实券商上验证。
- 换月表只追加：规则参数修改后，已保存的换月点不会重算。
- Hub 账户退出订单时按合约与策略选择，不按 `SignalSid` 过滤。
