package config

import (
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// DefAcc is the account key of runs without real accounts (backtests, dry runs).
// 非实盘交易时账户的默认 key（回测、模拟交易）
const DefAcc = "default"

const (
	MinPairCronGapMS = 1800000 // 交易对刷新最小间隔半小时
)

var (
	noExtends = map[string]bool{
		"run_policy":          true,
		"wallet_amounts":      true,
		"fatal_stop":          true,
		"watch_jobs":          true,
		"historical_coverage": true,
	}
)

// Config Is the root configuration structure 是根配置结构体
type Config struct {
	Name                  string                            `yaml:"name,omitempty" mapstructure:"name" doc:"Robot name, used to tell robots apart in notifications." doc_zh:"机器人名称，用于在消息通知中区分不同机器人"`
	Env                   string                            `yaml:"env,omitempty" mapstructure:"env" schema:"default=dry_run enum=prod|test|dry_run" doc:"Run environment: prod (production network), test (testnet), dry_run (simulated live trading)." doc_zh:"运行环境：prod 生产网络，test 测试网络，dry_run 模拟实盘交易"`
	Leverage              float64                           `yaml:"leverage,omitempty" mapstructure:"leverage" schema:"min=0" doc:"Leverage multiple; only margined (contract) markets use it." doc_zh:"杠杆倍数，仅合约市场有效"`
	MarginMode            string                            `yaml:"margin_mode,omitempty" mapstructure:"margin_mode" doc:"Contract margin mode: cross (default) or isolated; accounts.<name>.margin_mode and markets.<label>.margin_mode override it; spot ignores it." doc_zh:"合约保证金模式 cross(全仓,默认)/isolated(逐仓)；可被 accounts.<名>.margin_mode、markets.<标签>.margin_mode 覆盖；现货忽略"` // cross (default) | isolated; accounts.<n>.margin_mode and markets.<m>.margin_mode override it
	LimitVolSecs          int                               `yaml:"limit_vol_secs,omitempty" mapstructure:"limit_vol_secs" schema:"default=10 min=0" doc:"Expiry in seconds of the order-book price taken by volume." doc_zh:"按成交量取订单簿价格的过期时间，单位：秒"`
	PutLimitSecs          int                               `yaml:"put_limit_secs,omitempty" mapstructure:"put_limit_secs" schema:"default=180 min=0" doc:"Only limit orders expected to fill within this many seconds are sent to the venue (ignored by the execution live path)." doc_zh:"在此预期时间内能成交的限价单才提交到交易所，单位：秒（execution 实盘路径忽略）"`
	AccountPullSecs       int                               `yaml:"account_pull_secs,omitempty" mapstructure:"account_pull_secs" schema:"default=60 min=0" doc:"Interval in seconds of the periodic account balance and position refresh." doc_zh:"定期更新账户余额和持仓的间隔秒数"`
	Markets               map[string]*MarketConfig          `yaml:"markets,omitempty" mapstructure:"markets" doc:"Markets of the run, keyed by label (^[a-z][a-z0-9_]*$): where data comes from, where orders go, which rule profile applies." doc_zh:"运行实例的市场，键为标签（^[a-z][a-z0-9_]*$）：行情来源、下单场所、规则 profile"`
	Venues                map[string]map[string]interface{} `yaml:"venues,omitempty" mapstructure:"venues" doc:"Per-venue banexg options keyed by venue id (proxy, fees, timeouts ...); markets.<label>.options overlays them." doc_zh:"按场所 id 的 banexg 参数（代理、费用、超时等）；markets.<标签>.options 叠加其上"`
	BaseCurrency          string                            `yaml:"base_currency,omitempty" mapstructure:"base_currency" doc:"Currency the account is denominated in; derived from the markets quote when all agree." doc_zh:"账户计价币；所有市场 quote 一致时可省略"`
	PeggedCurrencies      []string                          `yaml:"pegged_currencies,omitempty" mapstructure:"pegged_currencies" doc:"Tokens priced 1:1 with base_currency (for example a stablecoin); only base_currency is par otherwise." doc_zh:"与 base_currency 1:1 的币种（如稳定币）；省略时只有 base_currency 视为平价"` // tokens priced 1:1 with base_currency (e.g. a stablecoin); only base_currency is par otherwise
	OdBookTtl             int64                             `yaml:"odbook_ttl,omitempty" mapstructure:"odbook_ttl" schema:"default=500 min=0" doc:"Order-book expiry in milliseconds (ignored by the execution live path)." doc_zh:"订单簿过期时间，单位毫秒（execution 实盘路径忽略）"`
	StopEnterBars         int                               `yaml:"stop_enter_bars,omitempty" mapstructure:"stop_enter_bars" schema:"min=0" doc:"Cancel a limit entry that is still unfilled after this many bars; 0 disables." doc_zh:"限价入场单超过多少个蜡烛未成交则取消入场，0 不启用"`
	ConcurNum             int                               `yaml:"concur_num,omitempty" mapstructure:"concur_num" schema:"default=2 min=0" doc:"Concurrent kline downloads (symbols at once)." doc_zh:"标的K线并发下载数"`
	OrderType             string                            `yaml:"order_type,omitempty" mapstructure:"order_type" doc:"Entry order type: market or limit." doc_zh:"下单类型：market 市价单，limit 限价单"`
	PreFire               float64                           `yaml:"prefire,omitempty" mapstructure:"prefire" schema:"min=0" doc:"Fire the bar early, when this fraction of the bar time is left (0 = at bar close)." doc_zh:"在 bar 即将完成时提前触发的比例，0 表示收盘触发"`
	MarginAddRate         float64                           `yaml:"margin_add_rate,omitempty" mapstructure:"margin_add_rate" schema:"default=0.66" doc:"Deprecated and ignored (no margin is added); a non-default value logs a warning." doc_zh:"已废弃，不追加保证金；非默认值会告警"`
	ChargeOnBomb          bool                              `yaml:"charge_on_bomb,omitempty" mapstructure:"charge_on_bomb" doc:"Backtest: top the wallet up automatically after a liquidation and keep running." doc_zh:"回测爆仓时自动充值继续回测"`
	TakeOverStrat         string                            `yaml:"take_over_strat,omitempty" mapstructure:"take_over_strat" doc:"Live: the strategy that takes over orders the user opened by hand; empty = none." doc_zh:"实盘时接管用户开单的策略，默认为空"`
	CloseOnStuck          int                               `yaml:"close_on_stuck,omitempty" mapstructure:"close_on_stuck" schema:"default=20 min=0" doc:"Live: close every position when no kline arrived for this many minutes." doc_zh:"超时多少分钟未收到K线时自动全部平仓（仅实盘）"`
	StakeAmount           float64                           `yaml:"stake_amount,omitempty" mapstructure:"stake_amount" schema:"min=0" doc:"Default amount per order in base currency; lower priority than stake_pct." doc_zh:"单笔订单默认本金，优先级低于 stake_pct"`
	StakePct              float64                           `yaml:"stake_pct,omitempty" mapstructure:"stake_pct" schema:"min=0" doc:"Amount per order as a percentage of equity (notional); overrides stake_amount." doc_zh:"单笔开单金额占权益的百分比（名义价值）"`
	MaxStakeAmt           float64                           `yaml:"max_stake_amt,omitempty" mapstructure:"max_stake_amt" schema:"min=0" doc:"Upper bound of one order amount; effective only when stake_pct is set." doc_zh:"单笔上限，仅 stake_pct 有值时有效"`
	OpenVolRate           float64                           `yaml:"open_vol_rate,omitempty" mapstructure:"open_vol_rate" schema:"default=1 min=0" doc:"Maximum order quantity as a multiple of the average candle volume when no quantity is given." doc_zh:"未指定数量开单时，最大允许开单数量/平均蜡烛成交量的比值"`
	MinOpenRate           float64                           `yaml:"min_open_rate,omitempty" mapstructure:"min_open_rate" schema:"default=0.5 min=0" doc:"An order is allowed when balance / stake amount is at least this ratio." doc_zh:"余额不足单笔金额时，余额/单笔金额高于此比率允许开单"`
	BTNetCost             float64                           `yaml:"bt_net_cost,omitempty" mapstructure:"bt_net_cost" schema:"default=15 min=0" doc:"Backtest order latency in seconds, usable to simulate slippage." doc_zh:"回测时下单延迟，可用于模拟滑点，单位：秒"`
	BTCompat              string                            `yaml:"bt_compat,omitempty" mapstructure:"bt_compat" schema:"enum=v0.9" doc:"Old-engine equivalence preset: v0.9 reproduces v0.9.7 backtests; it switches on bt_legacy_exit_price, bt_legacy_open_equity, bt_legacy_stability, bt_legacy_tf_score and bt_legacy_date_groups (v0.9.x never rounded exit prices to the tick, counted open entry fees twice in the equity curve, scored stability with a typo, removed the pairs of a fixed pool with a single timeframe by the K-line score and grouped the report Date table by entry time) unless set explicitly." doc_zh:"旧引擎等价预设：v0.9 复现 v0.9.7 的回测，打开 bt_legacy_exit_price（v0.9.x 的出场价从不取整到 tick）、bt_legacy_open_equity（v0.9.x 的权益曲线重复扣除未平订单的入场费）、bt_legacy_stability（v0.9.x 稳定性分数的系数笔误）、bt_legacy_tf_score（v0.9.x 单一周期的固定品种池也按 K 线质量分数剔除品种）与 bt_legacy_date_groups（v0.9.x 报告的日期分组按入场时间）；显式设置的单项优先"`
	BTBarOrder            string                            `yaml:"bt_bar_order,omitempty" mapstructure:"bt_bar_order" schema:"enum=hash|symbol" doc:"Order of symbols due on the same bar: hash (default, neutral priority hash with bt_bar_order_seed) or symbol (ascending, the pre-level-6 order)." doc_zh:"同一根 bar 多品种的处理顺序：hash（默认，配合 bt_bar_order_seed 的中性哈希）/symbol（品种升序，6 级之前的旧顺序）"`
	BTLegacyIntrabar      bool                              `yaml:"bt_legacy_intrabar,omitempty" mapstructure:"bt_legacy_intrabar" doc:"Use the pre-v0.4.2 intra-bar price path (older than the v0.9.x default; not part of bt_compat)." doc_zh:"使用 v0.4.2 之前的 bar 内价格路径（比 v0.9.x 默认路径更早，不属于 bt_compat）"`
	BTLegacyOrderMetrics  bool                              `yaml:"bt_legacy_order_metrics,omitempty" mapstructure:"bt_legacy_order_metrics" doc:"Keep the legacy order drawdown statistics when comparing with historical results." doc_zh:"对比历史结果时保留旧版订单回撤统计"`
	BTLegacyWallet        bool                              `yaml:"bt_legacy_wallet_price,omitempty" mapstructure:"bt_legacy_wallet_price" doc:"Accepted for stored configs; it has no effect (wallet valuation no longer depends on it)." doc_zh:"仅为兼容已存配置而接受；已无效果（钱包估值不再受其影响）"`
	BTNoKlineDownload     bool                              `yaml:"bt_no_kline_download,omitempty" mapstructure:"bt_no_kline_download" doc:"Backtest: forbid implicit kline downloads; strict historical replay additionally needs historical_coverage." doc_zh:"回测是否禁止隐式 K 线下载；严格历史回放还需要 historical_coverage"`
	BTStrict              bool                              `yaml:"bt_strict,omitempty" mapstructure:"bt_strict" doc:"Strict backtest mode (replay coverage / compatible wallet semantics)." doc_zh:"严格回测模式（重放覆盖/兼容钱包语义）"`
	BTRecordSignals       bool                              `yaml:"bt_record_signals,omitempty" mapstructure:"bt_record_signals" doc:"Backtest: record every strategy signal in the report." doc_zh:"回测时记录全部策略信号"`
	BTSlippageBps         float64                           `yaml:"bt_slippage_bps,omitempty" mapstructure:"bt_slippage_bps" schema:"min=0" doc:"Backtest: one-sided adverse slippage in basis points on market and stop fills; 0 = off." doc_zh:"回测市价/止损成交的单边不利滑点（基点），0 关闭"`                                       // 053: one-sided adverse slippage (bp) on market/stop fills in backtests, 0=off
	BTFundingApr          float64                           `yaml:"bt_funding_apr,omitempty" mapstructure:"bt_funding_apr" doc:"Backtest: approximate funding rate of linear contract positions in percent per year (positive: longs pay, shorts receive); 0 = off." doc_zh:"回测线性合约持仓的近似资金费率（年化百分比，正数多头付空头收），0 关闭"` // 055/level 15: bilateral symmetric approximate funding rate for linear contract positions in backtests, percent per year (10 = +10%/y: longs pay, shorts receive; inverse skipped); 0=off
	BTLegacyExitPrice     bool                              `yaml:"bt_legacy_exit_price,omitempty" mapstructure:"bt_legacy_exit_price" doc:"Backtest: book exit fills at the unrounded simulated price like v0.9.x (entries are always rounded to the price tick)." doc_zh:"回测：出场按未取整的模拟价成交，与 v0.9.x 一致（入场价始终按价格 tick 取整）"`
	BTLegacyOpenEquity    bool                              `yaml:"bt_legacy_open_equity,omitempty" mapstructure:"bt_legacy_open_equity" doc:"Backtest equity curve values open orders like v0.9.x: wallet balance (entry fees already paid) plus each open order's profit (net of the same entry fee again), so the curve is low by the open orders' entry fees; the bankruptcy check is unchanged." doc_zh:"回测权益曲线按 v0.9.x 计值未平订单：钱包余额（已扣入场费）加各未平订单利润（再次扣除同一笔入场费），曲线因而低估未平订单的入场费；破产检查不变"`
	BTLegacyStability     bool                              `yaml:"bt_legacy_stability,omitempty" mapstructure:"bt_legacy_stability" doc:"Report: compute the stability score with the v0.9.x normalisation scale (a typo, 1e5 for 1e-5, that makes the drawdown part meaningless) so it matches v0.9.x results." doc_zh:"报告：稳定性分数沿用 v0.9.x 的归一化系数（笔误，1e5 应为 1e-5，使回撤部分失去意义），以与 v0.9.x 结果一致"`
	BTLegacyTfScore       bool                              `yaml:"bt_legacy_tf_score,omitempty" mapstructure:"bt_legacy_tf_score" doc:"Remove pairs of a fixed pool by the K-line score even when the policy has a single run timeframe, like v0.9.x (included in bt_compat)." doc_zh:"单一 run_timeframes 时固定品种池也按 K 线质量分数剔除品种，同 v0.9.x（已包含在 bt_compat 中）"`
	BTLegacyDateGroups    bool                              `yaml:"bt_legacy_date_groups,omitempty" mapstructure:"bt_legacy_date_groups" doc:"Report: group the Date table (dateGrps) by order entry time like v0.9.x instead of by exit time (included in bt_compat)." doc_zh:"报告的日期分组（dateGrps）按订单入场时间，同 v0.9.x；默认按出场时间（已包含在 bt_compat 中）"`
	BTLegacyApproxFunding bool                              `yaml:"bt_legacy_approx_funding,omitempty" mapstructure:"bt_legacy_approx_funding" doc:"Restore the unilateral long-only bt_funding_apr charging of earlier versions." doc_zh:"恢复旧版仅多头单边计费的 bt_funding_apr"`                                                                                                                             // level 15: true restores pre-level-15 unilateral long-only bt_funding_apr charging (shorts neither pay nor receive)
	BTBarOrderSeed        uint64                            `yaml:"bt_bar_order_seed,omitempty" mapstructure:"bt_bar_order_seed" doc:"Salt of the neutral per-bar symbol priority hash used when several symbols are due on the same bar." doc_zh:"同一根 bar 多品种处理顺序 hash(bar时间, 品种, 盐) 的盐"`                                                                                                           // 112: salt of the neutral per-bar symbol priority hash(bar time, symbol, seed) used by every backtest when several symbols are due on the same bar (default 0)
	BTGapBars             int                               `yaml:"bt_gap_bars,omitempty" mapstructure:"bt_gap_bars" schema:"min=0" doc:"Backtest data-gap guard: more than N missing bars between two bars of a symbol force-closes its open orders at the last known price; 0 = off." doc_zh:"回测数据缺口保护：同一品种两根 bar 间缺失超过 N 根时按最后已知价强平，0 关闭"`                                                        // backtest data-gap guard: >N missing bars between two bars of a symbol force-closes its open orders at the last known price (0=off)
	BTDelistPenaltyBps    float64                           `yaml:"bt_delist_penalty_bps,omitempty" mapstructure:"bt_delist_penalty_bps" schema:"min=0" doc:"Extra adverse basis points on a delist exit, on top of bt_slippage_bps; 0 = off." doc_zh:"退市退出时在 bt_slippage_bps 之外额外的不利基点，0 关闭"`                                                                                                       // 071: extra adverse bp on a delist exit (data never resumes), on top of bt_slippage_bps; 0=off
	BTFreshEquity         *bool                             `yaml:"bt_fresh_equity,omitempty" mapstructure:"bt_fresh_equity" doc:"Backtest equity curve and bankruptcy check use the open orders profit now (default on); false reproduces the pre-level-12 curve." doc_zh:"回测权益曲线与破产检查按持仓当前收益计算（默认开）；false 复现旧版曲线"`                                                                                 // 162/12: the logged equity curve (plots, daily equity, drawdown, Ulcer) and the bankruptcy check sum the open orders' profit now instead of the wallet's cached UnrealizedPOL (which keeps orders closed after its last refresh). Default on (nil=true); false only reproduces the pre-level-12 curve metrics for comparison
	BTGapMinHours         float64                           `yaml:"bt_gap_min_hours,omitempty" mapstructure:"bt_gap_min_hours" schema:"min=0" doc:"The data hole must also exceed this many hours (default 48)." doc_zh:"数据缺口还须超过的小时数（默认48）"`                                                                                                                                                        // the hole must also exceed this many hours (default 48)
	BTRulesBeforeFirst    string                            `yaml:"bt_rules_before_first,omitempty" mapstructure:"bt_rules_before_first" schema:"enum=relaxed|earliest" doc:"Rules applied before the earliest stored rule version of an instrument: relaxed (default; keep tick/lot rounding, drop minimums) or earliest." doc_zh:"早于品种最早已存规则版本的时点：relaxed(默认，保留步长，去掉最小数量与最小成交额)/earliest(沿用最早版本)"` // level 18: what a backtest applies at times before the earliest stored rule version of an instrument: relaxed (default; tick/lot rounding stay, min_qty/min_notional refusals are dropped or lowered to the floors below) or earliest (the oldest stored version as it is)
	BTRulesFloorNotional  float64                           `yaml:"bt_rules_floor_notional,omitempty" mapstructure:"bt_rules_floor_notional" schema:"min=0" doc:"relaxed only: lower bound of the minimum order value applied before the first version; 0 = none." doc_zh:"relaxed 时最小成交额的下限，0=去掉"`                                                                                                  // level 18: relaxed only: minimum order value (quote currency) applied before the first version, never above the version's own minimum; 0 = none
	BTRulesFloorQty       float64                           `yaml:"bt_rules_floor_qty,omitempty" mapstructure:"bt_rules_floor_qty" schema:"min=0" doc:"relaxed only: lower bound of the minimum order quantity applied before the first version; 0 = none." doc_zh:"relaxed 时最小数量的下限，0=去掉"`                                                                                                          // level 18: relaxed only: minimum order quantity applied before the first version, never above the version's own minimum; 0 = none
	HistoricalCoverage    *HistoricalCoverageConfig         `yaml:"historical_coverage,omitempty" mapstructure:"historical_coverage" doc:"Strict historical replay coverage declaration (see historical_coverage in the reference)." doc_zh:"严格历史回放的覆盖声明"`
	RelaySimUnFinish      bool                              `yaml:"relay_sim_unfinish,omitempty" mapstructure:"relay_sim_unfinish" doc:"When trading a new symbol, relay the orders still open at the start time." doc_zh:"交易新品种时是否从开始时间未平仓订单接力开始交易"`
	NTPLangCode           string                            `yaml:"ntp_lang_code,omitempty" mapstructure:"ntp_lang_code" schema:"default=none" doc:"NTP real-time sync: none (default) or zh-CN, zh-HK, zh-TW, ja-JP, ko-KR, zh-SG, global." doc_zh:"ntp 真实时间同步，默认 none 不启用"`
	ShowLangCode          string                            `yaml:"show_lang_code,omitempty" mapstructure:"show_lang_code" schema:"default=zh-CN enum=zh-CN|en-US" doc:"Display language: zh-CN or en-US." doc_zh:"显示语言代码：zh-CN 或 en-US"`
	DisplayTimezone       string                            `yaml:"display_timezone,omitempty" mapstructure:"display_timezone" doc:"Timezone name used to display and parse calendar times; empty = the host timezone." doc_zh:"展示时区；省略使用服务端本地时区"`
	BTInLive              *BtInLiveConfig                   `yaml:"bt_in_live,omitempty" mapstructure:"bt_in_live" schema:"init" doc:"Removed: setting it only logs a warning." doc_zh:"已删除：配置后仅告警"`
	OrderBarMax           int                               `yaml:"order_bar_max,omitempty" mapstructure:"order_bar_max" schema:"default=500 min=0" doc:"Maximum number of bars simulated backward when looking for orders open at the start time." doc_zh:"查找开始时间未平仓订单向前模拟的最大 bar 数量"`
	MaxOpenOrders         int                               `yaml:"max_open_orders,omitempty" mapstructure:"max_open_orders" schema:"min=0" doc:"Global maximum number of open orders; 0 = unlimited." doc_zh:"全局最大未平仓订单数，0 不限制"`
	MaxSimulOpen          int                               `yaml:"max_simul_open,omitempty" mapstructure:"max_simul_open" schema:"min=0" doc:"Maximum number of orders opened on one bar at the same time." doc_zh:"在一个bar上最大同时打开订单数量"`
	OrderGuard            *OrderGuardConfig                 `yaml:"order_guard,omitempty" mapstructure:"order_guard" doc:"Live order-submission safety policy of every execution account; zero fields take the defaults." doc_zh:"实盘下单安全策略；零值取默认"`
	WalletAmounts         map[string]float64                `yaml:"wallet_amounts,omitempty" mapstructure:"wallet_amounts" doc:"Backtest wallet balances keyed by currency code." doc_zh:"回测钱包余额，按币种代码"`
	// FxRates are fixed currency conversion rates, "FROM/TO": rate (1 FROM = rate TO), for pairs no stored price
	// series covers (e.g. a peg). A pair with neither a fixed rate nor a price is unavailable, never assumed.
	FxRates         map[string]float64  `yaml:"fx_rates,omitempty" mapstructure:"fx_rates" doc:"Fixed conversion rates \"FROM/TO\": rate (1 FROM = rate TO) for pairs no stored price series covers." doc_zh:"固定汇率 \"FROM/TO\": 数值，用于没有行情序列覆盖的币对"`
	DrawBalanceOver float64             `yaml:"draw_balance_over,omitempty" mapstructure:"draw_balance_over" schema:"min=0" doc:"Backtest: the part of the balance above this value is withdrawn and no longer traded; 0 = off." doc_zh:"回测余额超过此值时超出部分自动提现，不再用于交易"`
	FatalStop       map[string]float64  `yaml:"fatal_stop,omitempty" mapstructure:"fatal_stop" doc:"Global stop-loss: when the loss over a period reaches the limit, entering is forbidden (key: minutes, value: loss rate)." doc_zh:"全局止损：某周期内损失达到限制时禁止下单（键：分钟数，值：损失比例）"`
	FatalStopHours  int                 `yaml:"fatal_stop_hours,omitempty" mapstructure:"fatal_stop_hours" schema:"default=8 min=0" doc:"Hours entering stays forbidden after the global stop fired." doc_zh:"触发全局止损时禁止开单的小时"`
	TimeRangeRaw    string              `yaml:"timerange,omitempty" mapstructure:"timerange" doc:"Alternative to time_start/time_end: START-END; never together with them." doc_zh:"time_start/time_end 的替代写法，不能同时声明"`
	TimeStart       string              `yaml:"time_start,omitempty" mapstructure:"time_start" doc:"Start of the data range; timestamp, date or datetime." doc_zh:"数据起始时间，支持时间戳、日期、日期时间"`
	TimeEnd         string              `yaml:"time_end,omitempty" mapstructure:"time_end" doc:"End of the data range; defaults to now." doc_zh:"数据结束时间，省略为当前时间"`
	TimeRange       *TimeTuple          `yaml:"-" json:"-" mapstructure:"-"`
	TimeFrames      string              `yaml:"timeframes" mapstructure:"timeframes" doc:"Legacy comma separated timeframes; prefer run_timeframes." doc_zh:"旧版逗号分隔周期写法，优先使用 run_timeframes"`
	RunTimeframes   []string            `yaml:"run_timeframes,omitempty,flow" mapstructure:"run_timeframes" doc:"Timeframes the robot may run; a strategy picks the smallest fitting one. Lower priority than run_policy." doc_zh:"机器人允许运行的时间周期；策略选取其中适合的最小周期，优先级低于 run_policy"`
	KlineSource     string              `yaml:"kline_source,omitempty" mapstructure:"kline_source" doc:"Legacy reserved field; the current entries do not select a data source with it." doc_zh:"旧版保留字段，当前入口不使用"`
	WatchJobs       map[string][]string `yaml:"watch_jobs,omitempty" mapstructure:"watch_jobs" doc:"Reserved map of extra watched jobs." doc_zh:"保留的额外观察任务映射"`
	Policies        []*RunPolicyConfig  `yaml:"run_policy,omitempty" mapstructure:"run_policy" doc:"The strategies to run; several strategies, or several parameter versions of one, can run together. engine selects time_series (default) or factor." doc_zh:"运行的策略，可同时运行多个；engine 选择 time_series（默认）或 factor"` // every strategy of the run; Engine says which engine runs it
	Data            map[string]any      `yaml:"data,omitempty" mapstructure:"data" doc:"Factor engine data-source overrides." doc_zh:"因子引擎数据源覆盖"`                                                                                                                                                                 // factor engine: data source overrides (see advanced.go)
	Execution       map[string]any      `yaml:"execution,omitempty" mapstructure:"execution" doc:"Factor engine execution overrides." doc_zh:"因子引擎执行覆盖"`                                                                                                                                                          // factor engine: execution overrides
	// AccountExecution holds the factor execution keys written under accounts.<name>, split from the account
	// entry at load time so AccountConfig stays the trading account.
	AccountExecution map[string]map[string]any         `yaml:"-" mapstructure:"-"`
	StratPerf        *StratPerfConfig                  `yaml:"strat_perf,omitempty" mapstructure:"strat_perf" schema:"init" doc:"Strategy performance based position-size adjustment." doc_zh:"按策略近期表现调整仓位"`
	Pairs            []string                          `yaml:"pairs,omitempty,flow" mapstructure:"pairs" doc:"Pairs to trade; their market no longer uses universe/pairlists (unless pairmgr.force_filters)." doc_zh:"给定交易币种；归属的市场不再使用 universe/pairlists（除非 pairmgr.force_filters）"`
	PairMgr          *PairMgrConfig                    `yaml:"pairmgr,omitempty" mapstructure:"pairmgr" schema:"init" doc:"Pair manager: refresh schedule and rotation behavior of the selected pairs." doc_zh:"交易对管理：刷新计划与轮换行为"`
	PairFilters      []*CommonPairFilter               `yaml:"pairlists,omitempty" mapstructure:"pairlists" doc:"Pair filters applied from top to bottom." doc_zh:"交易对过滤器，从上到下逐个应用"`
	Accounts         map[string]*AccountConfig         `yaml:"accounts,omitempty" mapstructure:"accounts,omitempty" doc:"Trading accounts keyed by name; one account belongs to one trading venue." doc_zh:"交易账户，按名称；一个账户绑定一个交易场所"`
	Database         *DatabaseConfig                   `yaml:"database,omitempty" mapstructure:"database" doc:"Database connection and tuning." doc_zh:"数据库配置"`
	SpiderAddr       string                            `yaml:"spider_addr,omitempty" mapstructure:"spider_addr" schema:"default=127.0.0.1:6789" doc:"Address of the spider (data crawler) listener." doc_zh:"爬虫监听的端口和地址"`
	IngressWorkers   int                               `yaml:"ingress_workers,omitempty" mapstructure:"ingress_workers" doc:"Workers of the live data ingress; every instrument is processed by one of them, in arrival order (default: number of CPUs, at most 64)." doc_zh:"实盘数据接入的 worker 数；每个品种固定由其中一个按到达顺序处理（默认 CPU 核数，最多 64）"`
	APIServer        *APIServerConfig                  `yaml:"api_server,omitempty" mapstructure:"api_server" doc:"API server through which the robot is controlled externally." doc_zh:"供外部通过 api 控制机器人的服务"`
	RPCChannels      map[string]map[string]interface{} `yaml:"rpc_channels,omitempty" mapstructure:"rpc_channels" doc:"Notification channels keyed by name (type: telegram, wework, ...)." doc_zh:"消息通知渠道，按名称"`
	Mail             *MailConfig                       `yaml:"mail,omitempty" mapstructure:"mail" doc:"Mail sender settings." doc_zh:"发送邮件配置"`
	Webhook          map[string]map[string]string      `yaml:"webhook,omitempty" mapstructure:"webhook" doc:"Webhook message settings keyed by message type." doc_zh:"发送消息的 webhook 配置"`
	EntryGate        *EntryGateConfig                  `yaml:"entry_gate,omitempty" mapstructure:"entry_gate" doc:"Startup state of the account entry gate of every execution account (see POST /api/bot/open_gate)." doc_zh:"每个执行账户的开仓闸门启动状态（见 POST /api/bot/open_gate）"`
	SignalPush       *SignalPushConfig                 `yaml:"signal_push,omitempty" mapstructure:"signal_push" doc:"Push filled live order legs to a bansite signal (copy trading); only for live env prod/test." doc_zh:"实盘订单成交后推送到 bansite 信号，供跟单使用"`
	LLMModels        map[string]*LLMModelConfig        `yaml:"llm_models" mapstructure:"llm_models" doc:"LLM model definitions (name, extend, api_type, api_key, base_url ...)." doc_zh:"LLM 模型定义"`

	// scrub masks the values ${VAR} expansion put into this configuration in every message the Config returns.
	scrub *envScrub
}

// OrderGuardConfig is the live order-submission safety policy of every execution account (see
// doc/project/06_execution.md "Order submission failure policy"). Zero fields take the defaults.
type OrderGuardConfig struct {
	MaxOrders           int `yaml:"max_orders,omitempty" mapstructure:"max_orders" doc:"Orders sent per account within window_secs before the account halts (default 300; negative disables)." doc_zh:"窗口内每账户最多下单数，超过则停止（默认300；负数关闭）"`         // orders sent per account within window_secs before the account halts (default 300; negative disables)
	WindowSecs          int `yaml:"window_secs,omitempty" mapstructure:"window_secs" doc:"Sliding window of the rate guard (default 60)." doc_zh:"限速窗口秒数（默认60）"`                                                                               // sliding window of the rate guard (default 60)
	ThrottleAttempts    int `yaml:"throttle_attempts,omitempty" mapstructure:"throttle_attempts" doc:"Sends of an order the venue answers with a rate limit, the first included (default 4)." doc_zh:"被场所限速的订单发送次数（默认4）"`                      // sends of an order the venue answers with a rate limit, the first included (default 4)
	ThrottleBaseMS      int `yaml:"throttle_base_ms,omitempty" mapstructure:"throttle_base_ms" doc:"First backoff, doubled per attempt, with jitter (default 250)." doc_zh:"首次退避毫秒（默认250）"`                                                    // first backoff, doubled per attempt, with jitter (default 250)
	ThrottleCapMS       int `yaml:"throttle_cap_ms,omitempty" mapstructure:"throttle_cap_ms" doc:"Largest single backoff (default 4000)." doc_zh:"单次退避上限毫秒（默认4000）"`                                                                           // largest single backoff (default 4000)
	ThrottleTotalMS     int `yaml:"throttle_total_ms,omitempty" mapstructure:"throttle_total_ms" doc:"Largest total backoff time per order (default 10000)." doc_zh:"单订单退避总时长上限毫秒（默认10000）"`                                                   // largest total backoff time per order (default 10000)
	ProtectionRetrySecs int `yaml:"protection_retry_secs,omitempty" mapstructure:"protection_retry_secs" doc:"Hold before a refused stop-loss/take-profit exit fires again (default 60)." doc_zh:"被拒绝的止损/止盈退出再次触发前的等待秒数（默认60）"`                // hold before a refused stop-loss/take-profit exit fires again (default 60)
	ProtectionAttempts  int `yaml:"protection_attempts,omitempty" mapstructure:"protection_attempts" doc:"Sends of a stop-loss/take-profit exit before it is given up (default 3)." doc_zh:"止损/止盈退出放弃前的发送次数（默认3）"`                             // sends of a stop-loss/take-profit exit before it is given up (default 3)
	UnknownDeadlineSecs int `yaml:"unknown_deadline_secs,omitempty" mapstructure:"unknown_deadline_secs" doc:"An order whose outcome stays unknown this long is reported as a typed failure (default 900)." doc_zh:"结果未知超过该秒数的订单按失败上报（默认900）"` // an order whose outcome stays unknown this long is reported as a typed failure (default 900)
}

// EntryGateConfig is the startup state of the account entry gate. The gate itself is stored with the account
// (operator reason): allow_open false closes it before the first order is planned; true opens an operator
// closure stored by an earlier run; omitted keeps the stored state.
type EntryGateConfig struct {
	AllowOpen *bool `yaml:"allow_open,omitempty" mapstructure:"allow_open" doc:"false closes new entries at startup (exits, stop-loss, take-profit and reduce-only orders still run); true reopens a closure stored earlier; omitted keeps the stored state." doc_zh:"false 启动时关闭新开仓（平仓、止损、止盈、只减仓订单照常）；true 重新打开此前存储的关闭；省略则保持已存状态"`
}

// The strategy to run, multiple strategies can be run at the same time 运行的策略，可以多个策略同时运行
type RunPolicyConfig struct {
	Name          string                        `yaml:"name" mapstructure:"name" schema:"required" doc:"Strategy name (a registered strategy, or the factor definition name)." doc_zh:"策略名"`
	Markets       []string                      `yaml:"markets,omitempty,flow" mapstructure:"markets" doc:"Market labels the policy runs on; empty = every market." doc_zh:"策略运行的市场标签；为空 = 全部市场"` // market labels this policy runs on; empty = every market
	Filters       []*CommonPairFilter           `yaml:"filters,omitempty" mapstructure:"filters" doc:"Pair filters applied to the instruments the policy selects." doc_zh:"应用于策略所选品种的过滤器"`
	Universe      *UniverseConfig               `yaml:"universe,omitempty" mapstructure:"universe" doc:"Universe overriding the one of the policy markets." doc_zh:"覆盖所属市场的品种池"` // overrides the universe of the policy's markets
	TimeFrames    string                        `yaml:"timeframes" mapstructure:"timeframes" doc:"Legacy comma separated timeframes; prefer run_timeframes." doc_zh:"旧版逗号分隔周期，优先使用 run_timeframes"`
	RunTimeframes []string                      `yaml:"run_timeframes,omitempty,flow" mapstructure:"run_timeframes" doc:"Timeframes this policy may run." doc_zh:"策略允许运行的周期"`
	RefineTF      interface{}                   `yaml:"refine_tf" mapstructure:"refine_tf" doc:"Refinement timeframe (string or list) used to refine entries and exits." doc_zh:"精细化周期"`
	MaxPair       int                           `yaml:"max_pair,omitempty" mapstructure:"max_pair" schema:"min=0" doc:"Maximum pairs traded by the policy." doc_zh:"策略最多交易的品种数"`
	MaxOpen       int                           `yaml:"max_open,omitempty" mapstructure:"max_open" schema:"min=0" doc:"Maximum open orders of the policy." doc_zh:"策略最大未平仓订单数"`
	MaxSimulOpen  int                           `yaml:"max_simul_open,omitempty" mapstructure:"max_simul_open" schema:"min=0" doc:"Maximum orders opened on one bar." doc_zh:"单根 bar 最大同时开单数"`
	OrderBarMax   int                           `yaml:"order_bar_max,omitempty" mapstructure:"order_bar_max" schema:"min=0" doc:"Maximum bars simulated backward for open orders at start." doc_zh:"向前模拟未平仓订单的最大 bar 数"`
	MinTfScore    *float64                      `yaml:"min_tf_score,omitempty" mapstructure:"min_tf_score" doc:"Overrides TradeStrat.MinTfScore; 0 keeps every scored pair." doc_zh:"覆盖 TradeStrat.MinTfScore，0 保留所有评分的品种"` // overrides TradeStrat.MinTfScore; 0 keeps every scored pair
	StakeRate     float64                       `yaml:"stake_rate,omitempty" mapstructure:"stake_rate" schema:"min=0" doc:"Multiple of the order amount for this policy." doc_zh:"本策略开单金额倍数"`
	Dirt          string                        `yaml:"dirt,omitempty" mapstructure:"dirt" schema:"enum=long|short|any" doc:"Direction restriction: long, short or any (default)." doc_zh:"方向限制：long、short、any（默认）"`
	StopLoss      interface{}                   `yaml:"stop_loss,omitempty" mapstructure:"stop_loss" doc:"Stop loss (number as a fraction, or a map)." doc_zh:"止损"`
	StratPerf     *StratPerfConfig              `yaml:"strat_perf,omitempty" mapstructure:"strat_perf" doc:"Performance based sizing for this policy." doc_zh:"按表现调整仓位"`
	Pairs         []string                      `yaml:"pairs,omitempty,flow" mapstructure:"pairs" doc:"Pairs the policy trades." doc_zh:"策略交易的品种"`
	Roll          string                        `yaml:"roll,omitempty" mapstructure:"roll" schema:"enum=auto|manual|close_only hint" doc:"Position policy at a contract roll: auto (default), manual or close_only." doc_zh:"合约换月时的持仓策略"` // position policy at a contract roll: auto (default) / manual / close_only
	Params        map[string]float64            `yaml:"params,omitempty" mapstructure:"params" doc:"Strategy parameters (name -> number)." doc_zh:"策略参数"`
	PairParams    map[string]map[string]float64 `yaml:"pair_params,omitempty" mapstructure:"pair_params" doc:"Per-pair parameter overrides keyed market@symbol or symbol." doc_zh:"按品种覆盖参数"`
	// Engine selects the engine that runs the policy: time_series (default) or factor. Only an explicit
	// engine opts into the id/account/capital_weight/factor semantics; a policy without one keeps its open More map.
	Engine         string   `yaml:"engine,omitempty" mapstructure:"engine" schema:"enum=time_series|factor hint" doc:"Engine running the policy: time_series (default), factor, or the name of an engine the running binary registered; any other value is rejected (the key is reserved, strategy parameters go under params). An explicit engine enables id/account/capital_weight/factor keys." doc_zh:"运行引擎：time_series（默认）、factor，或运行的二进制注册的引擎名；其他值会被拒绝（该键保留，策略参数写在 params 下）"`
	StrategyID     string   `yaml:"id,omitempty" mapstructure:"id" doc:"Unique strategy identity (explicit engine only)." doc_zh:"策略唯一标识（需显式 engine）"`
	Account        string   `yaml:"account,omitempty" mapstructure:"account" doc:"Account the policy trades on (explicit engine only)." doc_zh:"策略交易的账户（需显式 engine）"`
	CapitalWeight  *float64 `yaml:"capital_weight,omitempty" mapstructure:"capital_weight" schema:"min=0 max=1" doc:"Share of the account capital in [0,1] (explicit engine only), not an alias of stake_rate." doc_zh:"账户资金占比 [0,1]（需显式 engine）"`
	ExplicitEngine bool     `yaml:"-" mapstructure:"-"`
	// Factor holds the factor-engine keys (archive, chunks, portfolio ...) of a factor policy. They are written
	// flat in run_policy[]; the loader moves them here and MarshalYAML writes them back flat.
	Factor map[string]any         `yaml:"-" mapstructure:"-"`
	More   map[string]interface{} `yaml:",inline" mapstructure:",remain"`
	defs   map[string]*core.Param
	Score  float64 `yaml:"-" mapstructure:"-"`
	Index  int     `yaml:"-" mapstructure:"-"` // index in run_policy array
}

// BadParamError represents a strategy parameter constraint violation raised via
// RunPolicyConfig.Require or RunPolicyConfig.Requiref.
type BadParamError struct {
	Policy  string
	Message string
	Err     *errs.Error
}

type BtInLiveConfig struct {
	Cron   string   `yaml:"cron" mapstructure:"cron"`
	Acount string   `yaml:"account" mapstructure:"account"`
	MailTo []string `yaml:"mail_to" mapstructure:"mail_to"`
}

// SignalPushConfig pushes filled live order legs to a bansite signal (copy trading).
// SignalPushConfig 把实盘订单成交腿推送到bansite信号（用于跟单）
type SignalPushConfig struct {
	Enable       bool     `yaml:"enable" mapstructure:"enable" doc:"Enable signal push." doc_zh:"启用信号推送"`
	Addr         string   `yaml:"addr,omitempty" mapstructure:"addr" doc:"BanConn address, default www.banbot.site:6788." doc_zh:"BanConn 地址"`                                                                   // BanConn address, default www.banbot.site:6788
	Secret       string   `yaml:"secret,omitempty" mapstructure:"secret" doc:"Signal secret issued by bansite." doc_zh:"bansite 签发的信号密钥"`                                                                        // signal secret issued by bansite
	Accounts     []string `yaml:"accounts,omitempty,flow" mapstructure:"accounts" doc:"Only push these accounts; empty = all." doc_zh:"只推送这些账户；为空 = 全部"`                                                         // only push these accounts, empty=all
	Strategies   []string `yaml:"strategies,omitempty,flow" mapstructure:"strategies" doc:"Only push these strategies; empty = all." doc_zh:"只推送这些策略；为空 = 全部"`                                                   // only push these strategies, empty=all
	MaxDelaySecs int32    `yaml:"max_delay_secs,omitempty" mapstructure:"max_delay_secs" schema:"min=0" doc:"Default max follow delay; 0 = the signal default on bansite." doc_zh:"默认最大跟单延迟，0 使用 bansite 信号默认值"` // default max follow delay, 0=use the signal default on bansite
}

type StratPerfConfig struct {
	Enable    bool    `yaml:"enable" mapstructure:"enable" doc:"Enable performance based sizing." doc_zh:"启用"`
	MinOdNum  int     `yaml:"min_od_num,omitempty" mapstructure:"min_od_num" doc:"Minimum orders before the performance counts (min 5)." doc_zh:"参与评估的最少订单数（最小 5）"`
	MaxOdNum  int     `yaml:"max_od_num,omitempty" mapstructure:"max_od_num" doc:"Maximum orders considered (default 30, min 8)." doc_zh:"评估使用的最大订单数（默认30，最小8）"`
	MinJobNum int     `yaml:"min_job_num,omitempty" mapstructure:"min_job_num" doc:"Minimum jobs (default 10, min 7)." doc_zh:"最少 job 数（默认10，最小7）"`
	MidWeight float64 `yaml:"mid_weight,omitempty" mapstructure:"mid_weight" doc:"Weight of a middling performer (default 0.3)." doc_zh:"中等表现权重（默认0.3）"`
	BadWeight float64 `yaml:"bad_weight,omitempty" mapstructure:"bad_weight" doc:"Weight of a poor performer (default 0.15)." doc_zh:"较差表现权重（默认0.15）"`
}

type DatabaseConfig struct {
	Url            string  `yaml:"url,omitempty" mapstructure:"url" doc:"Connection URL (postgres://... for QuestDB PGWire or TimescaleDB)." doc_zh:"数据库连接 URL"`
	MaxPoolSize    int     `yaml:"max_pool_size,omitempty" mapstructure:"max_pool_size" schema:"min=0" doc:"Maximum pooled connections." doc_zh:"最大连接池大小"`
	AutoCreate     bool    `yaml:"auto_create" mapstructure:"auto_create" doc:"Create the database/schema when missing." doc_zh:"不存在时自动创建数据库"`
	Migrate        bool    `yaml:"migrate,omitempty" mapstructure:"migrate" doc:"Allow schema upgrade steps that delete, drop or rename existing data; without it such a step stops the start-up (see tool db-migrate --plan)." doc_zh:"允许删除/丢弃/重命名既有数据的升级步骤；未开启时遇到此类步骤会中止启动（先用 tool db-migrate --plan 查看）"`
	DbType         string  `yaml:"db_type,omitempty" mapstructure:"db_type" schema:"enum=questdb|timescale hint" doc:"questdb or timescale; auto-detected when empty." doc_zh:"questdb 或 timescale，省略时自动探测"`                                                                // "questdb" or "timescale"; auto-detected when empty
	SIDRegistryURL string  `yaml:"sid_registry_url,omitempty" mapstructure:"sid_registry_url" doc:"PostgreSQL registry for QuestDB multi-writer SID allocation." doc_zh:"QuestDB 多写入方 SID 分配用的 PostgreSQL 注册库"`                                                             // PostgreSQL registry for QuestDB multi-writer SID allocation
	QdbMemPct      float64 `yaml:"qdb_mem_pct,omitempty" mapstructure:"qdb_mem_pct" schema:"min=0 max=1" doc:"QuestDB memory usage ratio (0..1), default 0.3." doc_zh:"QuestDB 内存占比，默认 0.3"`                                                                                // QuestDB memory usage ratio (0~1), default 0.3
	QdbMaxMemMB    int     `yaml:"qdb_max_mem_mb,omitempty" mapstructure:"qdb_max_mem_mb" schema:"min=0" doc:"QuestDB maximum memory in MB, default 16384." doc_zh:"QuestDB 最大内存 MB，默认 16384"`                                                                              // QuestDB max memory in MB, default 16384
	IlpAddr        string  `yaml:"ilp_addr,omitempty" mapstructure:"ilp_addr" doc:"QuestDB HTTP endpoint for ILP bulk writes (host:port or http(s)://host:port); default <url host>:9000; \"off\" disables ILP." doc_zh:"QuestDB ILP 批量写入 HTTP 地址；默认 <url 主机>:9000；off 关闭"` // QuestDB HTTP endpoint for ILP bulk writes: host:port or http(s)://host:port; default <url host>:9000; "off" disables ILP
}

type APIServerConfig struct {
	Enable                       bool            `yaml:"enable" mapstructure:"enable" doc:"Enable the API server." doc_zh:"启用 API 服务"`                                                        // Whether to enable 是否启用
	BindIPAddr                   string          `yaml:"bind_ip" mapstructure:"bind_ip" doc:"Bind address; 0.0.0.0 exposes it to the public network." doc_zh:"绑定地址，0.0.0.0 表示暴露到公网"`          // Binding address, 0.0.0.0 means exposed to the public network 绑定地址，0.0.0.0表示暴露到公网
	Port                         int             `yaml:"port" mapstructure:"port" schema:"min=0 max=65535" doc:"Local listening port." doc_zh:"本地监听端口"`                                       // LOCAL LISTENING PORT 本地监听端口
	Verbosity                    string          `yaml:"verbosity" mapstructure:"verbosity" doc:"Detail level of API responses." doc_zh:"详细程度"`                                               // Detail level 详细程度
	JWTSecretKey                 string          `yaml:"jwt_secret_key,omitempty" mapstructure:"jwt_secret_key" doc:"Key used to sign tokens." doc_zh:"用于签名 token 的密钥"`                       // Key used for password encryption 用于密码加密的密钥
	CORSOrigins                  []string        `yaml:"CORS_origins,flow" mapstructure:"CORS_origins" doc:"Origins allowed to access the API (banweb address)." doc_zh:"允许访问的来源（banweb 地址）"` // When accessing banweb, you need to add the address of banweb here to allow access. banweb访问时，要这里添加banweb的地址放行
	Users                        []*UserConfig   `yaml:"users" mapstructure:"users" doc:"Login users." doc_zh:"登录用户"`                                                                         // Login user 登录用户
	MCP                          LiveMCPConfig   `yaml:"mcp,omitempty" mapstructure:"mcp" doc:"MCP settings of the API server." doc_zh:"MCP 设置"`
	AllowUnauthenticatedChartAPI bool            `yaml:"allow_unauthenticated_chart_api,omitempty" mapstructure:"allow_unauthenticated_chart_api" doc:"Allow the chart API without login." doc_zh:"允许未登录访问图表接口"`
	Turnstile                    TurnstileConfig `yaml:"turnstile,omitempty" mapstructure:"turnstile" doc:"Cloudflare Turnstile on the login endpoint." doc_zh:"登录接口的 Cloudflare Turnstile"`
	// PowCaptcha is the built-in proof-of-work login captcha (no registration, no third-party service); mutually exclusive with Turnstile.
	// 内置工作量证明登录验证码（无需注册、无第三方依赖），与 Turnstile 互斥。
	PowCaptcha PowCaptchaConfig `yaml:"pow_captcha,omitempty" mapstructure:"pow_captcha" doc:"Built-in proof-of-work login captcha; exclusive with turnstile." doc_zh:"内置工作量证明登录验证码，与 turnstile 互斥"`
	// TrustedProxyHeader names the request header that carries the real client IP when a trusted reverse proxy
	// (Cloudflare: CF-Connecting-IP, nginx: X-Forwarded-For) sits in front. Empty trusts no header.
	// 可信反向代理传递真实客户端IP的请求头；为空表示不信任任何头。仅在确有可信代理时配置，否则客户端可伪造IP绕过限流。
	TrustedProxyHeader string `yaml:"trusted_proxy_header,omitempty" mapstructure:"trusted_proxy_header" doc:"Request header carrying the real client IP behind a trusted reverse proxy; empty trusts none." doc_zh:"可信反向代理传递真实客户端 IP 的请求头；为空不信任"`
	// LoginGuard tunes login brute-force protection; zero values use safe defaults.
	// 登录防暴力破解参数，零值使用安全默认值。
	LoginGuard LoginGuardConfig `yaml:"login_guard,omitempty" mapstructure:"login_guard" doc:"Login brute-force protection parameters." doc_zh:"登录防暴力破解参数"`
}

// LoginGuardConfig tunes the in-process login rate limiter and exponential lockout.
type LoginGuardConfig struct {
	MaxFailures    int `yaml:"max_failures,omitempty" mapstructure:"max_failures"`           // failures within the window before lockout, default 5
	WindowSeconds  int `yaml:"window_seconds,omitempty" mapstructure:"window_seconds"`       // failure counting window, default 900
	LockSeconds    int `yaml:"lock_seconds,omitempty" mapstructure:"lock_seconds"`           // first lock duration, doubles each time, default 30
	MaxLockSeconds int `yaml:"max_lock_seconds,omitempty" mapstructure:"max_lock_seconds"`   // lock duration cap, default 3600
	GlobalPerMin   int `yaml:"global_per_minute,omitempty" mapstructure:"global_per_minute"` // site-wide login attempts per minute, default 120
}

// PowCaptchaConfig tunes the built-in proof-of-work login captcha; zero values use defaults.
type PowCaptchaConfig struct {
	Enable             bool `yaml:"enable" mapstructure:"enable"`
	MaxNumber          int  `yaml:"max_number,omitempty" mapstructure:"max_number"`                     // base difficulty: client tries 0..max_number, default 300000, range [1000, 5000000]
	TTLSeconds         int  `yaml:"ttl_seconds,omitempty" mapstructure:"ttl_seconds"`                   // challenge validity, default 120, range [30, 600]
	ChallengePerMinute int  `yaml:"challenge_per_minute,omitempty" mapstructure:"challenge_per_minute"` // challenges issued per client IP per minute, default 30
}

// TurnstileConfig enables Cloudflare Turnstile (free CAPTCHA) on the login endpoint.
// 在登录接口启用 Cloudflare Turnstile（免费验证码）。
type TurnstileConfig struct {
	Enable    bool   `yaml:"enable" mapstructure:"enable"`
	SiteKey   string `yaml:"site_key,omitempty" mapstructure:"site_key"`     // public key rendered in the login page 登录页使用的公开站点密钥
	SecretKey string `yaml:"secret_key,omitempty" mapstructure:"secret_key"` // server-side secret used to verify tokens 服务端校验用的密钥
	SecretEnv string `yaml:"secret_env,omitempty" mapstructure:"secret_env"` // environment variable holding the secret, preferred over secret_key 存放密钥的环境变量名，优先于 secret_key
}

type LiveMCPConfig struct {
	Enable bool   `yaml:"enable" mapstructure:"enable"`
	Level  string `yaml:"level,omitempty" mapstructure:"level"`
	// AllowRealAccount lets approvals operate a real (non dry_run) account. Default false. It only takes effect when
	// approvals.enable and a single tradable account are all satisfied, and every
	// rule carries the hard limits checked by LiveMCPApprovalRule.ValidateReal.
	// 允许审批流操作真实账户，默认关闭；还需 approvals.enable 与单账户同时满足。
	AllowRealAccount bool                  `yaml:"allow_real_account,omitempty" mapstructure:"allow_real_account"`
	Approvals        LiveMCPApprovalConfig `yaml:"approvals,omitempty" mapstructure:"approvals"`
	GatewayRead      *GatewayReadConfig    `yaml:"gateway_read,omitempty" mapstructure:"gateway_read"`
	GatewayLink      *GatewayLinkConfig    `yaml:"gateway_link,omitempty" mapstructure:"gateway_link"`
}

type LiveMCPApprovalConfig struct {
	Enable  bool                  `yaml:"enable" mapstructure:"enable"`
	Blocked bool                  `yaml:"blocked,omitempty" mapstructure:"blocked"`
	Node    string                `yaml:"node" mapstructure:"node"`
	Rules   []LiveMCPApprovalRule `yaml:"rules" mapstructure:"rules"`
	// SlippageBuffer is added to estimated notionals (price * (1+buffer)). 0 means none on dry_run and 0.005 on real accounts.
	SlippageBuffer float64 `yaml:"slippage_buffer,omitempty" mapstructure:"slippage_buffer"`
	// MaxConsecutiveFailures trips the kill switch after N failed/unknown dispatches in a row. 0 means 3 on real accounts and off on dry_run.
	MaxConsecutiveFailures int `yaml:"max_consecutive_failures,omitempty" mapstructure:"max_consecutive_failures"`
}

type LiveMCPApprovalRule struct {
	Principal     string             `yaml:"principal" mapstructure:"principal"`
	Account       string             `yaml:"account" mapstructure:"account"`
	Actions       []string           `yaml:"actions" mapstructure:"actions"`
	Pairs         []string           `yaml:"pairs" mapstructure:"pairs"`
	Strategies    []string           `yaml:"strategies" mapstructure:"strategies"`
	MaxOrder      map[string]float64 `yaml:"max_order" mapstructure:"max_order"`
	MaxCumulative map[string]float64 `yaml:"max_cumulative" mapstructure:"max_cumulative"`
	MaxCalls      int                `yaml:"max_calls" mapstructure:"max_calls"`
	MaxInFlight   int                `yaml:"max_in_flight" mapstructure:"max_in_flight"`
	// ValidFrom/ValidUntil bound the rule in time (RFC3339). ValidUntil is mandatory on real accounts (at most 30 days ahead).
	ValidFrom  string `yaml:"valid_from,omitempty" mapstructure:"valid_from"`
	ValidUntil string `yaml:"valid_until,omitempty" mapstructure:"valid_until"`
	// ReduceOnly restricts the rule to position-reducing actions (close_*, pause_entries, disable_job).
	ReduceOnly bool `yaml:"reduce_only,omitempty" mapstructure:"reduce_only"`
	// DailyMaxCalls/DailyMaxNotional cap dispatches per UTC day, checked in the same store transaction as the dispatch claim.
	DailyMaxCalls    int                `yaml:"daily_max_calls,omitempty" mapstructure:"daily_max_calls"`
	DailyMaxNotional map[string]float64 `yaml:"daily_max_notional,omitempty" mapstructure:"daily_max_notional"`
	// AllowSymbols is an optional extra whitelist of pairs on top of Pairs.
	AllowSymbols []string `yaml:"allow_symbols,omitempty" mapstructure:"allow_symbols"`
	// AllowParams optionally narrows set_job_params: only listed names, within [min,max] (and the strategy's declared range).
	AllowParams map[string]ParamRange `yaml:"allow_params,omitempty" mapstructure:"allow_params"`
}

// ParamRange is an inclusive numeric interval.
type ParamRange struct {
	Min float64 `yaml:"min" mapstructure:"min"`
	Max float64 `yaml:"max" mapstructure:"max"`
}

type GatewayReadConfig struct {
	TokenEnv  string              `yaml:"token_env,omitempty" mapstructure:"token_env"`
	TokenFile string              `yaml:"token_file,omitempty" mapstructure:"token_file"`
	Grants    map[string][]string `yaml:"grants" mapstructure:"grants"`
}

// GatewayLinkConfig makes the robot dial out to a fleet gateway (banbot.node.v1 over WebSocket).
// One node serves one runtime-bound account. The credential is a node token issued by the gateway.
type GatewayLinkConfig struct {
	Enable       bool                `yaml:"enable" mapstructure:"enable"`
	URL          string              `yaml:"url" mapstructure:"url"`                               // gateway origin, wss:// (ws:// only for loopback) 网关地址
	NodeID       string              `yaml:"node_id" mapstructure:"node_id"`                       // node ID bound to the node token 节点ID
	Label        string              `yaml:"label,omitempty" mapstructure:"label"`                 // display name shown by list_nodes 显示名
	TokenEnv     string              `yaml:"token_env,omitempty" mapstructure:"token_env"`         // environment variable holding the node token 节点令牌环境变量
	TokenFile    string              `yaml:"token_file,omitempty" mapstructure:"token_file"`       // file holding the node token 节点令牌文件
	DashboardURL string              `yaml:"dashboard_url,omitempty" mapstructure:"dashboard_url"` // public dashboard origin used in approval links 审批链接使用的dashboard地址
	Grants       map[string][]string `yaml:"grants,omitempty" mapstructure:"grants"`               // optional subject to account allowlist; empty accepts any subject the gateway authorizes 可选的主体白名单
	WriteActions []string            `yaml:"write_actions,omitempty" mapstructure:"write_actions"` // approval-request tools accepted from the gateway; empty disables writes 允许经网关提交申请的写工具
}

type UserConfig struct {
	Username     string            `yaml:"user,omitempty" mapstructure:"user" doc:"User name." doc_zh:"用户名"` // 用户名
	Password     string            `yaml:"pwd,omitempty" mapstructure:"pwd" doc:"Password." doc_zh:"密码"`     // 密码
	PasswordHash string            `yaml:"pwd_hash,omitempty" mapstructure:"pwd_hash" doc:"bcrypt password hash." doc_zh:"bcrypt 口令哈希"`
	AllowIPs     []string          `yaml:"allow_ips" mapstructure:"allow_ips" doc:"Allowed client IPs." doc_zh:"允许的客户端 IP"`                                              // Allow access from specific IP addresses 允许从特定IP地址访问
	AccRoles     map[string]string `yaml:"acc_roles,omitempty" mapstructure:"acc_roles" doc:"Role per account." doc_zh:"对不同账户的角色"`                                       // Role permissions for different accounts 对不同账户的角色权限
	ExpireHours  float64           `yaml:"exp_hours" mapstructure:"exp_hours" schema:"min=0" doc:"Token expiration in hours (default 168)." doc_zh:"token 过期小时数（默认168）"` // Token expiration time, default 168 hours token过期时间，默认168小时
	MCPLevel     string            `yaml:"mcp_level,omitempty" mapstructure:"mcp_level" doc:"MCP permission level." doc_zh:"MCP 权限级别"`
}

/** ********************************** RPC Channel Configuration 渠道配置 ******************************** */

type MailConfig struct {
	Enable   bool   `yaml:"enable" mapstructure:"enable" doc:"Enable mail." doc_zh:"启用邮件"`
	Host     string `yaml:"host" mapstructure:"host" doc:"SMTP host." doc_zh:"SMTP 主机"`
	Port     int    `yaml:"port" mapstructure:"port" schema:"min=0" doc:"SMTP port." doc_zh:"SMTP 端口"`
	Username string `yaml:"username" mapstructure:"username" doc:"SMTP user name." doc_zh:"SMTP 用户名"`
	Password string `yaml:"password" mapstructure:"password" doc:"SMTP password." doc_zh:"SMTP 密码"`
}

/** ********************************** Symbol FILTER标的筛选器  ******************************** */

type PairMgrConfig struct {
	Cron string `yaml:"cron" mapstructure:"cron" doc:"Cron expression of the pair refresh." doc_zh:"交易对刷新的 cron 表达式"`
	// Offset limited quantity selection. 偏移限定数量选择。
	Offset int `yaml:"offset" mapstructure:"offset,omitempty" schema:"min=0" doc:"Offset of the limited selection." doc_zh:"偏移限定数量选择"`
	// Limit the number of currencies 限制币种数量
	Limit int `yaml:"limit" mapstructure:"limit,omitempty" schema:"min=0" doc:"Maximum number of pairs." doc_zh:"限制币种数量"`
	// apply filters to static pairs force
	ForceFilters bool `yaml:"force_filters" mapstructure:"force_filters,omitempty" doc:"Apply the filters to static pairs too." doc_zh:"对静态品种也强制应用过滤器"`
	// hold/close 品种切换时保留还是退出仓位
	PosOnRotation string `yaml:"pos_on_rotation" mapstructure:"pos_on_rotation" doc:"hold or close the positions of pairs rotated out." doc_zh:"品种切换时保留(hold)还是退出(close)仓位"`
	UseLatest     bool   `yaml:"use_latest" mapstructure:"use_latest" doc:"Use the latest data when refreshing." doc_zh:"刷新时使用最新数据"`
}

// UNIVERSAL FILTER 通用的过滤器
type CommonPairFilter struct {
	Name  string                 `yaml:"name" mapstructure:"name"`
	Items map[string]interface{} `yaml:",inline" mapstructure:",remain"`
}

/** ********************************** Accounts 账户 ******************************** */

// AccountConfig is one trading account. It belongs to one trading venue (the `broker` of one or more markets):
// Venue names it, and may be omitted when the markets use a single trading venue. Prod/Test hold the credentials
// of the production and the test environment.
// 一个交易账户，绑定一个交易场所（某些市场的 broker）；只有一个交易场所时 venue 可省略。
type AccountConfig struct {
	Venue         string                   `yaml:"venue,omitempty" mapstructure:"venue" doc:"Trading venue of the account (a broker of some market); may be omitted when the markets use one trading venue." doc_zh:"账户绑定的交易场所；只有一个交易场所时可省略"`
	Prod          *ApiSecretConfig         `yaml:"prod,omitempty" mapstructure:"prod" doc:"Production credentials." doc_zh:"生产环境凭据"`
	Test          *ApiSecretConfig         `yaml:"test,omitempty" mapstructure:"test" doc:"Testnet credentials." doc_zh:"测试网凭据"`
	NoTrade       bool                     `yaml:"no_trade,omitempty" mapstructure:"no_trade" doc:"The account never trades; it only carries credentials or reads." doc_zh:"账户不下单"`
	StakeRate     float64                  `yaml:"stake_rate,omitempty" mapstructure:"stake_rate" schema:"min=0" doc:"Multiple of the billing amount relative to the benchmark amount." doc_zh:"相对基准的开单金额倍数"` // Multiple of billing amount relative to benchmark  相对基准的开单金额倍数
	MaxStakeAmt   float64                  `yaml:"max_stake_amt,omitempty" mapstructure:"max_stake_amt" schema:"min=0" doc:"Maximum amount of a single order." doc_zh:"允许的单笔最大金额"`                            // Maximum amount allowed for a single transaction 允许的单笔最大金额
	Leverage      float64                  `yaml:"leverage,omitempty" mapstructure:"leverage" schema:"min=0" doc:"Leverage override of this account." doc_zh:"账户杠杆覆盖"`
	MarginMode    string                   `yaml:"margin_mode,omitempty" mapstructure:"margin_mode" doc:"Overrides the root margin_mode for this account." doc_zh:"覆盖根 margin_mode"` // overrides the root margin_mode for this account
	PositionMode  string                   `yaml:"position_mode,omitempty" mapstructure:"position_mode" doc:"Position mode of the exchange account the bot trades in: oneway (default; a hedge account fails the start), hedge (the account must be in hedge mode; long and short lots map to the two sides) or auto (whatever mode the account is in). Switching the account is an explicit action (Dashboard, or tool position-mode with the bot stopped), never automatic; the venue needs no positions and no open orders." doc_zh:"交易所账户的持仓模式：oneway（默认，对冲账户会启动失败）、hedge（账户必须为双向持仓，多空 lot 对应两侧）、auto（账户是什么模式就用什么）。切换账户模式只能手动执行（Dashboard，或停机后用 tool position-mode），不会自动切换；交易所要求账户没有持仓和挂单"`
	MaxPair       int                      `yaml:"max_pair,omitempty" mapstructure:"max_pair" schema:"min=0" doc:"Maximum number of pairs traded at the same time." doc_zh:"最多同时交易的品种数"`
	MaxOpenOrders int                      `yaml:"max_open_orders,omitempty" mapstructure:"max_open_orders" schema:"min=0" doc:"Maximum number of open orders of the account." doc_zh:"账户最大未平仓订单数"`
	RPCChannels   []map[string]interface{} `yaml:"rpc_channels,omitempty" mapstructure:"rpc_channels" doc:"Notification channels bound to the account." doc_zh:"绑定到账户的通知渠道"`
	APIServer     *AccPwdRole              `yaml:"api_server,omitempty" mapstructure:"api_server" doc:"Per-account API server credentials: pwd / pwd_hash and role." doc_zh:"账户级 API 服务口令与角色"`
}

// ApiSecretConfig is the credential block of one account in one environment (`prod` / `test`). Which fields are
// required is declared by the venue (CheckCredentials); Extra carries the venue-specific account options.
// 账户在一个环境下的凭据；必填字段由场所声明，extra 为场所专有的账户选项。
type ApiSecretConfig struct {
	APIKey    string `yaml:"api_key,omitempty" mapstructure:"api_key" doc:"API key." doc_zh:"API key"`
	APISecret string `yaml:"api_secret,omitempty" mapstructure:"api_secret" doc:"API secret." doc_zh:"API secret"`
	Password  string `yaml:"password,omitempty" mapstructure:"password" doc:"Password / passphrase some venues need." doc_zh:"部分场所需要的口令"`
	// UID is an account / user id some venues need besides the key. It is an identifier, not a secret.
	UID string `yaml:"uid,omitempty" mapstructure:"uid" doc:"Account or user id some venues need besides the key (an identifier, not a secret)." doc_zh:"部分场所需要的账户/用户 id（标识，非密钥）"`
	// Token is an access token.
	Token string `yaml:"token,omitempty" mapstructure:"token" doc:"Access token." doc_zh:"访问令牌"`
	// Extra is passed verbatim to the venue's account (keys converted from snake_case to CamelCase, like venue
	// options), e.g. `refresh_token`. Every value is treated as a secret.
	Extra map[string]interface{} `yaml:"extra,omitempty" mapstructure:"extra" doc:"Venue specific account options, passed in CamelCase; every value is treated as a secret." doc_zh:"场所专有的账户选项，全部视为密钥"`
}

type AccPwdRole struct {
	Pwd          string `yaml:"pwd,omitempty" mapstructure:"pwd"`
	PasswordHash string `yaml:"pwd_hash,omitempty" mapstructure:"pwd_hash"`
	Role         string `yaml:"role,omitempty" mapstructure:"role"`
}

type TimeTuple struct {
	StartMS int64
	EndMS   int64
}

// MarketRange selects instruments by data venue (or listing scope) and market selector, plus a time range.
// Venue and Market may be empty (every venue / every instrument). Exchange and ExgReal are the keys of the
// pre-0.4 export files: they are only read to reject such a file with a clear message (see Validate).
type MarketRange struct {
	Venue     string `yaml:"venue"`
	Market    string `yaml:"market"`
	TimeRange string `yaml:"time_range"`

	Exchange string `yaml:"exchange,omitempty"`
	ExgReal  string `yaml:"exg_real,omitempty"`
}

// Validate rejects the pre-0.4 keys: `exchange` was silently ignored otherwise and selected every venue.
func (r *MarketRange) Validate() error {
	if r == nil {
		return nil
	}
	if r.Exchange != "" || r.ExgReal != "" {
		return fmt.Errorf("export selector keys `exchange` / `exg_real` are replaced by `venue` (a venue id or listing scope): %q %q",
			r.Exchange, r.ExgReal)
	}
	return nil
}

type MarketSymbolsRange struct {
	*MarketRange `yaml:",inline"`
	Symbols      []string `yaml:"symbols,flow"`
}

type MarketTFSymbolsRange struct {
	*MarketSymbolsRange `yaml:",inline"`
	TimeFrames          []string `yaml:"timeframes,flow"`
}

// ExportConfig represents the export configuration
type ExportConfig struct {
	Klines     []*MarketTFSymbolsRange `yaml:"klines"`
	AdjFactors []*MarketSymbolsRange   `yaml:"adj_factors"`
	Calendars  []*MarketRange          `yaml:"calendars"`
}
