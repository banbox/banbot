package strat

import (
	"sync/atomic"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

type CalcDDExitRate func(s *StratJob, od *ormo.InOutOrder, maxChg float64) float64
type PickTimeFrameFunc func(symbol string, tfScores []*core.TfScore) string
type FnOdChange func(acc string, od *ormo.InOutOrder, evt int)

// ApiCaller is who invoked a strategy's OnPostApi callback: the facts a strategy may base a decision or an audit
// line on. It carries no credential (the API token of the call stays in the web layer) and nothing about accounts
// the call does not address.
type ApiCaller struct {
	// User is the authenticated API user of a POST /api/strat_call, or the actor of a dashboard / MCP command that
	// updates the job's parameters.
	User string
	// Roles is the caller's role (trade or admin) on each account of the jobs passed to the callback: account ->
	// role. A role the user holds on another account is not listed. It is the callback's own copy, and empty for a
	// command that names only its actor.
	Roles map[string]string
}

// FnOnPostApi handles a POST /api/strat_call addressed to the strategy (and the parameter updates of a dashboard
// or MCP command): msg is the request body without the token, jobs are the running jobs of the strategy on the
// accounts the caller may trade, account -> "symbol_timeframe" -> job.
type FnOnPostApi func(caller *ApiCaller, msg map[string]interface{}, jobs map[string]map[string]*StratJob) error

// Warms lists the timeframes to warm per instrument: sid -> timeframe -> bars.
type Warms map[int32]map[string]int

// TradeStrat is one strategy definition: a declarative Spec plus the Handlers it runs. A definition is shared by
// every job of the strategy, so handlers must keep per-job state on the StratJob (More) and never on the definition.
type TradeStrat struct {
	Spec
	Handlers
	Policy *config.RunPolicyConfig

	// A State binds these concrete dependencies once while building a
	// strategy. A strategy literal built outside a State leaves them nil and
	// gets neutral values (no config, no clock).
	runtimeConfig   *config.Config
	runtimeAccounts *rtenv.AccountBook
	runtimeCore     *core.State
	runtimeClock    *btime.ClockState
	runtimeExplicit bool
	outputState     *tradeStratOutputState
}

// Spec is the declarative, serializable part of a strategy: identity, warmup, order limits, timeframes,
// subscriptions and output. It holds no function and no interface{} value, so tools can validate, diff and
// display it without running the strategy.
type Spec struct {
	Name            string      `json:"name"`
	Version         int         `json:"version,omitempty"`
	WarmupNum       int         `json:"warmup_num,omitempty"`
	OdBarMax        int         `json:"od_bar_max,omitempty"`   // default: 500. Estimated maximum bar hold number for orders (used to find unfinished positions for backtesting) 预计订单持仓最大bar数量（用于查找回测未完成持仓）
	MinTfScore      float64     `json:"min_tf_score,omitempty"` // Minimum time cycle quality, default 0.75 最小时间周期质量，默认0.75
	DrawDownExit    bool        `json:"draw_down_exit,omitempty"`
	HedgeOff        bool        `json:"hedge_off,omitempty"`         // turn off future hedge mode 关闭合约双向持仓
	StakeRate       float64     `json:"stake_rate,omitempty"`        // Relative basic amount billing rate 相对基础金额开单倍率
	StopLoss        float64     `json:"stop_loss,omitempty"`         // Default stoploss ratio of the entry price without leverage; a per-order StopLoss/StopLossDist wins 此策略默认止损比率，不带杠杆
	TakeProfit      float64     `json:"take_profit,omitempty"`       // Default take-profit ratio of the entry price; a per-order TakeProfit/TakeProfitDist/ladder wins 此策略默认止盈比率
	LocalStopLoss   bool        `json:"local_stop_loss,omitempty"`   // Stops are monitored locally instead of resting on the exchange as conditional orders (backtest and live) 止损不预挂交易所条件单，改为本地价格监控
	LocalTakeProfit bool        `json:"local_take_profit,omitempty"` // Take-profits are monitored locally instead of resting on the exchange 止盈不预挂交易所条件单，改为本地价格监控
	StopEnterBars   int         `json:"stop_enter_bars,omitempty"`
	OrderOnRotation string      `json:"order_on_rotation,omitempty"` // close/hold/open 品种切换时旧的job：立刻平仓，允许持有不许开单，允许开单和持有
	EachMaxLong     int         `json:"each_max_long,omitempty"`     // max number of long open orders for one pair, -1 for disable, 0 for no limit
	EachMaxShort    int         `json:"each_max_short,omitempty"`    // max number of short open orders for one pair, -1 for disable, 0 for no limit
	TimeFrames      string      `json:"time_frames,omitempty"`       // Comma separated time period 逗号分割的时间周期
	RunTimeFrames   []Timeframe `json:"run_time_frames,omitempty"`   // Allow running time period, use global configuration when not provided 允许运行的时间周期，不提供时使用全局配置
	RefineTF        Refine      `json:"refine_tf,omitempty"`         // the matching timeframe selector, see Refine 指定撮合周期
	Outputs         []string    `json:"outputs,omitempty"`           // The content of the text file output by the strategy, where each string is one line 策略输出的文本文件内容，每个字符串是一行
	// SignalMaxDelaySecs is the max follow delay (seconds) of this strategy's pushed signals; 0 uses signal_push.max_delay_secs. One order overrides it via the max_delay_secs order option.
	// 信号推送：此策略信号的最大跟单延迟秒数，0用配置默认值；单个订单可通过选项max_delay_secs覆盖
	SignalMaxDelaySecs int32 `json:"signal_max_delay_secs,omitempty"`
}

// Handlers are the callbacks of a strategy. All are optional. Every callback of one job runs on one goroutine at a
// time (see StratJob); different jobs may run concurrently under ParallelOnBar.
type Handlers struct {
	// OnDataSubs declares every stream the job reads beyond its own main K-line: other timeframes and instruments
	// (JobFeeds.Ref), custom series, derived streams (Derive), fundamentals (RefFin) and websocket pushes (Ws).
	OnDataSubs func(s *StratJob) []*DataSub
	OnSymbols  func(items []string) []string // return modified pairs
	OnStartUp  func(s *StratJob)
	// OnBar is sugar for the closed main-timeframe K-line: when set, main events go to it instead of OnData.
	OnBar func(s *StratJob)
	// OnData receives every other data event, or every event when OnBar is not set: side-input K-lines, custom and
	// derived series, pushed trades, order books and live K-lines (see DataEvent.Role).
	OnData              FnOnData
	OnBatchJobs         func(jobs []*StratJob)                              // Main-timeframe jobs after the main bar event, used for bulk opening/closing 主周期事件后的job，用于批量开单/平仓
	OnBatchInfos        func(tf string, jobs map[int32]*JobEnv)             // Auxiliary-timeframe jobs after OnData(RoleInfo), used for bulk processing 辅助周期OnData(RoleInfo)后的job，用于批量处理
	OnCheckExit         func(s *StratJob, od *ormo.InOutOrder) []Opt        // Custom exit logic: nil keeps the order, otherwise the Exit options (Tag, Rate, Limit, Force, ...) that close it 自定义订单退出逻辑：返回nil保留订单，否则返回平仓选项
	OnOrderChange       func(s *StratJob, od *ormo.InOutOrder, chgType int) // Order update callback 订单更新回调
	OnEvent             func(s *StratJob, evt *Event)                       // Session, day, corporate action, contract roll, suspension and rejection events (see Event) 交易日/时段/除权/换月/停复牌/拒单事件
	OnProposal          func(s *StratJob, p *Proposal)                      // The answer to StratJob.Propose, before the next bar callback AI提议开仓的回答，在下一根K线回调之前
	GetDrawDownExitRate CalcDDExitRate                                      // Calculate the ratio of tracking profit taking, drawdown, and exit 计算跟踪止盈回撤退出的比率
	PickTimeFrame       PickTimeFrameFunc                                   // Choose a suitable trading cycle for the specified currency 为指定币选择适合的交易周期
	OnPostApi           FnOnPostApi                                         // callback for post api PostAPI时的策略回调
	OnShutDown          func(s *StratJob)                                   // Runs once per job when it stops (pair rotated out or the runtime closes); the counterpart of OnStartUp 每个job停止时回调一次（品种换出或运行时关闭），与OnStartUp对应
}

const (
	OdChgNew          = iota // New order 新订单
	OdChgEnter               // Create an entry order 创建入场订单
	OdChgEnterFill           // Order entry completed 订单入场完成
	OdChgExit                // Order request to exit  订单请求退出
	OdChgExitFill            // Order exit completed 订单退出完成
	OdChgOrderChanged        // A real order was acknowledged, changed, or canceled; no synthetic fill.
)

type JobEnv struct {
	Job    *StratJob
	Env    *ta.BarEnv
	Sid    int32       // the instrument of Env (the key of the OnBatchInfos map)
	Symbol string      // display name of the instrument
	Data   *DataFields // populated for derived info batches
}

/*
BatchMap
Batch execution task pool for all targets in the current exchange market time cycle
当前交易所-市场-时间周期下，所有标的的批量执行任务池
*/
type BatchMap struct {
	Map     map[string]*JobEnv
	TFMSecs int64
	ExecMS  int64 // The timestamp for executing batch tasks is delayed by a few seconds upon receiving a new target; Delay exceeded and BatchMS did not receive, start execution 执行批量任务的时间戳，每收到新的标的，推迟几秒；超过DelayBatchMS未收到，开始执行
}

// DataSub is the data subscription type strategies declare (re-exported from series.DataSub).
type DataSub = series.DataSub

// StratJob is one strategy running on one instrument, timeframe and account. Callbacks of one job run serially.
// Strategy code reads the identity fields (Strat, Env, Ins, TimeFrame, Account, DataHub) and keeps its own
// per-job state in More; everything else is reached through methods (Enter, Exit, Data, Position, IsWarmUp, the
// Orders/Feeds/Facts/Wallet facets). The execution state below is owned by the engine and guarded by ExecState.Mu.
type StratJob struct {
	Strat   *TradeStrat
	Env     *ta.BarEnv
	DataHub *DataHub
	Ins     *orm.Instrument // The currently running currency 当前运行的币种
	// TimeFrame is the current running time cycle 当前运行的时间周期
	TimeFrame string
	// Account is the account to which the current task belongs 当前任务所属账号
	Account string
	// More is the per-job custom state of the strategy (the strategy object is shared by all jobs) 策略自定义的每job额外状态
	More interface{}

	entrys       []*EnterReq        // queued entry requests, drained by the engine
	exits        []*ExitReq         // queued exit requests, drained by the engine
	longOrders   []*ormo.InOutOrder // open long orders of the job
	shortOrders  []*ormo.InOutOrder // open short orders of the job
	tpMaxs       map[int64]float64  // Price at maximum profit of the order (drawdown exit) 订单最大盈利时价格
	orderNum     int                // All unfinished order quantities 所有未完成订单数量
	enteredNum   int                // The number of fully/part entered orders 已完全/部分入场的订单数量
	checkMS      int64              // Last timestamp of signal processing, 13 milliseconds 上次处理信号的时间戳，13位毫秒
	lastBarMS    int64              // End timestamp of the previous candlestick 上个K线的结束时间戳，13位毫秒
	maxOpenLong  int                // effective long open limit: 0 any, -1 disabled (Spec.EachMaxLong unless the runtime overrides it) 当前生效的开多上限
	maxOpenShort int                // effective short open limit (see maxOpenLong) 当前生效的开空上限
	warmUp       bool               // whether in a preheating state 当前是否处于预热状态

	// rt is the runtime context the job is bound to: one pointer shared by the jobs bound in one pass (see Runtime).
	rt *Runtime
	// flags is the per-job fast-path word computed once at bind time (see jobFlags); read on every event.
	flags       atomic.Uint32
	fin         *jobFin // point-in-time fundamentals views; nil until the first event, finNone when none
	derivedSubs atomic.Pointer[derivedJobSubs]
	exec        atomic.Pointer[ExecState]
	ev          jobEvents // queued events and the session tracker of OnEvent
	prop        *jobProposals
	evt         DataEvent // reusable payload of OnData (one goroutine owns a job)
	facts       jobFacts  // cached rule view (see Rules)
}

// jobFlags are the properties of a job that are fixed once its data hub is configured (the first SetData). They
// let the per-event paths skip work that cannot apply to the job.
type jobFlags = uint32

const (
	// jobFlagBound: the data hub is configured and the other flags are valid.
	jobFlagBound jobFlags = 1 << iota
	// jobFlagEvents: the strategy has an OnEvent callback.
	jobFlagEvents
)

// Runtime is the runtime context of the jobs bound in one pass: the handles callbacks read on every event and the
// engine Host. It is immutable once published (SetRuntime replaces it); the engine builds it, strategies never see it.
type Runtime struct {
	Host     Host
	Core     *core.State
	Clock    *btime.ClockState
	Prices   *marketstate.PriceState
	Symbols  *catalog.Catalog
	Exchange banexg.Venue
	// Plan is set only on the jobs of a PlanJob (startup planning); nil on every real job.
	Plan *PlanJob
}

func (s *StratJob) runtime() Runtime {
	if s == nil || s.rt == nil {
		return Runtime{}
	}
	return *s.rt
}

func (s *StratJob) setRuntime(rt Runtime) {
	if s == nil {
		return
	}
	if s.rt != nil && *s.rt == rt {
		return
	}
	next := rt // allocated only when the context changed
	s.rt = &next
}

// rebindMarket attaches the price state and market clock to the job, keeping the rest of its context. The trader
// calls it on every bar: an unchanged context allocates nothing.
func (s *StratJob) rebindMarket(prices *marketstate.PriceState, clock *btime.ClockState) {
	if s == nil {
		return
	}
	if s.rt != nil && s.rt.Prices == prices && s.rt.Clock == clock {
		return
	}
	next := Runtime{Prices: prices, Clock: clock}
	if cur := s.rt; cur != nil {
		next.Host, next.Core, next.Symbols, next.Exchange, next.Plan = cur.Host, cur.Core, cur.Symbols, cur.Exchange, cur.Plan
	}
	s.rt = &next
}

func (s *StratJob) host() Host {
	if s == nil || s.rt == nil {
		return nil
	}
	return s.rt.Host
}

func (s *StratJob) rtCore() *core.State {
	if s == nil || s.rt == nil {
		return nil
	}
	return s.rt.Core
}

func (s *StratJob) rtClock() *btime.ClockState {
	if s == nil || s.rt == nil {
		return nil
	}
	return s.rt.Clock
}

func (s *StratJob) rtPrices() *marketstate.PriceState {
	if s == nil || s.rt == nil {
		return nil
	}
	return s.rt.Prices
}

func (s *StratJob) rtSymbols() *catalog.Catalog {
	if s == nil || s.rt == nil {
		return nil
	}
	return s.rt.Symbols
}

// NewJob creates a job state with the default order permissions, its data hub and no runtime bound.
func NewJob(strategy *TradeStrat, env *ta.BarEnv, symbol *orm.Instrument, tf, account string) *StratJob {
	job := &StratJob{
		Strat: strategy, Env: env, Ins: symbol, TimeFrame: tf, Account: account,
	}
	job.DataHub = newJobDataHub(job)
	return job
}

// TakeProfitTarget defines one rung in a multi-stage take-profit ladder.
type TakeProfitTarget struct {
	Price             float64 `json:"price,omitempty"`                // Target trigger price (computed from Val/Rate on entry fill if 0) 止盈触发价格（为0时入场成交后按Val/Rate计算）
	Val               float64 `json:"val,omitempty"`                  // Absolute price distance from entry fill price 入场成交均价到止盈价的距离
	Rate              float64 `json:"rate,omitempty"`                 // Relative profit ratio from entry fill price (e.g. 0.02 = 2%) 相对入场成交均价的止盈比例（如0.02表示2%）
	Limit             float64 `json:"limit,omitempty"`                // Limit exit price after trigger (0 = market) 触发后限价单价格，0为市价
	ExitRate          float64 `json:"exit_rate,omitempty"`            // Fraction of initial position to close at this rung, in (0, 1] 本级退出占初始仓位比例，(0, 1]
	MoveSLToBreakeven bool    `json:"move_sl_to_breakeven,omitempty"` // Tighten remaining StopLoss to at least entry fill price 触发后是否将剩余仓位止损收紧至保本价
	Tag               string  `json:"tag,omitempty"`                  // Exit reason tag for this rung 止盈原因标签
}

/*
EnterReq
打开一个订单。默认开多。如需开空short=False
*/
type EnterReq struct {
	CommandID       string             // Stable request identity; callback actions derive it from their source event.
	Rolled          bool               // the entry continues a position closed at a contract roll (RollEntry)
	SignalSid       int32              // set by the order manager: the continuous instrument whose job owns the order, 0 = the order's own instrument
	Tag             string             // Entry signal 入场信号
	StratName       string             // Strategy Name 策略名称
	Short           bool               // Whether to short sell or not 是否做空
	OrderType       int                // 订单类型, core.OrderType*
	Limit           float64            // Limit price (with Stop > 0 submits a Stop-Limit entry) 限价单入场价格（同时设置Stop>0时为触发限价单Stop-Limit）
	Stop            float64            // Stop trigger price, buy orders enter when the price rises to the trigger price (vice versa for sell orders). 触发价格，做多订单时价格上涨到触发价格才触发（做空相反）
	CrossedStop     float64            // set by the engine: Stop of an entry that was already crossed and became a market order; its take-profit is validated against it
	OCOGroup        string             // One-Cancels-the-Other pending entry group identifier OCO挂单组标识（组内任一挂单入场成交后自动撤销其余未成交挂单）
	CostRate        float64            // The opening ratio is set to 1 times by default according to the configuration. Used for calculating LegalList 开仓倍率、默认按配置1倍。用于计算LegalCost
	RiskRate        float64            // Account equity risk ratio per trade (e.g. 0.01 = 1%); auto-computes LegalCost from stop-loss distance when Amount and LegalCost are unset 单笔止损最大亏损占当前AccountEquity的比例（如0.01表示1%），未指定Amount和LegalCost时结合止损距离自动计算LegalCost
	LegalCost       float64            // Spend the amount in fiat currency. Ignore CostRate when specified 花费法币金额。指定时忽略CostRate
	Leverage        float64            // Leverage ratio 杠杆倍数
	Amount          float64            // The number of admission targets is calculated by LegalList and price 入场标的数量，由LegalCost和price计算
	StopLossVal     float64            // The distance from the entry price to the stop loss price is used to calculate StopLoss 入场价格到止损价格的距离，用于计算StopLoss
	StopLoss        float64            // Stop loss trigger price 止损触发价格
	StopLossLimit   float64            // Stop loss limit price, does not provide the use of StopLoss 止损限制价格，不提供使用StopLoss
	StopLossRate    float64            // Stop loss exit ratio, 0 means all exits, needs to be between (0,1] 止损退出比例，0表示全部退出，需介于(0,1]之间
	StopLossTag     string             // Reason for Stop Loss 止损原因
	ActivationPrice float64            // Activation Price for Trailing Stop 追踪止损激活价格
	CallbackPct     float64            // Callback Percentage for Trailing Stop 追踪止损回调百分比, [0.05, 50]
	TakeProfitVal   float64            // The distance from the entry price to the take profit price is used to calculate TakeProfit 入场价格到止盈价格的距离，用于计算TakeProfit
	TakeProfit      float64            // Take profit trigger price 止盈触发价格
	TakeProfitLimit float64            // Profit taking limit price, TakeProfit is not available for use 止盈限制价格，不提供使用TakeProfit
	TakeProfitRate  float64            // Take profit exit ratio, 0 indicates full exit, needs to be between (0,1] 止盈退出比率，0表示全部退出，需介于(0,1]之间
	TakeProfitTag   string             // Reason for profit taking 止盈原因
	TakeProfits     []TakeProfitTarget // Multi-stage take-profit ladder 多级阶梯止盈目标列表
	StopBars        int                // If the entry limit order exceeds how many bars and is not executed, it will be cancelled 入场限价单超过多少个bar未成交则取消
	ClientID        string             // used as suffix of ClientOrderID to exchange
	Infos           map[string]string
	// advised is set when the advice gate decided by a posture, capAmount and capCost when it shrank the entry, see AdviceCap
	advised            bool
	adviceEntry        string // see AdviceEntryID
	adviceRecord       string // the decision record while its refusal is reported
	proposal           string // ticket of the proposal the entry was made from, see EnterProposal
	capAmount, capCost float64
	refusal            string // set when OpenOrder refuses the request without queuing it, see JobEngine.Refusal
	Log                bool   // 是否自动记录错误日志
	// DecisionTF is the timeframe of the auxiliary (Info) callback event the request is processed in; the order manager
	// fills it when the requests are drained, a backtest matches such an order on bars of that timeframe. Empty for requests
	// drained from the run timeframe callback. 请求被处理时所在辅助周期回调事件的周期，由订单管理器在取出请求时填写；回测按该周期的bar撮合
	DecisionTF string
}

/*
ExitReq
请求平仓
*/
type ExitReq struct {
	CommandID  string  // Same ID and payload replay without submitting a second action.
	Tag        string  // Exit signal 退出信号
	StratName  string  // Strategy Name 策略名称
	EnterTag   string  // Only exit orders with EnterTag as the entry signal 只退出入场信号为EnterTag的订单
	Dirt       int     // core.OdDirt* long/short/both
	OrderType  int     // 订单类型, core.OrderType*
	Limit      float64 // Limit order exit price, the order will be submitted as a limit order when specified 限价单退出价格，指定时订单将作为限价单提交
	ExitRate   float64 // Exit rate, default is 100%, which means all orders are exited 退出比率，默认100%即所有订单全部退出
	Amount     float64 // The number of targets to be exited. ExitRate is invalid when specified 要退出的标的数量。指定时ExitRate无效
	OrderID    int64   // Only exit specified orders 只退出指定订单
	UnFillOnly bool    // When True, exit orders which hasn't been filled only. True时只退出尚未入场的部分
	FilledOnly bool    // Only exit orders that have already entered when True True时只退出已入场的订单
	Force      bool    // Whether to force exit 是否强制退出
	Log        bool    // 是否自动记录错误日志
	// 071 (backtest data_gap exits only): the first bar after the hole. GapNextOpen is its open price (0 = unknown)
	// and GapRecoverMS the time it became known; the fill uses the worse (for the position) of the last close and
	// this open, at min(last bar + confirmation delay, GapRecoverMS).
	GapNextOpen  float64
	GapRecoverMS int64
	// SignalSid restricts the exit to orders owned by this continuous instrument (ormo.InOutOrder.SignalSid), 0 = any.
	SignalSid int32
	// DecisionTF: see EnterReq.DecisionTF.
	DecisionTF string
}

// Reasons counted by Host.AddFailOpen when an entry is refused.
var (
	FailOpenCostTooLess    = "CostTooLess"
	FailOpenBadDirtOrLimit = "BadDirtOrLimit"
	FailOpenNanNum         = "NanNum"
	FailOpenBadStopLoss    = "BadStopLoss"
	FailOpenBadTakeProfit  = "BadTakeProfit"
	FailOpenBarTooLate     = "BarTooLate"
	FailOpenNoEntry        = "NoEntry"
	FailOpenNumLimit       = "NumLimit"
	FailOpenNumLimitPol    = "NumLimitPol"
)
