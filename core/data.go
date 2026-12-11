package core

import (
	"context"
	"sync"

	"github.com/banbox/banexg"
)

var (
	RunMode      string // live / backtest / other
	RunEnv       string // prod / test / dry_run
	StartAt      int64  // start timestamp(13 digits) 启动时间，13位时间戳
	EnvReal      bool   // LiveMode && RunEnv != RunEnvDryRun submit the order to the exchange(run_env:prod/test) 提交订单到交易所run_env:prod/test
	LiveMode     bool   // Whether real-time mode(real trade/dry run) 是否是实时模式：实盘+模拟运行
	BackTestMode bool   // 回测模式
	CheckWallets bool   // Should the wallet be updated? 当前是否应该更新钱包
	LastBarMs    int64  // The end time of the last bar received, a 13-digit timestamp 上次收到bar的结束时间，13位时间戳
	LastCopiedMs int64  // 上次收到爬虫进程推送k线的时间戳
	NumTaCache   = 1500 // The number of historical values cached during indicator calculation, default 1500 指标计算时缓存的历史值数量，默认1500

	ExitCalls []func() // CALLBACK TO STOP EXECUTION 停止执行的回调

	CPUProfile bool
	MemProfile bool
	NetDisable bool

	SimOrderMatch bool // 是否正处于回测订单撮合
	NewNumInSim   int  // 撮合时创建新订单的数量
	ParallelOnBar bool // 是否启用并行OnBar执行

	// exitCallsLock protects the legacy process-wide cleanup list. Explicit
	// runtimes use State.OnExit; this lock keeps old callbacks safe when a
	// signal handler and the command defer race to drain them.
	exitCallsLock sync.Mutex

	ConcurNum = 2 // The maximum number of K-line tasks to be downloaded at the same time. If it is too high, a 429 current limit will occur. 最大同时下载K线任务数，过大会出现429限流
	Version   = "v1.0.0-beta.1"
	UIVersion = "v1.0.0-beta.1"
	SysLang   string // language code for current system 当前系统语言设置
)

type PrgCB func(done int, total int)

const (
	MSMinStamp = int64(1001894400000) // 2001-10-01T00:00:00.000Z
)

const (
	StepTotal      = 1000
	KBatchSize     = 900 // The maximum number of K lines returned by the exchange in a single request. When 1000, the API weight is too large. 单次请求交易所最大返回K线数量, 1000时api权重过大
	DefaultDateFmt = "2006-01-02 15:04:05"
	DateFmt        = "2006-01-02"
	DelayBatchMS   = 3000  // Number of milliseconds to defer batch logic 批量逻辑推迟的毫秒数
	PrefMinRate    = 0.001 // Job minimum opening ratio: the stake is scaled by it; the rule set rejects what falls below one lot job最低开仓比率，开单金额按此比率缩放，低于一手由规则拒绝
	AmtDust        = 1e-8
	DownKNumMin    = 100000 // 经测试，单个goroutine每分钟下载K线约100k个
)

const (
	RunModeLive     = "live"
	RunModeBackTest = "backtest"
	RunModeData     = "data"
	RunModeOther    = "other"
)

const (
	RunEnvProd   = "prod"
	RunEnvTest   = "test"
	RunEnvDryRun = "dry_run"
)

const (
	OdDirtShort = iota - 1
	OdDirtBoth
	OdDirtLong
)

const (
	WsSubKLine = "uohlcv"
	WsSubDepth = "depth"
	WsSubTrade = "trade"
)

const (
	EnterTagUnknown  = "unknown"
	EnterTagUserOpen = "user_open"
	EnterTagThird    = "third"
)

const (
	ExitTagUnknown      = "unknown"
	ExitTagCancel       = "cancel"
	ExitTagHedgeOff     = "hedge_off"
	ExitTagBotStop      = "bot_stop"
	ExitTagForceExit    = "force_exit"
	ExitTagNoMatch      = "no_match"
	ExitTagUserExit     = "user_exit"
	ExitTagThird        = "third"
	ExitTagCli          = "cli"
	ExitTagFatalErr     = "fatal_err"
	ExitTagPairDel      = "pair_del"
	ExitTagStopLoss     = "stop_loss"
	ExitTagSLTake       = "sl_take"
	ExitTagTrailingStop = "trailing_stop"
	ExitTagTakeProfit   = "take_profit"
	ExitTagDrawDown     = "draw_down"
	ExitTagDataStuck    = "data_stuck"
	ExitTagLiquidation  = "liquidation"
	ExitTagEnvEnd       = "env_end"
	ExitTagEntExp       = "ent_expire" // enter limit expired
	ExitTagExitDelay    = "exit_delay"
	ExitTagRoll         = "roll"         // the position on a continuous contract moved to the next contract
	ExitTagExpiryGuard  = "expiry_guard" // closed N trading days before the contract expires (an order, see Trader.expiryGuard)
	ExitTagExpiry       = "expiry"       // the ledger settled the dated contract or option at its expiry
	ExitTagExercise     = "exercise"     // the ledger exercised the option into the underlying
	ExitTagRedeem       = "redeem"       // the ledger redeemed the bond at maturity
)

// Liquidation causes (BtFeatureLevel 12), detail.json / run.json liquidated_cause.
const (
	LiquidationMargin         = "margin_liquidation" // the wallet margin check (unrealized loss > 99% of the balance)
	LiquidationEquityDepleted = "equity_depleted"    // account value (NAV) <= 0 without a margin call
)

var (
	Ctx        context.Context // Used to stop all goroutines at the same time 用于全部goroutine同时停止
	StopAll    func()          // Stop all robot threads 停止全部机器人线程
	BotRunning bool            // Is the robot running? 机器人是否正在运行
)

var (
	// OrderTypeEnums is indexed by the OrderType* constants; indexes 4+ are venue trigger order types.
	OrderTypeEnums = []string{"", banexg.OdTypeMarket, banexg.OdTypeLimit, OdTypeLimitMaker, banexg.OdTypeStopMarket,
		banexg.OdTypeStopLimit, banexg.OdTypeTakeProfitMarket, banexg.OdTypeTakeProfitLimit}
	WsSubMap = map[string]bool{
		WsSubKLine: true,
		WsSubDepth: true,
		WsSubTrade: true,
	}
)

const (
	OrderTypeEmpty = iota
	OrderTypeMarket
	OrderTypeLimit
	OrderTypeLimitMaker
)

// OdTypeLimitMaker is banbot's own order style name for a post-only limit order. banexg has no such order
// type: it is sent to a venue as banexg.OdTypeLimit with banexg.ParamPostOnly (see VenueOrderType).
const OdTypeLimitMaker = "limit_maker"

// VenueOrderType converts a banbot order type into the banexg order type and whether it is post-only.
func VenueOrderType(odType string) (string, bool) {
	if odType == OdTypeLimitMaker {
		return banexg.OdTypeLimit, true
	}
	return odType, false
}

var OdTypeMap = map[int]string{
	OrderTypeEmpty:      "empty",
	OrderTypeMarket:     "market",
	OrderTypeLimit:      "limit",
	OrderTypeLimitMaker: OdTypeLimitMaker,
}

const (
	OdChgNew       = iota // New order 新订单
	OdChgEnter            // Create an entry order 创建入场订单
	OdChgEnterFill        // Order entry completed 订单入场完成
	OdChgExit             // Order request to exit  订单请求退出
	OdChgExitFill         // Order exit completed 订单退出完成
)

const (
	AdjNone   = 1
	AdjFront  = 2
	AdjBehind = 3
)

const (
	VTypeUniform = iota // UNIFORM LINEAR DISTRIBUTION 均匀线性分布
	VTypeNorm           // Normal distribution, specifying mean and standard deviation 正态分布，指定均值和标准差
)
