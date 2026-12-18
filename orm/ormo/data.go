package ormo

const (
	InOutStatusInit = iota
	InOutStatusPartEnter
	InOutStatusFullEnter
	InOutStatusPartExit
	InOutStatusFullExit
	InOutStatusDelete
)

var InOutStatusMap = map[int64]string{
	InOutStatusInit:      "init",
	InOutStatusPartEnter: "partEnter",
	InOutStatusFullEnter: "fullEnter",
	InOutStatusPartExit:  "partExit",
	InOutStatusFullExit:  "fullExit",
	InOutStatusDelete:    "delete",
}

const (
	OdStatusInit = iota
	OdStatusPartOK
	OdStatusClosed
)

const (
	KeyStatusMsg = "status_msg"
)

const (
	OdInfoLegalCost       = "LegalCost"
	OdInfoStopAfter       = "StopAfter"
	OdInfoStopBars        = "StopBars"
	OdInfoStopLoss        = "StopLoss"
	OdInfoCallbackPct     = "CallbackPct"   // 跟踪止损回撤幅度，单位:百分之
	OdInfoActivePrice     = "ActivePrice"   // 跟踪止损激活价格
	OdInfoTrailingBest    = "TrailingBest"  // 跟踪止损利润最大时价格
	OdInfoTrailingID      = "TrailingID"    // 跟踪止损ID
	OdInfoLocalTrailing   = "LocalTrailing" // 本地跟踪止损降级标记
	OdInfoTakeProfit      = "TakeProfit"    // 单级止盈触发器
	OdInfoTakeProfits     = "TakeProfits"   // 多级阶梯止盈状态
	OdInfoOCOGroup        = "OCOGroup"      // OCO挂单组标识
	OdInfoSignalSid       = "SignalSid"     // continuous instrument whose signal opened an order that lives on an actual contract
	OdInfoSignalSymbol    = "SignalSymbol"
	OdInfoLocalStopLoss   = "LocalStopLoss"   // 仅本地监控止损，不预先挂交易所条件单
	OdInfoLocalTakeProfit = "LocalTakeProfit" // 仅本地监控止盈，不预先挂交易所条件单
	OdInfoClientID        = "ClientID"
	OdInfoRetry           = "Retry"
	OdInfoSLTP            = "SL_TP"
	OdInfoMktLimitEnter   = "MktLimitEnter" // 回测：入场限价单下单时已穿越参考价（可立即成交），成交在开盘价时按taker计费
	OdInfoMktLimitExit    = "MktLimitExit"  // 回测：出场限价单下单时已穿越参考价
	OdInfoTakerEnter      = "TakerEnter"    // 回测：入场按taker成交
	OdInfoTakerExit       = "TakerExit"     // 回测：出场按taker成交
)

const (
	OdActionEnter      = "Enter"
	OdActionExit       = "Exit"
	OdActionLimitEnter = "LimitEnter"
	OdActionLimitExit  = "LimitExit"
	OdActionStopLoss   = "StopLoss"
	OdActionTakeProfit = "TakeProfit"
	OdActionTrailing   = "Trailing"
)
