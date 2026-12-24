package core

// Actions of a StopEditFailure.
const (
	StopActionStopLoss   = "stop_loss"
	StopActionTakeProfit = "take_profit"
	StopActionTrailing   = "trailing"
)

// StopEditFailure is one stop, take-profit or trailing change of an order that was finally not applied.
type StopEditFailure struct {
	OrderID int64
	Action  string // StopAction*
	// Protective tells that the level limits a loss (stop loss, trailing), unlike a take profit.
	Protective bool
	// CorrelationID is the same in every report of this failure: the rule events and the bot's condition.
	CorrelationID string
	Reason        string
}
