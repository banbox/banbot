package engine

import (
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// OrderRequestObserver observes requests resolved inside the strategy API
// before they reach the backtest order manager.
type OrderRequestObserver func(job *strat.StratJob, timeMS int64, entry *strat.EnterReq, exit *strat.ExitReq, orders []*ormo.InOutOrder, rejection string)

// SetOrderRequestObserver is called outside replay, before or after strategy
// callbacks run. Live runtimes leave the observer unset.
func (s *State) SetOrderRequestObserver(observer OrderRequestObserver) {
	s.orderRequestObserver = observer
}
