package strat

import "github.com/banbox/banbot/orm/ormo"

// OrderRequestObserver observes requests resolved inside the strategy API
// before they reach the backtest order manager.
type OrderRequestObserver func(job *StratJob, timeMS int64, entry *EnterReq, exit *ExitReq, orders []*ormo.InOutOrder, rejection string)

// SetOrderRequestObserver is called outside replay, before or after strategy
// callbacks run. Live runtimes leave the observer unset.
func (s *State) SetOrderRequestObserver(observer OrderRequestObserver) {
	s.orderRequestObserver = observer
}

func (s *StratJob) observeOrderRequest(entry *EnterReq, exit *ExitReq, orders []*ormo.InOutOrder, rejection string) {
	if s.jobState() != nil && s.jobState().orderRequestObserver != nil && !s.IsWarmUpState() {
		s.jobState().orderRequestObserver(s, s.runtimeTimeMS(), entry, exit, orders, rejection)
	}
}
