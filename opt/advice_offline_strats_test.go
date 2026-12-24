package opt

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

// offKinds enters with every kind of order the examples do not use, one after the other: limit and stop entries that
// wait (and expire), take-profit, trailing stop, an explicit quantity, a risk-sized entry, OCO pairs, and entries the
// rules refuse.
const offKinds = "offline:kinds"

func init() {
	strat.AddStratGroup("offline", map[string]strat.FuncMakeStrat{"kinds": func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{Spec: strat.Spec{WarmupNum: 1, EachMaxLong: 3, EachMaxShort: 3}, Handlers: strat.Handlers{OnBar: enterEveryKind}}
	}})
}

func enterEveryKind(s *strat.StratJob) {
	n, price := s.Env.BarNum, s.Env.Close.Get(0)
	if n%12 == 11 {
		_ = s.Exit(strat.Tag("round"))
	}
	switch n % 60 {
	case 0:
		_ = s.Enter(strat.Long, strat.Tag("limit"), strat.Limit(price*0.996), strat.StopBars(4))
	case 6:
		_ = s.Enter(strat.Short, strat.Tag("stop"), strat.Stop(price*0.997), strat.StopLoss(price*1.01), strat.StopBars(5))
	case 12:
		_ = s.Enter(strat.Long, strat.Tag("profit"), strat.TakeProfit(price*1.006), strat.StopLoss(price*0.99))
	case 18:
		_ = s.Enter(strat.Short, strat.Tag("trail"), strat.Notional(800), strat.Trail(0, 0.6))
	case 24:
		_ = s.Enter(strat.Long, strat.Tag("amount"), strat.Amount(300/price))
	case 30:
		_ = s.Enter(strat.Long, strat.Tag("risk"), strat.Risk(0.002), strat.StopLoss(price*0.985))
	case 36:
		_ = s.Enter(strat.Long, strat.Tag("oco_up"), strat.Stop(price*1.004), strat.OCO("pair"), strat.StopBars(6))
		_ = s.Enter(strat.Short, strat.Tag("oco_down"), strat.Stop(price*0.996), strat.OCO("pair"), strat.StopBars(6))
	case 42:
		_ = s.Enter(strat.Long, strat.Tag("tiny"), strat.Notional(0.5))
		_ = s.Enter(strat.Long, strat.Tag("dust"), strat.Amount(0.00001))
	case 48:
		_ = s.Enter(strat.Long, strat.Tag("rate"), strat.Cost(0.5), strat.Limit(price*0.999), strat.TakeProfit(price*1.01))
	}
}
