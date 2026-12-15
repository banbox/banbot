package ma

import (
	"fmt"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func ws(p *config.RunPolicyConfig) *strat.TradeStrat {
	return &strat.TradeStrat{

		Handlers: strat.Handlers{
			OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				if ev.Role == strat.DataRoleTrades {
					trades := ev.Trades

					last := trades[len(trades)-1]
					log.Info(fmt.Sprintf("OnWsTrades %v %v, %v", last.Timestamp, last.Price, last.Amount))

					return
				}
				if ev.Role == strat.DataRoleDepth {
					dep := ev.Depth

					bp1, bm1 := dep.Bids.Price[0], dep.Bids.Size[0]
					ap1, am1 := dep.Asks.Price[0], dep.Asks.Size[0]
					log.Info(fmt.Sprintf("OnWsDepth %v %v, %v,, %v, %v", dep.TimeStamp, bp1, bm1, ap1, am1))

					return
				}
				if ev.Role == strat.DataRoleLive {
					k := ev.LiveBar()

					log.Info(fmt.Sprintf("OnWsKline %v: %v", k.Time, k.Close))
					s.Enter(strat.Long, strat.Tag("long"), strat.Quiet())
					_, _, err := orders.ProcessJobOrders(s)
					if err != nil {
						log.Error("process order fail", zap.Error(err))
					}

					return
				}

				e := s.Env
				log.Info(fmt.Sprintf("OnBar %v: %v", e.TimeStop, e.Close.Get(0)))
			},

			OnDataSubs: func(s *strat.StratJob) []*strat.DataSub {
				return []*strat.DataSub{
					s.Feeds().Ws(strat.WsDepth, ""),
					s.Feeds().Ws(strat.WsTrade, ""),
					s.Feeds().Ws(strat.WsKline, ""),
				}
			},
		},
	}
}
