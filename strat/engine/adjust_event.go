package engine

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// FnAdjEvent observes the adjustment events of the data layer (ex-dates and contract rolls).
type FnAdjEvent func(evt *orm.AdjEvent)

// AddAdjEventSub registers an observer of adjustment events. Observers run after the price levels of the
// affected jobs and orders were rescaled and before the warm-up replay of the instrument; the order manager
// uses the event to restate positions and cash in the ledger (ShareRatio, Actions), strategies to react.
func (s *State) AddAdjEventSub(cb FnAdjEvent) {
	if s == nil || cb == nil {
		return
	}
	s.adjEventMu.Lock()
	s.adjEventSubs = append(s.adjEventSubs, cb)
	s.adjEventMu.Unlock()
}

// ApplyAdjEvent is called by the feeder of an instrument when its adjustment factor changes (orm.AdjEvent), in
// back-test and live alike, before the bar that crosses the change is delivered. Only that instrument is touched:
//
//   - price levels held by the jobs trading it and by its open orders are multiplied by evt.LevelRatio
//     (RescaleLevels, ormo.InOutOrder.RescalePriceLevels). The rule is the same for every kind of event: a level
//     keeps its relative distance to the price series, i.e. it is multiplied by old factor / new factor: 0.5 for
//     a 2-for-1 split, (close - cash) / close for a cash dividend, new close / old close for a roll (the table
//     factor steps by old close / new close, so its inverse scales the old contract's levels). Quantities,
//     filled prices and cash are not touched: the execution ledger restates them from the same event.
//   - the DataHub views of the instrument's bars are cleared in every job (also in jobs of other instruments
//     that subscribed to it), so the replayed warm-up rebuilds them; the feeder resets the shared indicator
//     environments itself.
//   - observers registered with AddAdjEventSub are notified;
//   - the jobs trading the instrument get EvtCorpAction (EvtContractRoll for a roll) through TradeStrat.OnEvent,
//     unless the feeder absorbed the point while warming up (AdjEvent.Warmup).
func (s *State) ApplyAdjEvent(evt *orm.AdjEvent) {
	if s == nil || evt == nil || evt.Sid == 0 {
		return
	}
	ratio := evt.LevelRatio
	roll := evt.Kind == orm.AdjEventRoll
	if roll {
		// the continuous series trades from the new contract from now on
		s.NoteMapped(evt.Sid, evt.SubIns, evt.TimeMS)
	}
	seen := make(map[*ormo.InOutOrder]struct{})
	var notify []*strat.StratJob // the jobs trading the instrument, told after everything was restated
	rescale := func(orders []*ormo.InOutOrder) {
		for _, od := range orders {
			if od == nil || od.IOrder == nil || roll {
				// an order lives on an actual contract at raw prices of that contract: a roll moves no
				// price level of it (the roll handler closes it and opens the next leg at converted levels)
				continue
			}
			if _, ok := seen[od]; ok {
				continue
			}
			seen[od] = struct{}{}
			od.RescalePriceLevels(ratio)
		}
	}
	for _, job := range s.CollectJobs() {
		if job == nil {
			continue
		}
		if evt.Replayed && job.DataHub != nil {
			job.DataHub.ResetSid(orm.SeriesSourceKline, evt.Sid)
		}
		if job.Ins == nil || job.Ins.ID != evt.Sid {
			continue
		}
		Of(job).RescaleLevels(ratio)
		// the Hub's poller replaces these lists on its own goroutine: read them under the job's order lock
		long, short := job.Orders().Lists()
		rescale(long)
		rescale(short)
		notify = append(notify, job)
	}
	if s.runtimeOrders != nil && !roll {
		for _, account := range s.Accounts() {
			orders, lock := s.runtimeOrders.GetOpenODs(account)
			if lock == nil {
				continue
			}
			lock.Lock()
			for _, od := range orders {
				if od != nil && od.IOrder != nil && od.Sid == int64(evt.Sid) {
					rescale([]*ormo.InOutOrder{od})
				}
			}
			lock.Unlock()
		}
	}
	s.adjEventMu.RLock()
	subs := append([]FnAdjEvent(nil), s.adjEventSubs...)
	s.adjEventMu.RUnlock()
	for _, cb := range subs {
		cb(evt)
	}
	for _, job := range notify {
		Of(job).Eng().DeliverAdjEvent(evt) // EvtCorpAction / EvtContractRoll, before the warm-up replay; not for warm-up reads
	}
}

// RescaleLevels multiplies the price levels the job holds by ratio: the default stop-loss and take-profit
// prices, the best prices tracked per order (TPMaxs) and the prices of entry and exit requests not yet handed
// to the order manager. Distances (StopLossVal, TakeProfitVal, ladder Val) scale too; rates do not.
func (e Job) RescaleLevels(ratio float64) {
	s := e.StratJob
	if s == nil || ratio <= 0 || ratio == 1 {
		return
	}
	s.LongSLPrice *= ratio
	s.ShortSLPrice *= ratio
	s.LongTPPrice *= ratio
	s.ShortTPPrice *= ratio
	for id, price := range s.TPMaxs {
		s.TPMaxs[id] = price * ratio
	}
	for _, req := range s.Entrys {
		if req == nil {
			continue
		}
		req.Limit *= ratio
		req.Stop *= ratio
		req.StopLossVal *= ratio
		req.StopLoss *= ratio
		req.StopLossLimit *= ratio
		req.ActivationPrice *= ratio
		req.TakeProfitVal *= ratio
		req.TakeProfit *= ratio
		req.TakeProfitLimit *= ratio
		for i := range req.TakeProfits {
			req.TakeProfits[i].Price *= ratio
			req.TakeProfits[i].Val *= ratio
			req.TakeProfits[i].Limit *= ratio
		}
	}
	for _, req := range s.Exits {
		if req != nil {
			req.Limit *= ratio
		}
	}
}
