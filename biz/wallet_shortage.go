package biz

import (
	"slices"
	"sync"

	"github.com/banbox/banbot/btime"
	"go.uber.org/zap"
)

// Kinds of FundShortageEvent.
const (
	FundShortMarginTopUp  = "margin_top_up" // the margin of an open order could not be raised to its requirement
	FundShortEntryReject  = "entry_reject"  // an entry was cancelled for lack of balance
	FundShortEntryReduced = "entry_reduced" // an entry was opened below the requested cost (min_open_rate)
)

// FundShortageEventMax bounds FundShortage.Events; the counters keep counting after it.
const FundShortageEventMax = 1000

// FundShortageEvent records one affected order. Required and Available are in Coin: the requested amount and the
// free balance (for margin_top_up, the margin the order should hold and the balance plus margin it already held).
type FundShortageEvent struct {
	TimeMS    int64   `json:"timeMS"`
	Kind      string  `json:"kind"`
	Order     string  `json:"order"`
	Coin      string  `json:"coin"`
	Required  float64 `json:"required"`
	Available float64 `json:"available"`
}

// FundShortage summarises where a wallet lacked cash. Rejected entries do not appear in the order list, so this is
// the only record of them. MarginTopUpFails counts every failed evaluation (one per order per bar);
// MarginTopUpOrders counts the orders affected and Events holds only the first failure of each.
type FundShortage struct {
	MarginTopUpFails  int                 `json:"marginTopUpFails"`
	MarginTopUpOrders int                 `json:"marginTopUpOrders"`
	EntryRejects      int                 `json:"entryRejects"`
	EntryReduced      int                 `json:"entryReduced"`
	Events            []FundShortageEvent `json:"events"`
}

type fundShortageLog struct {
	lock   sync.Mutex
	data   FundShortage
	margin map[string]bool
}

// FundShortage returns a copy of the shortages recorded by this wallet (a charge_on_bomb refill keeps them), or nil if there are none.
func (w *BanWallets) FundShortage() *FundShortage {
	if w == nil {
		return nil
	}
	w.shortage.lock.Lock()
	defer w.shortage.lock.Unlock()
	res := w.shortage.data
	if res.MarginTopUpFails+res.EntryRejects+res.EntryReduced == 0 {
		return nil
	}
	res.Events = slices.Clone(res.Events)
	return &res
}

// recordFundShortage warns on the first event of each kind and logs the rest at debug level.
func (w *BanWallets) recordFundShortage(event FundShortageEvent) {
	if w.runtimeBound {
		if w.runtimeClock != nil {
			event.TimeMS = w.runtimeClock.TimeMS()
		}
	} else {
		event.TimeMS = btime.TimeMS()
	}
	log := &w.shortage
	log.lock.Lock()
	var first bool
	switch event.Kind {
	case FundShortMarginTopUp:
		log.data.MarginTopUpFails++
		if log.margin[event.Order] {
			log.lock.Unlock()
			return
		}
		if log.margin == nil {
			log.margin = make(map[string]bool)
		}
		log.margin[event.Order] = true
		log.data.MarginTopUpOrders++
		first = log.data.MarginTopUpOrders == 1
	case FundShortEntryReject:
		log.data.EntryRejects++
		first = log.data.EntryRejects == 1
	case FundShortEntryReduced:
		log.data.EntryReduced++
		first = log.data.EntryReduced == 1
	}
	if len(log.data.Events) < FundShortageEventMax {
		log.data.Events = append(log.data.Events, event)
	}
	log.lock.Unlock()
	write := w.runtimeCore.Log().Debug
	if first {
		write = w.runtimeCore.Log().Warn
	}
	write("insufficient wallet balance", zap.String("kind", event.Kind), zap.String("od", event.Order),
		zap.String("coin", event.Coin), zap.Float64("required", event.Required),
		zap.Float64("available", event.Available))
}
