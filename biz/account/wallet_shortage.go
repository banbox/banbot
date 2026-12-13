package account

import (
	"slices"
	"sync"

	"go.uber.org/zap"
)

// Kinds of FundShortageEvent.
const (
	FundShortEntryReject  = "entry_reject"  // an entry was cancelled for lack of balance
	FundShortEntryReduced = "entry_reduced" // an entry was opened below the requested cost (min_open_rate)
)

// FundShortageEventMax bounds FundShortage.Events; the counters keep counting after it.
const FundShortageEventMax = 1000

// FundShortageEvent records one affected order. Required and Available are in Coin (the settlement currency of
// the instrument): what the order needs and the funds the ledger had for it.
type FundShortageEvent struct {
	TimeMS    int64   `json:"timeMS"`
	Kind      string  `json:"kind"`
	Order     string  `json:"order"`
	Coin      string  `json:"coin"`
	Required  float64 `json:"required"`
	Available float64 `json:"available"`
}

// FundShortage summarises where a wallet lacked cash. Rejected entries do not appear in the order list, so this is
// the only record of them. Margin is pooled over the account, so a position short of margin is not topped up:
// the account is liquidated when its equity falls to the maintenance margin.
type FundShortage struct {
	EntryRejects int                 `json:"entryRejects"`
	EntryReduced int                 `json:"entryReduced"`
	Events       []FundShortageEvent `json:"events"`
}

type fundShortageLog struct {
	lock sync.Mutex
	data FundShortage
}

// FundShortage returns a copy of the shortages recorded by this wallet (a charge_on_bomb refill keeps them), or nil if there are none.
func (w *VenueBalances) FundShortage() *FundShortage {
	if w == nil {
		return nil
	}
	w.shortage.lock.Lock()
	defer w.shortage.lock.Unlock()
	res := w.shortage.data
	if res.EntryRejects+res.EntryReduced == 0 {
		return nil
	}
	res.Events = slices.Clone(res.Events)
	return &res
}

// recordFundShortage warns on the first event of each kind and logs the rest at debug level.
func (w *VenueBalances) RecordFundShortage(event FundShortageEvent) {
	if w.runtimeClock != nil {
		event.TimeMS = w.runtimeClock.TimeMS()
	}
	log := &w.shortage
	log.lock.Lock()
	var first bool
	switch event.Kind {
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
	write := w.RuntimeCore.Log().Debug
	if first {
		write = w.RuntimeCore.Log().Warn
	}
	write("insufficient wallet balance", zap.String("kind", event.Kind), zap.String("od", event.Order),
		zap.String("coin", event.Coin), zap.Float64("required", event.Required),
		zap.Float64("available", event.Available))
}
