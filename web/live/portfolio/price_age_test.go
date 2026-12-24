package portfolio

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
)

// The open profit is dated by the oldest price behind it, and stale once one is older than a live decision reads
// or there is none.
func TestOpenPriceAge(t *testing.T) {
	prices := marketstate.NewPriceState()
	prices.SetParityCurrencies("USDT")
	h := &Portfolio{Core: &common.Core{Deps: &biz.RuntimeDeps{Market: &marketstate.MarketState{Prices: prices}}}}
	now := int64(1_000_000_000)
	for sid, at := range map[int32]int64{1: now - 1000, 2: now - marketstate.DecisionPriceMaxAgeMS - 1} {
		prices.SetBarPriceAt(at, &orm.Instrument{ID: sid, Symbol: "BTC/USDT", Quote: "USDT"}, 100)
	}
	order := func(sid int64, filled float64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{Sid: sid, Symbol: "BTC/USDT"}, Enter: &ormo.ExOrder{Filled: filled}}
	}
	for _, c := range []struct {
		orders []*ormo.InOutOrder
		at     int64
		stale  bool
	}{
		{nil, 0, false},
		{[]*ormo.InOutOrder{order(1, 1), order(2, 0)}, now - 1000, false},
		{[]*ormo.InOutOrder{order(1, 1), order(2, 1)}, now - marketstate.DecisionPriceMaxAgeMS - 1, true},
		{[]*ormo.InOutOrder{order(3, 1)}, 0, true},
	} {
		if at, stale := h.openPriceAge(c.orders, now); at != c.at || stale != c.stale {
			t.Fatalf("%d orders: got %d %v, want %d %v", len(c.orders), at, stale, c.at, c.stale)
		}
	}
}
