package strat

import (
	"testing"

	"github.com/banbox/banbot/core"
)

func TestNormalizeEntryStopConvertsCrossedLegacyStopToLimit(t *testing.T) {
	for _, test := range []struct {
		name                string
		short               bool
		stop, wantPrice     float64
		wantStop, wantLimit float64
	}{
		{name: "long crossed", stop: 90, wantPrice: 90, wantLimit: 90},
		{name: "short crossed", short: true, stop: 110, wantPrice: 110, wantLimit: 110},
		{name: "long pending", stop: 110, wantPrice: 100, wantStop: 110},
		{name: "short pending", short: true, stop: 90, wantPrice: 100, wantStop: 90},
	} {
		t.Run(test.name, func(t *testing.T) {
			req := &EnterReq{Short: test.short, Stop: test.stop}
			price := normalizeEntryStop(req, 100, false, true, true)
			if price != test.wantPrice || req.Stop != test.wantStop || req.Limit != test.wantLimit {
				t.Fatalf("price=%v stop=%v limit=%v, want price=%v stop=%v limit=%v",
					price, req.Stop, req.Limit, test.wantPrice, test.wantStop, test.wantLimit)
			}
		})
	}
}

func TestNormalizeEntryStopEntersCrossedStopAtMarket(t *testing.T) {
	for _, test := range []struct {
		short, backtest bool
		stop            float64
	}{{backtest: true, stop: 90}, {short: true, backtest: true, stop: 110}, {stop: 90}} {
		req := &EnterReq{Short: test.short, Stop: test.stop}
		price := normalizeEntryStop(req, 100, false, test.backtest, false)
		if price != 100 || req.Stop != 0 || req.Limit != 0 || req.OrderType != core.OrderTypeMarket || req.CrossedStop != test.stop {
			t.Fatalf("%+v: price=%v req=%+v", test, price, req)
		}
	}
	// an explicit limit order stays a limit order at the trigger price
	req := &EnterReq{Stop: 90}
	if price := normalizeEntryStop(req, 100, true, true, false); price != 90 || req.Limit != 90 || req.Stop != 0 {
		t.Fatalf("explicit limit: price=%v req=%+v", price, req)
	}
}
