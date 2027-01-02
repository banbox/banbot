package strat

import "testing"

// An explicit limit entry whose Stop is not reached waits for it (Stop-Limit). As a bare limit it would cross
// the market at once and be validated against a price the protections were not set for.
func TestNormalizeEntryStopKeepsPendingStopOfLimitOrder(t *testing.T) {
	for _, test := range []struct {
		short bool
		stop  float64
	}{{stop: 110}, {short: true, stop: 90}} {
		req := &EnterReq{Short: test.short, Stop: test.stop}
		price := normalizeEntryStop(req, 100, true, true, false)
		if price != test.stop || req.Stop != test.stop || req.Limit != test.stop {
			t.Fatalf("%+v: price=%v stop=%v limit=%v", test, price, req.Stop, req.Limit)
		}
	}
}
