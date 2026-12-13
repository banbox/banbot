package sim

import (
	"testing"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/rule/profile"
)

func aShare(t testing.TB) execution.Instrument {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	rs, err := r.Resolve("cn_stock", &rule.Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY"})
	if err != nil {
		t.Fatal(err)
	}
	inst, err := execution.NewInstrument(execution.InstrumentSpec{ID: "600519.SH", Rules: rs, MoneyScale: 2, Calendar: "cn_stock"})
	if err != nil {
		t.Fatal(err)
	}
	return inst
}

// The bar matcher takes the band from the series row and the session from the calendar.
func TestOHLCMatchGuardedByBarLimits(t *testing.T) {
	inst := aShare(t)
	bar := &orm.SeriesOHLCV{Time: 1704160020000, Open: 11, High: 11, Low: 11, Close: 11, Volume: 1}
	order := OHLCOrder{OrderType: "limit", IsBuy: true, Enter: true, Price: 11, CreateAt: 1704160020000}
	profile := OHLCProfile{}
	if _, matched := profile.MatchPending(bar, order, 60, 0); !matched {
		t.Fatal("fixture: the plain matcher fills this order")
	}
	values := map[string]any{"limit_up": 11.0, "limit_down": 9.0}
	if _, matched, verdict, code := profile.MatchPendingGuarded(inst, bar, values, order, 60, 0, execution.MarketState{}); matched || verdict != execution.FillDeferred || code != "limit_up" {
		t.Fatalf("buy on a bar locked at limit-up: %v %v %s", matched, verdict, code)
	}
	order.IsBuy, order.Enter = false, false
	if _, matched, _, _ := profile.MatchPendingGuarded(inst, bar, values, order, 60, 0, execution.MarketState{}); !matched {
		t.Fatal("a sell at limit-up fills")
	}
	if _, matched, verdict, _ := profile.MatchPendingGuarded(inst, bar, nil, order, 60, 0, execution.MarketState{Status: rule.StatusSuspended}); matched || verdict != execution.FillRefused {
		t.Fatal("suspended bar matched")
	}
	if _, matched, _, code := profile.MatchPendingGuarded(inst, bar, nil, order, 60, 0, execution.MarketState{OutOfSession: true}); matched || code != execution.GuardOutOfSession {
		t.Fatal("out-of-session bar matched")
	}
}
