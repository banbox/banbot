package sim

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
	"github.com/banbox/banbot/orm"
)

// The market-rule guards are one implementation (ledger.Instrument.GuardFill) fed with the market state of a bar
// row. Backtest feeds it per matched bar (MatchPendingGuarded); paper feeds it through SettleHost.ObserveBar ->
// PaperAdapter.SetMarketState. The same bar row and the same order must therefore give the same verdict: filled
// or not filled. (An order the guard defers is kept working by the backtest and, for a limit order, by the paper
// venue; a deferred market order is rejected by the paper venue: both are "not filled".)
func TestPaperAndBacktestAgreeOnMarketGuards(t *testing.T) {
	inst := aShare(t)
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "Asia/Shanghai", From: 20240101, To: 20241231, Sessions: []calendar.Template{
		{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(hm string) int64 {
		v, err := time.ParseInLocation("2006-01-02 15:04", "2024-03-04 "+hm, loc)
		if err != nil {
			t.Fatal(err)
		}
		return v.UnixMilli()
	}
	cases := []struct {
		name       string
		start, end string
		values     map[string]any
		price      float64
		limit      bool
		wantFill   bool
	}{
		{"open in session", "10:00", "10:01", map[string]any{}, 10, true, true},
		{"limit-up lock, limit buy", "10:00", "10:01", map[string]any{"limit_up": 11.0, "limit_down": 9.0}, 11, true, false},
		{"limit-up lock, market buy", "10:00", "10:01", map[string]any{"limit_up": 11.0, "limit_down": 9.0}, 11, false, false},
		{"inside the band", "10:00", "10:01", map[string]any{"limit_up": 11.0, "limit_down": 9.0}, 10.5, true, true},
		{"suspended", "10:00", "10:01", map[string]any{"status": "suspended"}, 10, true, false},
		{"lunch break", "12:00", "12:01", map[string]any{}, 10, true, false},
		{"after the close", "15:00", "15:01", map[string]any{}, 10, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// backtest: the matcher of the bar
			bar := &orm.SeriesOHLCV{Time: at(tc.start), Open: tc.price, High: tc.price, Low: tc.price, Close: tc.price, Volume: 1}
			order := OHLCOrder{OrderType: "limit", IsBuy: true, Enter: true, Price: tc.price, CreateAt: bar.Time}
			if !tc.limit {
				order.OrderType = "market"
			}
			state := ledger.MarketState{}
			if status, ok := tc.values["status"].(string); ok {
				state.Status = status
			}
			state = state.SessionState(cal, bar.Time)
			_, backtestFill, _, _ := OHLCProfile{}.MatchPendingGuarded(inst, bar, tc.values, order, 60, 0, state)

			// paper: the same row through the settlement host, then the order
			paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1_000_000), dnum.Zero, dnum.Zero)
			if err != nil {
				t.Fatal(err)
			}
			host := venue.NewSettleHost([]venue.BanexgInstrument{{Symbol: "600519", Instrument: inst}},
				func(string) (*calendar.Calendar, bool) { return cal, true }, paper, func(ledger.BookEvent) error { return nil })
			if err := host.ObserveBar(t.Context(), "600519", at(tc.end), tc.values); err != nil {
				t.Fatal(err)
			}
			now := at(tc.end)
			price := dnum.NewFromFloat(tc.price)
			intent := ledger.OrderIntent{ID: "o1", PlanID: "p", Instrument: inst, Side: ledger.Buy, Steps: 100, SubmitAtMS: now,
				Observation: ledger.ExecutionObservation{Price: price, Bid: price, Ask: price, AtMS: now, ValidUntilMS: now + 1000}}
			if tc.limit {
				intent.Limit = price
			}
			receipt, err := paper.Submit(t.Context(), intent, "c1")
			if err != nil {
				t.Fatal(err)
			}
			paperFill := !receipt.Rejected && len(receipt.Fills) > 0
			if backtestFill != tc.wantFill || paperFill != tc.wantFill {
				t.Fatalf("backtest fill=%v paper fill=%v (rejected=%v), want %v", backtestFill, paperFill, receipt.Rejected, tc.wantFill)
			}
		})
	}
}

// A price band that the venue declares as a percentage is derived from the bar row's reference price (pre_settle
// of a futures row, pre_close of a stock row) when the row carries no limit columns: one function (ledger.BarBand)
// feeds the backtest matcher and the paper venue, so a buy at the derived limit-up is blocked in both and a buy
// one tick below fills in both.
func TestBacktestPaperPriceBandParity(t *testing.T) {
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatal(err)
	}
	build := func(name string, spec rule.Spec) ledger.Instrument {
		rs, err := r.Resolve(name, &spec)
		if err != nil {
			t.Fatal(err)
		}
		inst, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: spec.Symbol, Rules: rs, MoneyScale: 2})
		if err != nil {
			t.Fatal(err)
		}
		return inst
	}
	future := build("cn_future", rule.Spec{Symbol: "rb2410", Scope: "XSGE", Asset: "future", Kind: rule.KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY",
		Multiplier: 10, Tick: 1, Delivery: "cash", LimitUpPct: 0.1, LimitDownPct: 0.1})
	stock := build("cn_stock", rule.Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", LimitUpPct: 0.1, LimitDownPct: 0.1})
	cases := []struct {
		name   string
		inst   ledger.Instrument
		values map[string]any
		price  float64
		want   bool
	}{
		{"future at limit-up", future, map[string]any{"pre_settle": 3000.0}, 3300, false},
		{"future below limit-up", future, map[string]any{"pre_settle": 3000.0}, 3299, true},
		{"future, no reference", future, map[string]any{}, 3300, true},
		{"future, columns win", future, map[string]any{"pre_settle": 3000.0, "limit_up": 3400.0, "limit_down": 2600.0}, 3300, true},
		{"stock at limit-up", stock, map[string]any{"pre_close": 10.0}, 11, false},
		{"stock below limit-up", stock, map[string]any{"pre_close": 10.0}, 10.99, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bar := &orm.SeriesOHLCV{Time: 1704160020000, Open: tc.price, High: tc.price, Low: tc.price, Close: tc.price, Volume: 1}
			order := OHLCOrder{OrderType: "limit", IsBuy: true, Enter: true, Price: tc.price, CreateAt: bar.Time}
			_, backtestFill, _, _ := OHLCProfile{}.MatchPendingGuarded(tc.inst, bar, tc.values, order, 60, 0, ledger.MarketState{})

			paper, err := venue.NewPaperAdapter(dnum.NewFromInt(10_000_000), dnum.Zero, dnum.Zero)
			if err != nil {
				t.Fatal(err)
			}
			host := venue.NewSettleHost([]venue.BanexgInstrument{{Symbol: tc.inst.ID, Instrument: tc.inst}},
				func(string) (*calendar.Calendar, bool) { return nil, false }, paper, func(ledger.BookEvent) error { return nil })
			if err := host.ObserveBar(t.Context(), tc.inst.ID, bar.Time+60_000, tc.values); err != nil {
				t.Fatal(err)
			}
			now := bar.Time + 60_000
			price := dnum.NewFromFloat(tc.price)
			intent := ledger.OrderIntent{ID: "o1", PlanID: "p", Instrument: tc.inst, Side: ledger.Buy, Steps: 100, SubmitAtMS: now, Limit: price,
				Observation: ledger.ExecutionObservation{Price: price, Bid: price, Ask: price, AtMS: now, ValidUntilMS: now + 1000}}
			receipt, err := paper.Submit(t.Context(), intent, "c1")
			if err != nil {
				t.Fatal(err)
			}
			paperFill := !receipt.Rejected && len(receipt.Fills) > 0
			if backtestFill != tc.want || paperFill != tc.want {
				t.Fatalf("backtest fill=%v paper fill=%v, want %v", backtestFill, paperFill, tc.want)
			}
		})
	}
}
