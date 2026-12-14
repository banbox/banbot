package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// A descriptor with dated rules checks every order against the rule set of the order's time: rounding, minimum
// quantity and notional, and fees.
func TestBookCheckOrderAppliesTheRulesOfItsTime(t *testing.T) {
	mk := func(minNotional, minQty, taker float64, step float64) *rule.RuleSet {
		rs, err := bookResolver.Resolve("crypto", &rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp,
			Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: step, MinQty: minQty, MinNotional: minNotional, Tick: 0.1,
			Taker: taker, Maker: taker, RatesKnown: true})
		if err != nil {
			t.Fatal(err)
		}
		return rs
	}
	const switchMS = 1_700_000_000_000
	oldRules := mk(0, 0, 0.0002, 0.0001) // before: no minimum, finer step, cheaper fee
	newRules := mk(100, 0.001, 0.0005, 0.001)
	at := func(ms int64) *rule.RuleSet {
		if ms < switchMS {
			return oldRules
		}
		return newRules
	}
	inst := bookInstrument(t, "BTC/USDT:USDT", "crypto", rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp,
		Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.001, MinQty: 0.001, MinNotional: 100, Tick: 0.1, Taker: 0.0005, Maker: 0.0002, RatesKnown: true},
		8, func(is *ledger.InstrumentSpec) { is.RulesAt, is.History = at, []*rule.RuleSet{oldRules, newRules} })
	if !inst.QuantityStep.Equal(bd("0.0001")) {
		t.Fatalf("the descriptor's step must be the finest of its history, got %s", inst.QuantityStep)
	}
	f := newBookFixture(t, "USDT", inst)
	f.deposit("USDT", "100000")

	// 0.0003 BTC at 20000 = 6 USDT: refused today, valid before the switch
	small := ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 0.0003, RefPrice: 20000}
	small.AtMS = switchMS - 1
	if plan, err := f.b.CheckOrder(small); err != nil || plan.Steps != 3 {
		t.Fatalf("an order of the old regime = %+v, %v", plan, err)
	}
	small.AtMS = switchMS
	_, err := f.b.CheckOrder(small)
	wantReject(t, err, "below_lot") // the new step is 0.001
	// above the new lot and below the new minimum notional
	mid := ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 0.002, RefPrice: 20000, AtMS: switchMS}
	_, err = f.b.CheckOrder(mid)
	wantReject(t, err, "below_min_notional")
	mid.AtMS = switchMS - 1
	if plan, err := f.b.CheckOrder(mid); err != nil || plan.Steps != 20 {
		t.Fatalf("the same order before the switch = %+v, %v", plan, err)
	}
	// without a time (and no event yet) the descriptor's own rules apply
	mid.AtMS = 0
	_, err = f.b.CheckOrder(mid)
	wantReject(t, err, "below_min_notional")
	// fees follow the time of the fill
	oldFee := ledger.InstrumentFee(inst, ledger.Buy, rule.OffsetNone, false, 20000, 20, switchMS-1, nil)
	newFee := ledger.InstrumentFee(inst, ledger.Buy, rule.OffsetNone, false, 20000, 20, switchMS, nil)
	if !oldFee.Total.Equal(bd("0.008")) || !newFee.Total.Equal(bd("0.02")) {
		t.Fatalf("fees %s / %s, want 0.008 / 0.02 (0.02 pct vs 0.05 pct of 40 USDT)", oldFee.Total, newFee.Total)
	}
}
