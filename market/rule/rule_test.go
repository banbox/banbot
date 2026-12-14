package rule_test

import (
	"math"
	"testing"
	"time"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func newResolver(t testing.TB) *Resolver {
	t.Helper()
	r, err := profile.NewResolver()
	if err != nil {
		t.Fatalf("NewResolver: %v", err)
	}
	return r
}

func resolve(t testing.TB, profile string, spec Spec) *RuleSet {
	t.Helper()
	rs, err := newResolver(t).Resolve(profile, &spec)
	if err != nil {
		t.Fatalf("Resolve(%s, %s): %v", profile, spec.Symbol, err)
	}
	return rs
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*math.Max(1, math.Abs(b)) }

func dateMS(t testing.TB, date, tz string) int64 {
	t.Helper()
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	d, err := time.ParseInLocation(time.DateOnly, date, loc)
	if err != nil {
		t.Fatal(err)
	}
	return d.UnixMilli()
}

var (
	aShare   = Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: KindSpot, Quote: "CNY", Settle: "CNY"}
	aETF     = Spec{Symbol: "510300.SH", Scope: "XSHG", Asset: "etf", Kind: KindSpot, Quote: "CNY", Settle: "CNY"}
	usStock  = Spec{Symbol: "AAPL.US", Scope: "XNAS", Asset: "stock", Kind: KindSpot, Quote: "USD", Settle: "USD"}
	hkStock  = Spec{Symbol: "0700.HK", Scope: "XHKG", Asset: "stock", Kind: KindSpot, Quote: "HKD", Settle: "HKD", Lot: 100}
	btcSpot  = Spec{Symbol: "BTC/USDT", Scope: "binance", Asset: "crypto", Kind: KindSpot, Base: "BTC", Quote: "USDT", Settle: "USDT", QtyStep: 0.00001, Tick: 0.01, MinQty: 0.0001, MinNotional: 5}
	btcPerp  = Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", QtyStep: 0.001, Tick: 0.1, MinQty: 0.001, MinNotional: 5, MaxLeverage: 125, Maker: 0.00018, Taker: 0.00045}
	btcCoinM = Spec{Symbol: "BTC/USD:BTC", Scope: "binance", Asset: "crypto", Kind: KindPerp, Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true, Multiplier: 100, QtyStep: 1, Tick: 0.1, MinQty: 1}
	ifFut    = Spec{Symbol: "IF2612", Scope: "CCFX", Asset: "future", Kind: KindFuture, Product: "IF", Quote: "CNY", Settle: "CNY", Tick: 0.2}
	rbFut    = Spec{Symbol: "rb2701", Scope: "XSGE", Cover: "close_today", Asset: "future", Kind: KindFuture, Product: "rb", Quote: "CNY", Settle: "CNY", Tick: 1}
	esFut    = Spec{Symbol: "ESH7", Scope: "XCME", Asset: "future", Kind: KindFuture, Product: "ES", Quote: "USD", Settle: "USD", Multiplier: 50, Tick: 0.25}
	eurUsd   = Spec{Symbol: "EUR/USD", Scope: "saxo", Asset: "forex", Kind: KindSpot, Base: "EUR", Quote: "USD", Settle: "USD", QtyStep: 1000, Tick: 0.00001}
	usBond   = Spec{Symbol: "US91282CKQ33", Scope: "ibkr", Asset: "bond", Kind: KindSpot, Quote: "USD", Settle: "USD"}
)

func TestEmbeddedProfiles(t *testing.T) {
	r := newResolver(t)
	want := []string{"bond", "cn_future", "cn_stock", "crypto", "forex", "hk_stock", "us_future", "us_stock"}
	got := r.Profiles()
	if len(got) != len(want) {
		t.Fatalf("profiles = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("profiles = %v, want %v", got, want)
		}
	}
	specs := map[string][]Spec{"bond": {usBond}, "cn_future": {ifFut, rbFut}, "cn_stock": {aShare, aETF}, "crypto": {btcSpot, btcPerp, btcCoinM},
		"forex": {eurUsd}, "hk_stock": {hkStock}, "us_future": {esFut}, "us_stock": {usStock}}
	for name, list := range specs {
		for _, s := range list {
			if _, err := r.Resolve(name, &s); err != nil {
				t.Errorf("%s/%s: %v", name, s.Symbol, err)
			}
		}
	}
}

func TestRoundQty(t *testing.T) {
	frac := usStock
	frac.Fractional, frac.QtyStep = true, 0.0001
	capped := btcPerp
	capped.MaxQty = 100
	cases := []struct {
		name     string
		profile  string
		spec     Spec
		isOpen   bool
		qty      float64
		sellable float64
		want     float64
		why      Reason
	}{
		{"a-share buy rounds to 100", "cn_stock", aShare, true, 250, 0, 200, OK},
		{"a-share buy below one lot", "cn_stock", aShare, true, 99, 0, 0, BelowLot},
		{"a-share partial sell stays on lots", "cn_stock", aShare, false, 150, 250, 100, OK},
		{"a-share sell all includes odd lot", "cn_stock", aShare, false, 250, 250, 250, OK},
		{"a-share sell more than sellable is capped", "cn_stock", aShare, false, 300, 250, 250, OK},
		{"a-share odd position sold whole", "cn_stock", aShare, false, 50, 50, 50, OK},
		{"a-share part of an odd position", "cn_stock", aShare, false, 30, 50, 0, BelowLot},
		{"a-share T+1 nothing sellable", "cn_stock", aShare, false, 100, 0, 0, NotSellable},
		{"hk lot from spec", "hk_stock", hkStock, true, 1234, 0, 1200, OK},
		{"hk odd lot sold whole", "hk_stock", hkStock, false, 1234, 1234, 1234, OK},
		{"us whole shares", "us_stock", usStock, true, 12.7, 0, 12, OK},
		{"us sell any quantity", "us_stock", usStock, false, 3, 10, 3, OK},
		{"us fractional", "us_stock", frac, true, 1.23456, 0, 1.2345, OK},
		{"us fractional below step", "us_stock", frac, true, 0.00004, 0, 0, BelowLot},
		{"crypto step", "crypto", btcPerp, true, 0.0299999, 0, 0.029, OK},
		{"crypto float noise on grid", "crypto", btcPerp, true, 0.3, 0, 0.3, OK},
		{"crypto sum of steps", "crypto", btcPerp, true, 0.1 + 0.2, 0, 0.3, OK},
		{"crypto below min qty", "crypto", btcSpot, true, 0.00005, 0, 0, BelowMinQty},
		{"crypto close dust below step", "crypto", btcPerp, false, 1, 0.0005, 0, BelowLot},
		{"crypto close below min qty", "crypto", btcSpot, false, 0.00005, 0.00005, 0, BelowMinQty},
		{"crypto partial close", "crypto", btcPerp, false, 0.0127, 0.05, 0.012, OK},
		{"max qty cuts", "crypto", capped, true, 250.5, 0, 100, OK},
		{"future whole contracts", "cn_future", ifFut, true, 2.9, 0, 2, OK},
		{"future below one contract", "cn_future", ifFut, true, 0.9, 0, 0, BelowLot},
		{"zero qty", "cn_stock", aShare, true, 0, 0, 0, BadInput},
		{"nan qty", "cn_stock", aShare, true, math.NaN(), 0, 0, BadInput},
		{"inf qty", "cn_stock", aShare, true, math.Inf(1), 0, 0, BadInput},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, why := resolve(t, c.profile, c.spec).RoundQty(c.isOpen, c.qty, c.sellable)
			if got != c.want || why != c.why {
				t.Fatalf("RoundQty = %v, %q; want %v, %q", got, why, c.want, c.why)
			}
		})
	}
}

func TestOddLotModes(t *testing.T) {
	r := NewEmptyResolver()
	if err := profile.Load(r, []byte(`
name: p
default: {sizing: {lot: 100, qty_step: 1, min_qty: 100, odd_lot: none}}
rules:
  - {match: {asset: a}, set: {sizing: {odd_lot: any}}}
  - {match: {asset: c}, set: {sizing: {odd_lot: close_all}}}
  - {match: {asset: s}, set: {sizing: {odd_lot: sell}}}
`)); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		asset         string
		qty, sellable float64
		want          float64
		why           Reason
	}{
		{"n", 150, 150, 100, OK}, // none: always on the lot grid
		{"n", 50, 50, 0, BelowLot},
		{"a", 150, 400, 150, OK}, // any: quantity step, minimum still applies
		{"a", 50, 400, 0, BelowMinQty},
		{"s", 150, 400, 150, OK}, // sell: the same for reductions
		{"s", 50, 400, 0, BelowMinQty},
		{"c", 150, 400, 100, OK}, // close_all: odd part only with the whole position
		{"c", 50, 50, 50, OK},
	}
	for _, c := range cases {
		rs, err := r.Resolve("p", &Spec{Symbol: c.asset, Asset: c.asset})
		if err != nil {
			t.Fatal(err)
		}
		if got, why := rs.RoundQty(false, c.qty, c.sellable); got != c.want || why != c.why {
			t.Errorf("%s close %v of %v = %v, %q; want %v, %q", c.asset, c.qty, c.sellable, got, why, c.want, c.why)
		}
	}
	// Opening orders leave the lot grid only with "any".
	for asset, want := range map[string]float64{"n": 200, "c": 200, "s": 200, "a": 250} {
		rs, _ := r.Resolve("p", &Spec{Symbol: asset, Asset: asset})
		if got, why := rs.RoundQty(true, 250.5, 0); got != want || why != OK {
			t.Errorf("%s open 250.5 = %v, %q; want %v", asset, got, why, want)
		}
	}
}

func TestRoundPrice(t *testing.T) {
	cases := []struct {
		name    string
		profile string
		spec    Spec
		price   float64
		side    Side
		want    float64
		why     Reason
	}{
		{"hk band 0.5-10 buy down", "hk_stock", hkStock, 9.997, Buy, 9.995, OK},
		{"hk sell up crosses band", "hk_stock", hkStock, 9.997, Sell, 10, OK},
		{"hk band 10-20 buy", "hk_stock", hkStock, 10.004, Buy, 10, OK},
		{"hk band 10-20 sell", "hk_stock", hkStock, 10.004, Sell, 10.01, OK},
		{"hk band 20-50", "hk_stock", hkStock, 33.33, Buy, 33.32, OK},
		{"hk band 50-100", "hk_stock", hkStock, 60.03, Buy, 60, OK},
		{"hk band 200-500", "hk_stock", hkStock, 388.5, Sell, 388.6, OK},
		{"hk band above 5000", "hk_stock", hkStock, 5003, Buy, 5000, OK},
		{"hk penny band", "hk_stock", hkStock, 0.2495, 0, 0.25, OK},
		{"hk on tick unchanged", "hk_stock", hkStock, 388.6, Buy, 388.6, OK},
		{"us sub-dollar", "us_stock", usStock, 0.12345, Buy, 0.1234, OK},
		{"us sell up", "us_stock", usStock, 1.001, Sell, 1.01, OK},
		{"us nearest", "us_stock", usStock, 187.126, 0, 187.13, OK},
		{"a-share tick", "cn_stock", aShare, 1688.888, Buy, 1688.88, OK},
		{"etf tick from asset rule", "cn_stock", aETF, 3.9876, Buy, 3.987, OK},
		{"float noise on tick", "cn_stock", aShare, 0.1 + 0.2, Sell, 0.3, OK},
		{"spec tick", "cn_future", ifFut, 4000.35, Sell, 4000.4, OK},
		{"quarter tick", "us_future", esFut, 5000.3, Buy, 5000.25, OK},
		{"no grid keeps price", "bond", usBond, 99.123456, Buy, 99.123456, OK},
		{"rounds to zero", "cn_stock", aShare, 0.004, Buy, 0, BadInput},
		{"negative", "cn_stock", aShare, -1, Buy, 0, BadInput},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, why := resolve(t, c.profile, c.spec).RoundPrice(c.price, c.side)
			if got != c.want || why != c.why {
				t.Fatalf("RoundPrice = %v, %q; want %v, %q", got, why, c.want, c.why)
			}
		})
	}
	// Spec.Ticks replaces the profile ladder.
	custom := hkStock
	custom.Ticks = []TickBand{{Upto: 100, Tick: 0.5}, {Tick: 1}}
	rs := resolve(t, "hk_stock", custom)
	if got := rs.TickAt(50); got != 0.5 {
		t.Errorf("TickAt(50) = %v, want 0.5", got)
	}
	if got := rs.TickAt(100); got != 1 {
		t.Errorf("TickAt(100) = %v, want 1", got)
	}
}

func TestQtyFromCost(t *testing.T) {
	small := btcSpot
	small.MinQty = 0
	cases := []struct {
		name                  string
		profile               string
		spec                  Spec
		cost, price, leverage float64
		want                  float64
		why                   Reason
	}{
		{"a-share full payment", "cn_stock", aShare, 10000, 12.34, 0, 800, OK},
		{"a-share leverage ignored in cash mode", "cn_stock", aShare, 10000, 12.34, 5, 800, OK},
		{"a-share below one lot", "cn_stock", aShare, 1000, 12.34, 0, 0, BelowLot},
		{"index future multiplier and margin", "cn_future", ifFut, 300000, 4000, 0, 2, OK}, // 4000×300×0.12 = 144000 per lot
		{"index future below one lot", "cn_future", ifFut, 100000, 4000, 0, 0, BelowLot},
		{"us future spec multiplier", "us_future", esFut, 100000, 5000, 0, 4, OK}, // 5000×50×0.1 = 25000
		{"perp with leverage", "crypto", btcPerp, 100, 50000, 10, 0.02, OK},
		{"perp default leverage 1", "crypto", btcPerp, 100, 50000, 0, 0.002, OK},
		{"perp leverage capped by spec", "crypto", btcPerp, 100, 50000, 500, 0.25, OK}, // 125x
		{"spot below min notional", "crypto", small, 4, 50000, 0, 0, BelowMinNotional},
		{"spot below min qty", "crypto", btcSpot, 4, 50000, 0, 0, BelowMinQty},
		{"inverse contracts", "crypto", btcCoinM, 0.01, 50000, 1, 5, OK}, // 0.01 BTC × 50000 / 100 USD
		{"inverse with leverage", "crypto", btcCoinM, 0.01, 50000, 10, 50, OK},
		{"forex margin rate", "forex", eurUsd, 1000, 1.1, 0, 27000, OK}, // 1000/0.0333/1.1 = 27300.03
		{"bond percent of par", "bond", usBond, 9950, 99.5, 0, 10000, OK},
		{"bad cost", "cn_stock", aShare, 0, 10, 0, 0, BadInput},
		{"bad price", "cn_stock", aShare, 1000, 0, 0, 0, BadInput},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, why := resolve(t, c.profile, c.spec).QtyFromCost(Buy, c.cost, c.price, c.leverage)
			if got != c.want || why != c.why {
				t.Fatalf("QtyFromCost = %v, %q; want %v, %q", got, why, c.want, c.why)
			}
		})
	}
}

func TestValuation(t *testing.T) {
	stock, perp, inv, fut := resolve(t, "cn_stock", aShare), resolve(t, "crypto", btcPerp), resolve(t, "crypto", btcCoinM), resolve(t, "cn_future", ifFut)
	cases := []struct {
		name      string
		got, want float64
	}{
		{"stock notional", stock.Notional(10, 300), 3000},
		{"stock margin is full value", stock.InitMargin(Buy, 10, 300, 3), 3000},
		{"stock long pnl", stock.PnL(Buy, 10, 11, 300), 300},
		{"perp notional", perp.Notional(50000, 0.02), 1000},
		{"perp margin default 1x", perp.InitMargin(Buy, 50000, 0.02, 0), 1000},
		{"perp margin 10x", perp.InitMargin(Buy, 50000, 0.02, 10), 100},
		{"perp margin capped at 125x", perp.InitMargin(Buy, 50000, 0.02, 1000), 8},
		{"perp maint", perp.MaintMargin(Buy, 50000, 0.02), 5},
		{"perp short pnl", perp.PnL(Sell, 50000, 49000, 0.02), 20},
		{"perp long loss", perp.PnL(Buy, 50000, 49000, 0.02), -20},
		{"inverse notional in base", inv.Notional(50000, 10), 0.02},
		{"inverse quote value", inv.QuoteValue(50000, 10), 1000},
		{"inverse margin 5x", inv.InitMargin(Buy, 50000, 10, 5), 0.004},
		{"inverse long pnl", inv.PnL(Buy, 50000, 40000, 10), 10 * 100 * (1.0/50000 - 1.0/40000)},
		{"inverse short pnl", inv.PnL(Sell, 50000, 40000, 10), -10 * 100 * (1.0/50000 - 1.0/40000)},
		{"inverse zero price", inv.PnL(Buy, 0, 40000, 10), 0},
		{"future notional with product multiplier", fut.Notional(4000, 2), 2400000},
		{"future margin rate", fut.InitMargin(Buy, 4000, 2, 0), 288000},
		{"future margin ignores leverage", fut.InitMargin(Buy, 4000, 2, 50), 288000},
		{"future short pnl", fut.PnL(Sell, 4000, 3990, 2), 6000},
	}
	for _, c := range cases {
		if !near(c.got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if stock.Multiplier() != 1 || fut.Multiplier() != 300 || !inv.Inverse() || perp.Inverse() {
		t.Errorf("multiplier/inverse accessors wrong")
	}
}

func TestMarginTiers(t *testing.T) {
	r := NewEmptyResolver()
	if err := profile.Load(r, []byte(`
name: p
default:
  margin:
    mode: leverage
    leverage: 2
    max_leverage: 100
    maint: 0.004
    tiers:
      - {upto: 50000, max_leverage: 100, maint: 0.004}
      - {upto: 250000, max_leverage: 50, maint: 0.005}
      - {upto: 0, max_leverage: 20, maint: 0.01}
rules:
  - match: {asset: fixed}
    set:
      margin:
        mode: rate
        rate: 0.1
        tiers:
          - {upto: 1000000, rate: 0.1}
          - {upto: 0, rate: 0.2}
`)); err != nil {
		t.Fatal(err)
	}
	lev, _ := r.Resolve("p", &Spec{Symbol: "L"})
	fixed, _ := r.Resolve("p", &Spec{Symbol: "F", Asset: "fixed"})
	cases := []struct {
		name      string
		got, want float64
	}{
		{"default leverage", lev.InitMargin(Buy, 100, 100, 0), 5000},
		{"tier 1 allows 100x", lev.InitMargin(Buy, 100, 100, 100), 100},
		{"tier 2 caps at 50x", lev.InitMargin(Buy, 100, 1000, 100), 2000},
		{"tier 3 caps at 20x", lev.InitMargin(Buy, 100, 10000, 100), 50000},
		{"tier 2 maint", lev.MaintMargin(Buy, 100, 1000), 500},
		{"tier 3 maint", lev.MaintMargin(Buy, 100, 10000), 10000},
		{"rate tier 1", fixed.InitMargin(Buy, 100, 1000, 0), 10000},
		{"rate tier 2", fixed.InitMargin(Buy, 100, 20000, 0), 400000},
	}
	for _, c := range cases {
		if !near(c.got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	// 3000 of collateral at 100x would be 300000 notional, which only allows 20x.
	if q, why := lev.QtyFromCost(Buy, 3000, 100, 100); why != OK || !near(q, 600) {
		t.Errorf("QtyFromCost in a stricter tier = %v, %q; want 600", q, why)
	}
}

func TestTradability(t *testing.T) {
	stock, perp, spot := resolve(t, "cn_stock", aShare), resolve(t, "crypto", btcPerp), resolve(t, "crypto", btcSpot)
	susp, closeOnly, risk := aShare, btcPerp, aShare
	susp.Status, closeOnly.Status, risk.Status = StatusSuspended, StatusCloseOnly, StatusRisk
	halted, reduce, st := resolve(t, "cn_stock", susp), resolve(t, "crypto", closeOnly), resolve(t, "cn_stock", risk)

	open := []struct {
		name string
		rs   *RuleSet
		side Side
		want Reason
	}{
		{"stock buy", stock, Buy, OK},
		{"stock short", stock, Sell, NoShort},
		{"spot short", spot, Sell, NoShort},
		{"perp short", perp, Sell, OK},
		{"suspended", halted, Buy, Suspended},
		{"close only", reduce, Buy, CloseOnly},
		{"risk warning still trades", st, Buy, OK},
	}
	for _, c := range open {
		if got := c.rs.CanOpen(c.side); got != c.want {
			t.Errorf("CanOpen %s = %q, want %q", c.name, got, c.want)
		}
	}
	closes := []struct {
		name          string
		rs            *RuleSet
		qty, sellable float64
		want          Reason
	}{
		{"T+1 bought today", stock, 100, 0, NotSellable},
		{"T+1 yesterday's part", stock, 100, 100, OK},
		{"T+1 more than unlocked", stock, 300, 100, ExceedsSellable},
		{"suspended", halted, 100, 100, Suspended},
		{"close only may reduce", reduce, 0.01, 0.02, OK},
		{"bad qty", stock, 0, 100, BadInput},
	}
	for _, c := range closes {
		if got := c.rs.CanClose(c.qty, c.sellable); got != c.want {
			t.Errorf("CanClose %s = %q, want %q", c.name, got, c.want)
		}
	}
	if stock.SellLockDays() != 1 || perp.SellLockDays() != 0 {
		t.Errorf("SellLockDays: stock %d perp %d", stock.SellLockDays(), perp.SellLockDays())
	}

	status := []struct {
		status string
		isOpen bool
		want   Reason
	}{
		{"", true, OK}, {StatusSuspended, true, Suspended}, {StatusSuspended, false, Suspended},
		{StatusCloseOnly, true, CloseOnly}, {StatusCloseOnly, false, OK}, {StatusDelisting, true, OK}, {StatusRisk, true, OK},
	}
	for _, c := range status {
		if got := StatusReason(c.status, c.isOpen); got != c.want {
			t.Errorf("StatusReason(%q, %v) = %q, want %q", c.status, c.isOpen, got, c.want)
		}
	}

	sessions := []struct {
		rs   *RuleSet
		kind string
		want SessionMode
	}{
		{stock, "regular", SessionContinuous}, {stock, "open_auc", SessionAuction}, {stock, "close_auc", SessionAuction},
		{resolve(t, "us_stock", usStock), "pre", SessionClosed}, {resolve(t, "us_stock", usStock), "regular", SessionContinuous},
		{perp, "anything", SessionContinuous},
	}
	for _, c := range sessions {
		if got := c.rs.SessionMode(c.kind); got != c.want {
			t.Errorf("SessionMode(%s) = %v, want %v", c.kind, got, c.want)
		}
	}
}

func TestFillBlocked(t *testing.T) {
	stock, us := resolve(t, "cn_stock", aShare), resolve(t, "us_stock", usStock)
	cases := []struct {
		name            string
		rs              *RuleSet
		side            Side
		price, up, down float64
		tick            float64
		want            Reason
	}{
		{"buy at limit up", stock, Buy, 11, 11, 9, 0, LimitUp},
		{"sell at limit up fills", stock, Sell, 11, 11, 9, 0, OK},
		{"sell at limit down", stock, Sell, 9, 11, 9, 0, LimitDown},
		{"buy at limit down fills", stock, Buy, 9, 11, 9, 0, OK},
		{"buy one tick below limit up", stock, Buy, 10.99, 11, 9, 0, OK},
		{"sell one tick above limit down", stock, Sell, 9.01, 11, 9, 0, OK},
		{"float noise at the limit", stock, Buy, 10 * 1.1, 11, 9, 0, LimitUp},
		{"above the band", stock, Sell, 11.5, 11, 9, 0, LimitUp},
		{"below the band", stock, Buy, 8.5, 11, 9, 0, LimitDown},
		{"inside the band", stock, Buy, 10, 11, 9, 0, OK},
		{"unknown limits", stock, Buy, 11, 0, 0, 0, OK},
		{"explicit tick tolerance", stock, Buy, 10.96, 11, 9, 0.1, LimitUp},
		{"no lock rule: fills at the limit", us, Buy, 11, 11, 9, 0, OK},
		{"no lock rule: still inside the band", us, Buy, 11.5, 11, 9, 0, LimitUp},
	}
	for _, c := range cases {
		if got := c.rs.FillBlocked(c.side, c.price, c.up, c.down, c.tick); got != c.want {
			t.Errorf("%s = %q, want %q", c.name, got, c.want)
		}
	}
}

func TestSplitClose(t *testing.T) {
	fifo := ifFut
	fifo.Symbol, fifo.Cover = "IF2701", "yesterday_first"
	shfe, cffex, plain := resolve(t, "cn_future", rbFut), resolve(t, "cn_future", fifo), resolve(t, "cn_future", ifFut)
	perp, stock := resolve(t, "crypto", btcPerp), resolve(t, "cn_stock", aShare)
	r := NewEmptyResolver()
	if err := profile.Load(r, []byte("name: p\ndefault: {position: {mode: hedge, cover: today_first}}\nrules:\n  - {match: {asset: h}, set: {position: {cover: none}}}")); err != nil {
		t.Fatal(err)
	}
	todayFirst, _ := r.Resolve("p", &Spec{Symbol: "T"})
	hedge, _ := r.Resolve("p", &Spec{Symbol: "H", Asset: "h"})
	if !shfe.Hedged() || stock.Hedged() {
		t.Fatalf("Hedged: shfe %v stock %v", shfe.Hedged(), stock.Hedged())
	}
	cases := []struct {
		name           string
		rs             *RuleSet
		qty, today, yd float64
		want           []CloseLeg
		why            Reason
	}{
		{"explicit: yesterday only", shfe, 2, 3, 5, []CloseLeg{{OffsetCloseYesterday, OffsetCloseYesterday, 2}}, OK},
		{"explicit: spills into today", shfe, 7, 3, 5, []CloseLeg{{OffsetCloseYesterday, OffsetCloseYesterday, 5}, {OffsetCloseToday, OffsetCloseToday, 2}}, OK},
		{"explicit: today only", shfe, 2, 3, 0, []CloseLeg{{OffsetCloseToday, OffsetCloseToday, 2}}, OK},
		{"explicit: everything", shfe, 8, 3, 5, []CloseLeg{{OffsetCloseYesterday, OffsetCloseYesterday, 5}, {OffsetCloseToday, OffsetCloseToday, 3}}, OK},
		{"explicit: too much", shfe, 9, 3, 5, nil, ExceedsSellable},
		{"explicit: no position", shfe, 1, 0, 0, nil, NotSellable},
		{"explicit: bad qty", shfe, 0, 3, 5, nil, BadInput},
		{"yesterday first, one flag", cffex, 7, 3, 5, []CloseLeg{{OffsetCloseYesterday, OffsetClose, 5}, {OffsetCloseToday, OffsetClose, 2}}, OK},
		{"yesterday first, fits", cffex, 5, 3, 5, []CloseLeg{{OffsetCloseYesterday, OffsetClose, 5}}, OK},
		{"today first", todayFirst, 4, 3, 5, []CloseLeg{{OffsetCloseToday, OffsetClose, 3}, {OffsetCloseYesterday, OffsetClose, 1}}, OK},
		// One close flag, bucket unknown: a single leg that names no bucket, whatever the split of the position.
		{"plain close flag", plain, 7, 3, 5, []CloseLeg{{OffsetClose, OffsetClose, 7}}, OK},
		{"plain close flag, today only", plain, 2, 3, 0, []CloseLeg{{OffsetClose, OffsetClose, 2}}, OK},
		{"plain close flag, too much", plain, 9, 3, 5, nil, ExceedsSellable},
		{"hedge without today/yesterday", hedge, 4, 3, 5, []CloseLeg{{OffsetClose, OffsetClose, 4}}, OK},
		{"net: no flag", perp, 0.5, 1, 0, []CloseLeg{{OffsetClose, OffsetNone, 0.5}}, OK},
		{"net stock", stock, 100, 0, 300, []CloseLeg{{OffsetClose, OffsetNone, 100}}, OK},
	}
	for _, c := range cases {
		legs, n, why := c.rs.SplitClose(c.qty, c.today, c.yd)
		if why != c.why || n != len(c.want) {
			t.Errorf("%s: n=%d why=%q, want n=%d why=%q", c.name, n, why, len(c.want), c.why)
			continue
		}
		for i, w := range c.want {
			if legs[i] != w {
				t.Errorf("%s: leg %d = %+v, want %+v", c.name, i, legs[i], w)
			}
		}
	}
}

// Under the plain close flag the ledger only knows how much of today's position a reduction may consume.
func TestCloseTodayBounds(t *testing.T) {
	plain, shfe := resolve(t, "cn_future", ifFut), resolve(t, "cn_future", rbFut)
	if plain.CoverKnown() || !shfe.CoverKnown() || plain.Position().Cover != "close" {
		t.Fatalf("CoverKnown: plain %v shfe %v cover %q", plain.CoverKnown(), shfe.CoverKnown(), plain.Position().Cover)
	}
	for _, c := range []struct{ qty, today, yd, lo, hi float64 }{
		{7, 3, 5, 2, 3}, // 5 of yesterday at most, so at least 2 of today
		{2, 3, 5, 0, 2},
		{8, 3, 5, 3, 3},
		{2, 0, 5, 0, 0},
		{2, 3, 0, 2, 2},
	} {
		if lo, hi := plain.CloseTodayBounds(c.qty, c.today, c.yd); lo != c.lo || hi != c.hi {
			t.Errorf("CloseTodayBounds(%v, %v, %v) = %v..%v, want %v..%v", c.qty, c.today, c.yd, lo, hi, c.lo, c.hi)
		}
	}
	// The fee of the leg is the closing rate; the close-today rate on hi is the upper bound.
	_, hi := plain.CloseTodayBounds(7, 3, 5)
	leg := plain.Fee(Fill{Side: Sell, Offset: OffsetClose, Price: 4000, Qty: 7}, nil)
	worst := plain.Fee(Fill{Side: Sell, Offset: OffsetCloseToday, Price: 4000, Qty: hi}, nil).Total +
		plain.Fee(Fill{Side: Sell, Offset: OffsetClose, Price: 4000, Qty: 7 - hi}, nil).Total
	if !near(leg.Total, 4000*300*7*0.000023) || !near(worst, 4000*300*(3*0.00023+4*0.000023)) {
		t.Errorf("close fee = %v, worst case = %v", leg.Total, worst)
	}
}

func TestOffsetAndReasonStrings(t *testing.T) {
	// The spellings are the exchange layer's Offset* constants.
	for o, s := range map[Offset]string{OffsetNone: "", OffsetOpen: "open", OffsetClose: "close", OffsetCloseToday: "close_today", OffsetCloseYesterday: "close_yesterday"} {
		if o.String() != s {
			t.Errorf("Offset(%d).String() = %q, want %q", o, o.String(), s)
		}
		if back, ok := ParseOffset(s); !ok || back != o {
			t.Errorf("ParseOffset(%q) = %v, %v", s, back, ok)
		}
	}
	if _, ok := ParseOffset("bogus"); ok {
		t.Error("ParseOffset accepted bogus")
	}
	seen := map[string]bool{}
	for r := OK; r < ReasonCount; r++ {
		if s := r.String(); seen[s] || (s == "") != (r == OK) {
			t.Errorf("Reason(%d).String() = %q is empty or duplicated", r, s)
		} else {
			seen[s] = true
		}
	}
}
