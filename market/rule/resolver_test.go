package rule_test

import (
	"strings"
	"sync"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

const layered = `
name: t
timezone: UTC
default:
  sizing: {lot: 1, qty_step: 1, tick: 0.01, min_qty: 1}
  margin: {mode: rate, rate: 0.5}
  fees:
    - {name: commission, basis: notional, rate: 0.001}
    - {name: tax, basis: notional, rate: 0.002, side: sell}
rules:
  - match: {symbol: S}
    set: {sizing: {lot: 50}}
  - match: {product: P}
    set: {multiplier: 5, sizing: {lot: 40}}
  - match: {asset: stock, scope: X}
    set: {sizing: {lot: 20}}
  - match: {asset: stock}
    set: {sizing: {lot: 10}}
  - match: {scope: [X, Z]}
    set: {sizing: {lot: 30, tick: 0.05}}
  - match: {kind: perp, inverse: true}
    set: {sizing: {lot: 70}}
`

func loaded(t *testing.T, docs ...string) *Resolver {
	t.Helper()
	r := NewEmptyResolver()
	for _, d := range docs {
		if err := profile.Load(r, []byte(d)); err != nil {
			t.Fatalf("Load: %v", err)
		}
	}
	return r
}

func patch(t *testing.T, s string) *Patch {
	t.Helper()
	p, err := profile.ParsePatch([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// Layers apply default → class (more fields later) → product → spec facts → symbol → override,
// whatever their order in the file.
func TestResolutionPrecedence(t *testing.T) {
	r := loaded(t, layered)
	cases := []struct {
		name string
		spec Spec
		lot  float64
		tick float64
		mult float64
	}{
		{"profile default", Spec{Symbol: "A", Asset: "other"}, 1, 0.01, 1},
		{"asset rule", Spec{Symbol: "A", Asset: "stock", Scope: "Y"}, 10, 0.01, 1},
		{"scope rule, list match", Spec{Symbol: "A", Asset: "other", Scope: "Z"}, 30, 0.05, 1},
		{"equal specificity: the later rule wins", Spec{Symbol: "A", Asset: "stock", Scope: "Z"}, 30, 0.05, 1},
		{"two fields beat one; other keys still merge", Spec{Symbol: "A", Asset: "stock", Scope: "X"}, 20, 0.05, 1},
		{"inverse selector needs both fields", Spec{Symbol: "A", Kind: KindPerp, Inverse: true}, 70, 0.01, 1},
		{"inverse selector not matched", Spec{Symbol: "A", Kind: KindPerp}, 1, 0.01, 1},
		{"product beats class", Spec{Symbol: "A", Asset: "stock", Scope: "X", Product: "P"}, 40, 0.05, 5},
		{"spec facts beat product", Spec{Symbol: "A", Asset: "stock", Scope: "X", Product: "P", Lot: 7, Multiplier: 9, Tick: 0.5}, 7, 0.5, 9},
		{"symbol beats spec facts", Spec{Symbol: "S", Asset: "stock", Scope: "X", Product: "P", Lot: 7}, 50, 0.05, 5},
		{"override beats symbol", Spec{Symbol: "S", Asset: "stock", Lot: 7, Override: patch(t, `{sizing: {lot: 60}}`)}, 60, 0.01, 1},
		{"override as json", Spec{Symbol: "A", Override: patch(t, `{"sizing":{"lot":200},"multiplier":3}`)}, 200, 0.01, 3},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs, err := r.Resolve("t", &c.spec)
			if err != nil {
				t.Fatal(err)
			}
			if sz := rs.Sizing(); sz.Lot != c.lot || sz.Tick != c.tick || rs.Multiplier() != c.mult {
				t.Fatalf("lot %v tick %v multiplier %v; want %v %v %v", sz.Lot, sz.Tick, rs.Multiplier(), c.lot, c.tick, c.mult)
			}
			if rs.Sizing().MinQty != 1 || rs.Margin().Rate != 0.5 { // untouched keys survive every layer
				t.Fatalf("default keys lost: %+v %+v", rs.Sizing(), rs.Margin())
			}
		})
	}
}

func TestSpecFacts(t *testing.T) {
	r := loaded(t, layered, "name: lev\ndefault: {margin: {mode: leverage}}")
	spec := Spec{Symbol: "A", QtyStep: 0.5, Fractional: true, MinQty: 2, MaxQty: 9, MinNotional: 100, MarginRate: 0.2, MaxLeverage: 4,
		Ticks: []TickBand{{Upto: 10, Tick: 0.1}, {Tick: 1}}}
	rs, err := r.Resolve("t", &spec)
	if err != nil {
		t.Fatal(err)
	}
	sz, mg := rs.Sizing(), rs.Margin()
	if sz.QtyStep != 0.5 || !sz.Fractional || sz.MinQty != 2 || sz.MaxQty != 9 || sz.MinNotional != 100 || len(sz.Ticks) != 2 || mg.Rate != 0.2 || mg.MaxLeverage != 4 {
		t.Fatalf("spec facts not applied: %+v %+v", sz, mg)
	}
	if q, why := rs.RoundQty(true, 3.7, 0); q != 3.5 || why != OK { // fractional: quantity step, not the lot
		t.Errorf("fractional RoundQty = %v, %q", q, why)
	}
	// In leverage mode a margin rate without a leverage cap implies the cap.
	lev, err := r.Resolve("lev", &Spec{Symbol: "B", MarginRate: 0.05})
	if err != nil {
		t.Fatal(err)
	}
	if got := lev.InitMargin(Buy, 100, 10, 100); !near(got, 50) {
		t.Errorf("margin capped by 1/rate = %v, want 50", got)
	}
	// The compiled rule set does not alias the caller's spec.
	spec.Ticks[0].Tick = 99
	if rs.TickAt(5) != 0.1 || rs.Spec().Ticks[0].Tick != 0.1 {
		t.Errorf("rule set aliases the caller's tick ladder")
	}
}

func TestOverlayAndExtends(t *testing.T) {
	overlay := `
name: t
default:
  sizing: {min_qty: 5}
rules:
  - match: {asset: stock}
    set:
      sizing: {lot: 11}
      fees:
        - {name: commission, rate: 0.002}   # only the rate changes
        - {name: tax, disabled: true}
        - {name: levy, type: regulatory, basis: flat, rate: 1}
`
	child := "name: t2\nextends: t\ndefault: {sizing: {lot: 3}}\nrules:\n  - {match: {asset: stock}, set: {sizing: {lot: 12}}}"
	r := loaded(t, layered, overlay, child)

	stock, other := Spec{Symbol: "A", Asset: "stock", Scope: "Y"}, Spec{Symbol: "B", Asset: "other"}
	rs, _ := r.Resolve("t", &stock)
	if sz := rs.Sizing(); sz.Lot != 11 || sz.MinQty != 5 || sz.Tick != 0.01 {
		t.Errorf("overlay sizing = %+v, want lot 11 (later rule), min_qty 5, tick kept", sz)
	}
	fees := rs.Fees()
	if len(fees) != 2 || fees[0].Name != "commission" || fees[0].Rate != 0.002 || fees[0].Basis != "notional" || fees[1].Name != "levy" {
		t.Errorf("fees merged by name = %+v", fees)
	}
	if res := rs.Fee(Fill{Side: Sell, Price: 10, Qty: 100}, nil); !near(res.Total, 3) || res.N != 2 {
		t.Errorf("overlay fee = %+v, want commission 2 + levy 1", res.List())
	}
	base, _ := r.Resolve("t", &other)
	if got := len(base.Fees()); got != 2 || base.Sizing().Lot != 1 {
		t.Errorf("instruments outside the rule changed: %d fees, lot %v", got, base.Sizing().Lot)
	}

	// The child profile starts from the base as it was when the child was loaded.
	c1, _ := r.Resolve("t2", &other)
	c2, _ := r.Resolve("t2", &stock)
	if c1.Sizing().Lot != 3 || c1.Sizing().MinQty != 5 || c2.Sizing().Lot != 12 || c1.Profile() != "t2" {
		t.Errorf("extends: lots %v, %v min_qty %v", c1.Sizing().Lot, c2.Sizing().Lot, c1.Sizing().MinQty)
	}
	if again, _ := r.Resolve("t", &other); again.Sizing().Lot != 1 {
		t.Errorf("extending changed the base profile")
	}
	if got := strings.Join(r.Profiles(), ","); got != "t,t2" {
		t.Errorf("Profiles = %s", got)
	}
}

// A user file overlays an embedded profile: here a zero-commission US broker.
func TestOverlayEmbedded(t *testing.T) {
	r := newResolver(t)
	if err := profile.Load(r, []byte("name: us_stock\ndefault:\n  fees:\n    - {name: commission, rate: 0, min: 0}\n  tradability: {short_allowed: true}\n  margin: {mode: rate, rate: 0.5}")); err != nil {
		t.Fatal(err)
	}
	rs, err := r.Resolve("us_stock", &usStock)
	if err != nil {
		t.Fatal(err)
	}
	if res := rs.Fee(Fill{Side: Buy, Price: 150, Qty: 100}, nil); res.Total != 0 {
		t.Errorf("commission = %v, want 0", res.Total)
	}
	if rs.CanOpen(Sell) != OK || !near(rs.InitMargin(Buy, 150, 100, 0), 7500) || len(rs.Sizing().Ticks) != 2 {
		t.Errorf("overlay: short %q margin %v ticks %v", rs.CanOpen(Sell), rs.InitMargin(Buy, 150, 100, 0), rs.Sizing().Ticks)
	}
}

func TestLoadAndResolveErrors(t *testing.T) {
	load := []struct{ name, doc, want string }{
		{"no name", "default: {}", "without name"},
		{"unknown top-level key", "name: p\ndefaults: {}", "defaults"},
		{"unknown rule key", "name: p\ndefault: {sizing: {lots: 1}}", "lots"},
		{"unknown key in a rule set", "name: p\nrules:\n  - {match: {asset: a}, set: {margin: {moed: cash}}}", "moed"},
		{"unknown match key", "name: p\nrules:\n  - {match: {market: a}, set: {}}", "market"},
		{"empty match", "name: p\nrules:\n  - {match: {}, set: {multiplier: 2}}", "empty match"},
		{"unknown base", "name: p\nextends: nope", "unknown profile"},
		{"bad time zone", "name: p\ntimezone: Mars/Olympus", "Mars"},
		{"not yaml", "name: [", "parse"},
	}
	for _, c := range load {
		if err := profile.Load(NewEmptyResolver(), []byte(c.doc)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Load %s: error = %v, want it to mention %q", c.name, err, c.want)
		}
	}
	bodies := []struct{ name, body, want string }{
		{"price limit", "{tradability: {price_limit: halt}}", "price_limit"},
		{"session mode", "{tradability: {sessions: {pre: maybe}}}", "sessions.pre"},
		{"lock days", "{tradability: {sell_lock_days: -1}}", "sell_lock_days"},
		{"odd lot", "{sizing: {odd_lot: some}}", "odd_lot"},
		{"lot off the step", "{sizing: {lot: 100, qty_step: 30}}", "multiple"},
		{"negative lot", "{sizing: {lot: -1}}", "sizing.lot"},
		{"tick ladder order", "{sizing: {ticks: [{upto: 10, tick: 1}, {upto: 5, tick: 2}, {upto: 0, tick: 3}]}}", "ticks"},
		{"tick ladder open end", "{sizing: {ticks: [{upto: 10, tick: 1}]}}", "ticks"},
		{"margin mode", "{margin: {mode: portfolio}}", "margin.mode"},
		{"rate mode without rate", "{margin: {mode: rate}}", "margin.rate"},
		{"margin tiers", "{margin: {tiers: [{upto: 0}, {upto: 5}]}}", "tiers"},
		{"position mode", "{position: {mode: both}}", "position.mode"},
		{"cover", "{position: {cover: fifo}}", "position.cover"},
		{"cash days", "{settlement: {cash_days: -2}}", "cash_days"},
	}
	for _, c := range bodies {
		r := loaded(t, "name: p\ndefault: "+c.body)
		if _, err := r.Resolve("p", &Spec{Symbol: "S"}); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("Resolve %s: error = %v, want it to mention %q", c.name, err, c.want)
		}
	}
	if _, err := newResolver(t).Resolve("moon_stock", &aShare); err == nil || !strings.Contains(err.Error(), "unknown profile") {
		t.Errorf("unknown profile: %v", err)
	}
	if _, err := profile.ParsePatch([]byte(`{sizing: {lots: 1}}`)); err == nil {
		t.Error("ParsePatch accepted an unknown key")
	}
}

func TestResolverCache(t *testing.T) {
	r := newResolver(t)
	spec := aShare
	key := Key{"cn_stock", spec.Scope, spec.Symbol}
	if r.Lookup(key) != nil {
		t.Fatal("Lookup before Resolve is not nil")
	}
	first, _ := r.Resolve("cn_stock", &spec)
	if again, _ := r.Resolve("cn_stock", &spec); again != first || r.Lookup(key) != first {
		t.Fatal("second Resolve did not return the cached rule set")
	}
	// The same symbol under another profile is a different entry.
	if us, _ := r.Resolve("us_stock", &spec); us == first || r.Lookup(key) != first {
		t.Fatal("profiles share a cache entry")
	}
	// A new instrument version recompiles and replaces the entry; the old pointer keeps its rules.
	spec.Status, spec.Lot = StatusSuspended, 200
	second, _ := r.Resolve("cn_stock", &spec)
	if second == first || r.Lookup(key) != second {
		t.Fatal("changed spec was served from the cache")
	}
	if first.CanOpen(Buy) != OK || second.CanOpen(Buy) != Suspended || first.Sizing().Lot != 100 || second.Sizing().Lot != 200 {
		t.Fatal("old and new rule sets are not independent")
	}
	// Loading a profile drops cached results.
	if err := profile.Load(r, []byte("name: cn_stock\ndefault: {sizing: {lot: 300}}")); err != nil {
		t.Fatal(err)
	}
	if r.Lookup(key) != nil {
		t.Fatal("Load kept stale cache entries")
	}
	spec.Lot = 0
	if third, _ := r.Resolve("cn_stock", &spec); third.Sizing().Lot != 300 || second.Sizing().Lot != 200 {
		t.Fatal("reload not applied, or it changed a rule set already handed out")
	}
}

// Accessors return copies: callers cannot change a compiled rule set.
func TestRuleSetImmutable(t *testing.T) {
	rs := resolve(t, "hk_stock", hkStock)
	sz, tr, fees := rs.Sizing(), rs.Tradability(), rs.Fees()
	sz.Ticks[0].Tick, tr.Sessions["pre"], fees[0].Rate = 99, "continuous", 99
	fees[1].Schedule[0].From = "1999-01-01"
	if rs.Sizing().Ticks[0].Tick != 0.001 || rs.Tradability().Sessions["pre"] != "closed" || rs.Fees()[0].Rate != 0.0003 ||
		rs.Fees()[1].Schedule[0].From != "2021-08-01" || rs.SessionMode("pre") != SessionClosed {
		t.Fatal("accessor result aliases the rule set")
	}
	if st := rs.Settlement(); st.CashDays != 2 || !st.Dividend || rs.Position().Mode != "net" {
		t.Errorf("settlement %+v position %+v", st, rs.Position())
	}
}

func TestProfileFlags(t *testing.T) {
	cases := []struct {
		name    string
		profile string
		spec    Spec
		check   func(*RuleSet) bool
	}{
		{"a-share T+1 cash", "cn_stock", aShare, func(r *RuleSet) bool {
			return r.SellLockDays() == 1 && r.Settlement().CashDays == 1 && r.Settlement().CashReuse && r.Margin().Mode == "cash"
		}},
		{"cn future daily mark, two-sided", "cn_future", ifFut, func(r *RuleSet) bool {
			return r.Settlement().DailyMark && r.Hedged() && r.Position().Cover == "close" && r.CanOpen(Sell) == OK
		}},
		// The close mode is a fact of the exchange that the venue reports; no scope is named in the profile.
		{"close mode from the venue", "cn_future", rbFut, func(r *RuleSet) bool { return r.Position().Cover == "close_today" }},
		{"close mode unknown: plain close flag", "cn_future", Spec{Symbol: "sc2701", Scope: "XINE", Asset: "future", Kind: KindFuture}, func(r *RuleSet) bool { return r.Position().Cover == "close" && !r.CoverKnown() }},
		{"perp funding", "crypto", btcPerp, func(r *RuleSet) bool { return r.Settlement().Funding && !r.Settlement().DailyMark }},
		{"spot no funding", "crypto", btcSpot, func(r *RuleSet) bool { return !r.Settlement().Funding && r.Margin().Mode == "cash" }},
		{"dated crypto future has no funding", "crypto", Spec{Symbol: "BTC/USDT:USDT-270326", Kind: KindFuture, Settle: "USDT"}, func(r *RuleSet) bool { return !r.Settlement().Funding && r.CanOpen(Sell) == OK }},
		{"forex swap", "forex", eurUsd, func(r *RuleSet) bool { return r.Settlement().Swap && !r.Settlement().Dividend }},
		{"cfd dividend adjustments", "forex", Spec{Symbol: "US500", Asset: "cfd"}, func(r *RuleSet) bool { return r.Settlement().Dividend && r.Margin().Rate == 0.05 }},
		{"bond accrued interest", "bond", usBond, func(r *RuleSet) bool { return r.Settlement().Accrued && r.Multiplier() == 0.01 }},
		{"cn exchange bond T+0", "cn_stock", Spec{Symbol: "113050.SH", Asset: "bond"}, func(r *RuleSet) bool { return r.SellLockDays() == 0 && r.Sizing().Lot == 10 && len(r.Fees()) == 1 }},
		{"us future net", "us_future", esFut, func(r *RuleSet) bool { return !r.Hedged() && r.Settlement().DailyMark }},
	}
	for _, c := range cases {
		if !c.check(resolve(t, c.profile, c.spec)) {
			t.Errorf("%s: flags not as expected", c.name)
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	r := newResolver(t)
	specs := []struct {
		profile string
		spec    Spec
	}{{"cn_stock", aShare}, {"us_stock", usStock}, {"hk_stock", hkStock}, {"crypto", btcPerp}, {"cn_future", ifFut}}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				c := specs[(g+i)%len(specs)]
				rs, err := r.Resolve(c.profile, &c.spec)
				if err != nil {
					t.Error(err)
					return
				}
				var st FeeState
				rs.Fee(Fill{Side: Sell, Price: 10, Qty: 100}, &st)
				rs.RoundQty(true, 150, 0)
				r.Lookup(Key{c.profile, c.spec.Scope, c.spec.Symbol})
				if g == 0 && i%50 == 0 {
					if err := profile.Load(r, []byte("name: scratch\ndefault: {}")); err != nil {
						t.Error(err)
					}
				}
			}
		}(g)
	}
	wg.Wait()
}

// The per-fill path must not allocate.
func TestHotPathAllocations(t *testing.T) {
	r := newResolver(t)
	spec := aShare
	rs, _ := r.Resolve("cn_stock", &spec)
	fut := resolve(t, "cn_future", rbFut)
	key := Key{"cn_stock", spec.Scope, spec.Symbol}
	fill := Fill{Side: Sell, Price: 10, Qty: 1000, TimeMS: 1700000000000}
	venue, star := resolve(t, "cn_future", venueFut), resolve(t, "cn_stock", starShare)
	var st, vst FeeState
	var sink float64
	for name, fn := range map[string]func(){
		"Lookup":         func() { _ = r.Lookup(key) },
		"Resolve cached": func() { _, _ = r.Resolve("cn_stock", &spec) },
		"Fee":            func() { res := rs.Fee(fill, nil); sink += res.Total },
		"Fee with state": func() { res := rs.Fee(fill, &st); sink += res.Total },
		"RoundQty":       func() { q, _ := rs.RoundQty(false, 150, 250); sink += q },
		"RoundPrice":     func() { p, _ := rs.RoundPrice(10.123, Buy); sink += p },
		"QtyFromCost":    func() { q, _ := rs.QtyFromCost(Buy, 10000, 12.34, 0); sink += q },
		"FillBlocked":    func() { _ = rs.FillBlocked(Buy, 11, 11, 9, 0) },
		"SplitClose":     func() { legs, n, _ := fut.SplitClose(7, 3, 5); sink += legs[n-1].Qty },
		"SplitClose flag": func() {
			legs, n, _ := venue.SplitClose(7, 3, 5)
			lo, hi := venue.CloseTodayBounds(7, 3, 5)
			sink += legs[n-1].Qty + lo + hi
		},
		"InitMargin": func() { sink += fut.InitMargin(Buy, 3500, 10, 0) + fut.PnL(Buy, 3500, 3510, 10) },
		"Venue margin": func() {
			sink += venue.InitMargin(Sell, 3500, 10, 0) + venue.MaintMargin(Sell, 3500, 10)
			q, _ := venue.QtyFromCost(Sell, 100000, 3500, 0)
			sink += q
		},
		"Venue fee": func() {
			res := venue.Fee(Fill{Side: Sell, Offset: OffsetCloseToday, Price: 3500, Qty: 3}, &vst)
			sink += res.Total
		},
		"Min buy step": func() { q, _ := star.RoundQty(true, 250.7, 0); sink += q },
		"CanOpen":      func() { _ = rs.CanOpen(Sell); _ = rs.CanClose(100, 100); _ = rs.SessionMode("open_auc") },
	} {
		if n := testing.AllocsPerRun(200, fn); n != 0 {
			t.Errorf("%s allocates %v times per call", name, n)
		}
	}
}

func BenchmarkLookup(b *testing.B) {
	r := newResolver(b)
	spec := aShare
	if _, err := r.Resolve("cn_stock", &spec); err != nil {
		b.Fatal(err)
	}
	key := Key{"cn_stock", spec.Scope, spec.Symbol}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if r.Lookup(key) == nil {
			b.Fatal("miss")
		}
	}
}

func BenchmarkResolveCached(b *testing.B) {
	r := newResolver(b)
	spec := hkStock
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Resolve("hk_stock", &spec); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkResolveCompile(b *testing.B) {
	r := newResolver(b)
	spec := hkStock
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		spec.Lot = float64(100 + i%2) // a new instrument version every time
		if _, err := r.Resolve("hk_stock", &spec); err != nil {
			b.Fatal(err)
		}
	}
}

func benchFee(b *testing.B, profile string, spec Spec, fill Fill, st *FeeState) {
	rs := resolve(b, profile, spec)
	var sum float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := rs.Fee(fill, st)
		sum += res.Total
	}
	_ = sum
}

func BenchmarkFeeCrypto(b *testing.B) {
	benchFee(b, "crypto", btcPerp, Fill{Side: Buy, Price: 50000, Qty: 0.02}, nil)
}

func BenchmarkFeeAShare(b *testing.B) {
	benchFee(b, "cn_stock", aShare, Fill{Side: Sell, Price: 10, Qty: 1000, TimeMS: 1700000000000}, nil)
}

func BenchmarkFeeHKStockWithState(b *testing.B) {
	benchFee(b, "hk_stock", hkStock, Fill{Side: Sell, Price: 123.45, Qty: 100, TimeMS: 1700000000000}, &FeeState{})
}

func BenchmarkOrderEntry(b *testing.B) {
	rs := resolve(b, "cn_stock", aShare)
	var sum float64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q, _ := rs.QtyFromCost(Buy, 10000, 12.34, 0)
		p, _ := rs.RoundPrice(12.345, Buy)
		if rs.CanOpen(Buy) == OK && rs.FillBlocked(Buy, p, 13.57, 11.11, 0) == OK {
			sum += q * p
		}
	}
	_ = sum
}
