package rule_test

import (
	"strings"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

// Instruments as a venue with full metadata reports them.
var (
	// SSE STAR board: minimum 200 shares, then 1-share steps; the odd remainder only in one closing order.
	starShare = Spec{Symbol: "688981.SH", Scope: "XSHG", Asset: "stock", Kind: KindSpot, Quote: "CNY", Settle: "CNY",
		Lot: 1, MinQty: 200, MinBuyQty: 200, BuyQtyStep: 1, OddLot: "close_all", SellLock: CountOf(1), ShortSell: No,
		PriceLimit: Yes, LimitUpPct: 0.2, LimitDownPct: 0.2, CashDays: CountOf(1), StampDuty: Yes, TransferFee: Yes}
	// A futures contract with a per-lot fee, a close-today rate, per-lot margin amounts and the plain close flag.
	venueFut = Spec{Symbol: "m2701", Scope: "XDCE", Asset: "future", Kind: KindFuture, Product: "m", Settle: "CNY",
		Multiplier: 10, Tick: 1, QtyStep: 1, MinQty: 1, Cover: "close", SellLock: CountOf(0), ShortSell: Yes, PriceLimit: Yes,
		LimitUpPct: 0.07, LimitDownPct: 0.07, CashDays: CountOf(0),
		Fees:      []SpecFee{{Type: FeeCommission, Basis: "contract", Rate: 1.5, CloseToday: RateOf(0)}},
		FeeSource: SourceVenue, FeeCurrency: "CNY",
		Margin: SpecMargin{InitLong: 0.08, InitShort: 0.09, MaintLong: 0.07, MaintShort: 0.08,
			InitLongAmt: 2800, InitShortAmt: 3100, Currency: "CNY", Source: SourceVenue}}
)

func TestRoundQtyMinBuyAndIncrement(t *testing.T) {
	bse := starShare
	bse.Symbol, bse.Scope, bse.MinQty, bse.MinBuyQty = "920001.BJ", "BJSE", 100, 100
	main := aShare // profile fallback: lot 100
	mainVenue := aShare
	mainVenue.Symbol, mainVenue.Lot, mainVenue.MinQty, mainVenue.MinBuyQty, mainVenue.BuyQtyStep, mainVenue.OddLot = "600000.SH", 100, 100, 100, 100, "close_all"
	r := NewEmptyResolver()
	// A minimum that is not a multiple of the increment anchors the grid: 250, 300, 350 ...
	if err := profile.Load(r, []byte("name: p\ndefault: {sizing: {lot: 100, qty_step: 1, min_buy_qty: 250, buy_qty_step: 50, odd_lot: close_all}}")); err != nil {
		t.Fatal(err)
	}
	anchored, err := r.Resolve("p", &Spec{Symbol: "A"})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name          string
		rs            *RuleSet
		isOpen        bool
		qty, sellable float64
		want          float64
		why           Reason
	}{
		{"star: minimum", resolve(t, "cn_stock", starShare), true, 200, 0, 200, OK},
		{"star: one-share steps above the minimum", resolve(t, "cn_stock", starShare), true, 257.9, 0, 257, OK},
		{"star: below the minimum", resolve(t, "cn_stock", starShare), true, 199, 0, 0, BelowMinQty},
		{"star: partial sale follows the same grid", resolve(t, "cn_stock", starShare), false, 257, 500, 257, OK},
		{"star: partial sale below the minimum", resolve(t, "cn_stock", starShare), false, 150, 500, 0, BelowMinQty},
		{"star: the whole remainder in one order", resolve(t, "cn_stock", starShare), false, 150, 150, 150, OK},
		{"bse: 100 then one-share steps", resolve(t, "cn_stock", bse), true, 101.5, 0, 101, OK},
		{"bse: below 100", resolve(t, "cn_stock", bse), true, 99, 0, 0, BelowMinQty},
		{"main board from the venue: multiples of 100", resolve(t, "cn_stock", mainVenue), true, 257, 0, 200, OK},
		{"main board from the venue: below one lot", resolve(t, "cn_stock", mainVenue), true, 99, 0, 0, BelowLot},
		{"main board from the profile", resolve(t, "cn_stock", main), true, 257, 0, 200, OK},
		{"anchored: the minimum itself", anchored, true, 260, 0, 250, OK},
		{"anchored: minimum plus steps", anchored, true, 349, 0, 300, OK},
		{"anchored: below the minimum", anchored, true, 249, 0, 0, BelowMinQty},
		{"anchored: closing everything ignores the grid", anchored, false, 120, 120, 120, OK},
	}
	for _, c := range cases {
		if got, why := c.rs.RoundQty(c.isOpen, c.qty, c.sellable); got != c.want || why != c.why {
			t.Errorf("%s: RoundQty(%v, %v, %v) = %v, %q; want %v, %q", c.name, c.isOpen, c.qty, c.sellable, got, why, c.want, c.why)
		}
	}
	// QtyFromCost goes through the same grid: 10000 / 37 = 270.27 shares.
	if q, why := resolve(t, "cn_stock", starShare).QtyFromCost(Buy, 10000, 37, 0); q != 270 || why != OK {
		t.Errorf("star QtyFromCost = %v, %q; want 270", q, why)
	}
	if q, why := resolve(t, "cn_stock", starShare).QtyFromCost(Buy, 7000, 37, 0); q != 0 || why != BelowMinQty {
		t.Errorf("star QtyFromCost below 200 shares = %v, %q", q, why)
	}
	if _, err := r.Resolve("p", &Spec{Symbol: "B", QtyStep: 100}); err == nil || !strings.Contains(err.Error(), "buy_qty_step") {
		t.Errorf("a buy increment off the quantity step must be rejected: %v", err)
	}
}

func TestSpecTradabilityAndSettlementFacts(t *testing.T) {
	star := resolve(t, "cn_stock", starShare)
	if tr := star.Tradability(); tr.LimitUpPct != 0.2 || tr.LimitDownPct != 0.2 || tr.PriceLimit != "lock" || tr.SellLockDays != 1 {
		t.Errorf("star tradability = %+v", tr)
	}
	// Known zeros and "no" replace the profile; unknown keeps it.
	t0 := aETF
	t0.Symbol, t0.SellLock, t0.ShortSell, t0.PriceLimit, t0.CashDays = "511880.SH", CountOf(0), Yes, No, CountOf(0)
	rs := resolve(t, "cn_stock", t0)
	if rs.SellLockDays() != 0 || rs.CanOpen(Sell) != OK || rs.Tradability().PriceLimit != "none" || rs.Settlement().CashDays != 0 {
		t.Errorf("known facts not applied: %+v %+v", rs.Tradability(), rs.Settlement())
	}
	if rs.FillBlocked(Buy, 11, 11, 9, 0.01) != OK {
		t.Errorf("an instrument without price limits must not lock at a limit price")
	}
	unknown := resolve(t, "cn_stock", aETF)
	if unknown.SellLockDays() != 1 || unknown.CanOpen(Sell) != NoShort || unknown.Tradability().PriceLimit != "lock" || unknown.Settlement().CashDays != 1 {
		t.Errorf("unknown facts must fall back to the profile: %+v", unknown.Tradability())
	}
	fut := resolve(t, "cn_future", venueFut)
	phys := venueFut
	phys.Symbol, phys.Delivery, phys.OddLot = "i2701", "physical", "none"
	if fut.Settlement().Delivery != "" || resolve(t, "cn_future", phys).Settlement().Delivery != "physical" {
		t.Errorf("delivery: %q", fut.Settlement().Delivery)
	}
	bad := venueFut
	bad.Symbol, bad.Delivery = "x", "barter"
	if _, err := newResolver(t).Resolve("cn_future", &bad); err == nil {
		t.Errorf("unknown delivery accepted")
	}
	// An instrument rule and the instrument override still win over the venue facts.
	r := newResolver(t)
	if err := profile.Load(r, []byte("name: cn_stock\nrules:\n  - {match: {symbol: 688981.SH}, set: {tradability: {sell_lock_days: 0}, sizing: {min_buy_qty: 300}}}")); err != nil {
		t.Fatal(err)
	}
	over := starShare
	if over.Override, _ = profile.ParsePatch([]byte("{tradability: {short_allowed: true}}")); over.Override == nil {
		t.Fatal("patch")
	}
	got, err := r.Resolve("cn_stock", &over)
	if err != nil {
		t.Fatal(err)
	}
	if q, why := got.RoundQty(true, 250, 0); got.SellLockDays() != 0 || got.CanOpen(Sell) != OK || q != 0 || why != BelowMinQty {
		t.Errorf("symbol rule / override below venue facts: lock=%d short=%q qty=%v %q", got.SellLockDays(), got.CanOpen(Sell), q, why)
	}
}

func TestSideMargin(t *testing.T) {
	fut := resolve(t, "cn_future", venueFut)
	rates := venueFut
	rates.Symbol, rates.Margin.InitLongAmt, rates.Margin.InitShortAmt = "m2705", 0, 0
	rated := resolve(t, "cn_future", rates)
	only := venueFut
	only.Symbol, only.Margin = "m2709", SpecMargin{InitLongAmt: 2800, MaintLongAmt: 2500}
	amt := resolve(t, "cn_future", only)
	single := venueFut
	single.Symbol, single.Margin, single.MarginRate = "m2711", SpecMargin{}, 0.1
	// A cash profile ignores the margin a broker quotes for the same instrument.
	cash := aShare
	cash.Symbol, cash.Margin = "600001.SH", SpecMargin{InitLong: 0.5, MaintLong: 0.3, InitLongAmt: 3}
	stock := resolve(t, "cn_stock", cash)
	cases := []struct {
		name      string
		got, want float64
	}{
		{"amount per lot, long", fut.InitMargin(Buy, 3500, 10, 0), 28000},
		{"amount per lot, short", fut.InitMargin(Sell, 3500, 10, 0), 31000},
		{"amount ignores leverage", fut.InitMargin(Sell, 3500, 10, 20), 31000},
		{"maint falls back to the rate of the side", fut.MaintMargin(Buy, 3500, 10), 3500 * 10 * 10 * 0.07},
		{"maint short rate", fut.MaintMargin(Sell, 3500, 10), 3500 * 10 * 10 * 0.08},
		{"rate long", rated.InitMargin(Buy, 3500, 10, 0), 3500 * 10 * 10 * 0.08},
		{"rate short", rated.InitMargin(Sell, 3500, 10, 0), 3500 * 10 * 10 * 0.09},
		{"short amount defaults to the long one", amt.InitMargin(Sell, 3500, 2, 0), 5600},
		{"maint amount", amt.MaintMargin(Sell, 3500, 2), 5000},
		{"single rate for both sides", resolve(t, "cn_future", single).InitMargin(Sell, 3500, 1, 0), 3500},
		{"unknown: profile rate", resolve(t, "cn_future", ifFut).InitMargin(Sell, 4000, 1, 0), 4000 * 300 * 0.12},
		{"cash: full value", stock.InitMargin(Buy, 10, 300, 0), 3000},
		{"cash: no maintenance margin", stock.MaintMargin(Buy, 10, 300), 0},
	}
	for _, c := range cases {
		if !near(c.got, c.want) {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	for _, c := range []struct {
		name string
		rs   *RuleSet
		side Side
		want float64
	}{
		{"long by amount", fut, Buy, 35},   // 100000 / 2800
		{"short by amount", fut, Sell, 32}, // 100000 / 3100
		{"long by rate", rated, Buy, 35},   // 100000 / (3500 × 10 × 0.08)
		{"short by rate", rated, Sell, 31}, // 100000 / (3500 × 10 × 0.09)
	} {
		if q, why := c.rs.QtyFromCost(c.side, 100000, 3500, 0); q != c.want || why != OK {
			t.Errorf("QtyFromCost %s = %v, %q; want %v", c.name, q, why, c.want)
		}
	}
	if m := fut.Margin(); m.Rate != 0.08 || m.RateShort != 0.09 || m.Amount != 2800 || m.AmountShort != 3100 || m.Maint != 0.07 {
		t.Errorf("resolved margin = %+v", m)
	}
}

func feeItems(res FeeResult) map[string]float64 {
	m := map[string]float64{}
	for _, it := range res.List() {
		m[it.Name] = it.Amount
	}
	return m
}

func TestVenueFeeItems(t *testing.T) {
	fut := resolve(t, "cn_future", venueFut)
	// The venue commission took the place of the profile's: same name and rounding, its own basis and rates.
	if fees := fut.Fees(); len(fees) != 1 || fees[0].Name != "commission" || fees[0].Basis != "contract" || fees[0].Round == nil || *fees[0].Round != 2 {
		t.Fatalf("fees = %+v", fut.Fees())
	}
	for _, c := range []struct {
		name string
		off  Offset
		want float64
	}{{"open", OffsetOpen, 4.5}, {"close", OffsetClose, 4.5}, {"close yesterday", OffsetCloseYesterday, 4.5}, {"close today is free: a real zero", OffsetCloseToday, 0}} {
		if res := fut.Fee(Fill{Side: Sell, Offset: c.off, Price: 3500, Qty: 3}, nil); !near(res.Total, c.want) || res.Currency != "CNY" {
			t.Errorf("%s fee = %v %s, want %v CNY", c.name, res.Total, res.Currency, c.want)
		}
	}
	// Close rate, close-today falling back to it, maker rate, minimum and cap.
	full := venueFut
	full.Symbol = "m2703"
	full.Fees = []SpecFee{{Type: FeeCommission, Basis: "notional", Rate: 0.0001, Close: RateOf(0.0002), Maker: RateOf(0.00005), Min: 2, Max: 50}}
	rs := resolve(t, "cn_future", full)
	for _, c := range []struct {
		name string
		fill Fill
		want float64
	}{
		{"open taker", Fill{Side: Buy, Offset: OffsetOpen, Price: 3500, Qty: 3}, 10.5},
		{"open maker", Fill{Side: Buy, Offset: OffsetOpen, Maker: true, Price: 3500, Qty: 3}, 5.25},
		{"close", Fill{Side: Sell, Offset: OffsetClose, Price: 3500, Qty: 3}, 21},
		{"close today falls back to close", Fill{Side: Sell, Offset: OffsetCloseToday, Price: 3500, Qty: 3}, 21},
		{"minimum", Fill{Side: Buy, Offset: OffsetOpen, Price: 3500, Qty: 0.1}, 2},
		{"cap", Fill{Side: Sell, Offset: OffsetClose, Price: 3500, Qty: 100}, 50},
	} {
		if res := rs.Fee(c.fill, nil); !near(res.Total, c.want) {
			t.Errorf("%s fee = %v, want %v", c.name, res.Total, c.want)
		}
	}

	// A-share with exchange-published items: each replaces the profile component of its type, the broker
	// commission stays, the dated schedule of the replaced component is gone.
	a := aShare
	a.Symbol, a.FeeSource = "600002.SH", SourceExchange
	a.Fees = []SpecFee{{Type: FeeTax, Basis: "notional", Side: "sell", Rate: 0.0004}, {Type: FeeExchange, Basis: "notional", Rate: 0.0000341},
		{Type: FeeRegulatory, Basis: "notional", Rate: 0.00002}, {Type: FeeRegulatory, Basis: "flat", Rate: 0.5}}
	ex := resolve(t, "cn_stock", a)
	sell := Fill{Side: Sell, Price: 10, Qty: 10000, TimeMS: dateMS(t, "2020-01-02", "Asia/Shanghai")}
	got := feeItems(ex.Fee(sell, nil))
	want := map[string]float64{"commission": 25, "stamp_duty": 40, "transfer_fee": 2, "exchange": 3.41, "regulatory": 2, "venue_regulatory": 0.5}
	if len(got) != len(want) {
		t.Fatalf("exchange items = %v, want %v", got, want)
	}
	for name, amt := range want {
		if !near(got[name], amt) {
			t.Errorf("exchange source: %s = %v, want %v (all: %v)", name, got[name], amt, got)
		}
	}
	if res := ex.Fee(sell, nil); !near(res.ByType(FeeRegulatory), 2.5) || !near(res.ByType(FeeCommission), 25) {
		t.Errorf("by type: regulatory %v commission %v", res.ByType(FeeRegulatory), res.ByType(FeeCommission))
	}
	// The same items as the account's all-in schedule: nothing of the profile is added.
	a.Symbol, a.FeeSource = "600003.SH", SourceAccount
	a.Fees = a.Fees[:1]
	if got = feeItems(resolve(t, "cn_stock", a).Fee(sell, nil)); len(got) != 1 || !near(got["stamp_duty"], 40) {
		t.Errorf("account source = %v, want the stamp duty only", got)
	}
	// An override written against the profile's name still patches the venue-supplied component.
	a.Symbol = "600004.SH"
	a.Override, _ = profile.ParsePatch([]byte("{fees: [{name: stamp_duty, rate: 0.001}, {name: commission, disabled: false, rate: 0.0003}]}"))
	if got = feeItems(resolve(t, "cn_stock", a).Fee(sell, nil)); !near(got["stamp_duty"], 100) || !near(got["commission"], 30) {
		t.Errorf("override over venue items = %v", got)
	}
	bad := aShare
	bad.Symbol, bad.Fees = "600005.SH", []SpecFee{{Type: FeeTax, Basis: "per_lot", Rate: 1}}
	if _, err := newResolver(t).Resolve("cn_stock", &bad); err == nil || !strings.Contains(err.Error(), "basis") {
		t.Errorf("unknown basis of a venue item: %v", err)
	}
	bad.Fees = []SpecFee{{Type: FeeTax, Basis: "notional", Rate: 1, Currency: "USD"}}
	if _, err := newResolver(t).Resolve("cn_stock", &bad); err == nil || !strings.Contains(err.Error(), "currency") {
		t.Errorf("venue item in another currency than the remaining components: %v", err)
	}
}

func TestFeeExemptionsAndKnownZeroRates(t *testing.T) {
	sell := Fill{Side: Sell, Price: 10, Qty: 10000}
	exempt := aShare // a stock the venue reports as exempt from both
	exempt.Symbol, exempt.StampDuty, exempt.TransferFee = "600006.SH", No, No
	if got := feeItems(resolve(t, "cn_stock", exempt).Fee(sell, nil)); len(got) != 1 || !near(got["commission"], 25) {
		t.Errorf("exempt stock = %v", got)
	}
	charged := aETF // the profile's ETF rule is only the fallback: the venue says this fund pays both
	charged.Symbol, charged.StampDuty, charged.TransferFee = "510301.SH", Yes, Yes
	if got := feeItems(resolve(t, "cn_stock", charged).Fee(sell, nil)); len(got) != 3 || !near(got["stamp_duty"], 50) || !near(got["transfer_fee"], 1) {
		t.Errorf("charged fund = %v", got)
	}
	if got := feeItems(resolve(t, "cn_stock", aETF).Fee(sell, nil)); len(got) != 1 {
		t.Errorf("unknown exemption must keep the profile's ETF rule: %v", got)
	}
	hk := hkStock
	hk.Symbol, hk.StampDuty = "2800.HK", No
	if got := feeItems(resolve(t, "hk_stock", hk).Fee(Fill{Side: Buy, Price: 20, Qty: 1000}, nil)); got["stamp_duty"] != 0 || len(got) != 5 {
		t.Errorf("HK exempt security = %v", got)
	}

	// A commission-free broker: the known zero replaces the per-share default with its minimum; the regulatory
	// fees of the market stay. A known non-zero rate is a fraction of the traded value.
	zero, pct := usStock, usStock
	zero.Symbol, zero.RatesKnown = "MSFT.US", true
	pct.Symbol, pct.Taker, pct.Maker = "NVDA.US", 0.0005, 0.0005
	usSell := Fill{Side: Sell, Price: 150, Qty: 100, TimeMS: dateMS(t, "2026-06-01", "America/New_York")}
	if got := feeItems(resolve(t, "us_stock", zero).Fee(usSell, nil)); got["commission"] != 0 || !near(got["sec_fee"], 0.31) || !near(got["finra_taf"], 0.02) {
		t.Errorf("commission-free broker = %v", got)
	}
	if got := feeItems(resolve(t, "us_stock", pct).Fee(usSell, nil)); !near(got["commission"], 7.5) {
		t.Errorf("broker charging a share of the value = %v", got)
	}
	if got := feeItems(resolve(t, "us_stock", usStock).Fee(usSell, nil)); !near(got["commission"], 1) {
		t.Errorf("unknown rates must keep the profile commission: %v", got)
	}

	// Maker/taker: a zero is unknown unless the venue vouches for it.
	fill := Fill{Side: Buy, Price: 50000, Qty: 0.02}
	unknown, free, makerFree := btcPerp, btcPerp, btcPerp
	unknown.Symbol, unknown.Maker, unknown.Taker = "A/USDT:USDT", 0, 0
	free.Symbol, free.Maker, free.Taker, free.RatesKnown = "B/USDT:USDT", 0, 0, true
	makerFree.Symbol, makerFree.Maker, makerFree.Taker = "C/USDT:USDT", 0, 0.0004
	maker := fill
	maker.Maker = true
	for _, c := range []struct {
		name string
		spec Spec
		fill Fill
		want float64
	}{
		{"unknown rates: profile taker", unknown, fill, 0.5},
		{"unknown rates: profile maker", unknown, maker, 0.2},
		{"known zero: free", free, fill, 0},
		{"known zero: free maker", free, maker, 0},
		{"non-zero taker with a zero maker is meant", makerFree, maker, 0},
		{"non-zero taker", makerFree, fill, 0.4},
	} {
		if res := resolve(t, "crypto", c.spec).Fee(c.fill, nil); !near(res.Total, c.want) {
			t.Errorf("%s = %v, want %v", c.name, res.Total, c.want)
		}
	}
}

// A changed fact of any new kind recompiles the cached rule set.
func TestResolverCacheSeesNewFacts(t *testing.T) {
	r := newResolver(t)
	base := venueFut
	first, err := r.Resolve("cn_future", &base)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := r.Resolve("cn_future", &base); again != first {
		t.Fatal("an unchanged spec was recompiled")
	}
	for name, change := range map[string]func(*Spec){
		"fee rate":     func(s *Spec) { s.Fees = []SpecFee{{Type: FeeCommission, Basis: "contract", Rate: 2}} },
		"fee source":   func(s *Spec) { s.FeeSource = SourceAccount },
		"margin":       func(s *Spec) { s.Margin.InitShortAmt = 3200 },
		"cover":        func(s *Spec) { s.Cover = "close_today" },
		"sell lock":    func(s *Spec) { s.SellLock = Count{} },
		"short sell":   func(s *Spec) { s.ShortSell = Unknown },
		"band":         func(s *Spec) { s.LimitUpPct = 0.08 },
		"min buy":      func(s *Spec) { s.MinBuyQty = 2 },
		"rates known":  func(s *Spec) { s.RatesKnown = true },
		"stamp duty":   func(s *Spec) { s.StampDuty = No },
		"cash days":    func(s *Spec) { s.CashDays = CountOf(1) },
		"delivery":     func(s *Spec) { s.Delivery = "cash" },
		"odd lot":      func(s *Spec) { s.OddLot = "none" },
		"fee currency": func(s *Spec) { s.FeeCurrency = "" },
	} {
		changed := base
		changed.Fees = append([]SpecFee(nil), base.Fees...)
		change(&changed)
		rs, err := r.Resolve("cn_future", &changed)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if rs == first {
			t.Errorf("%s: a changed spec returned the cached rule set", name)
		}
		if _, err = r.Resolve("cn_future", &base); err != nil {
			t.Fatal(err)
		}
		first, _ = r.Resolve("cn_future", &base)
	}
	// The compiled rule set does not alias the caller's fee items.
	spec := venueFut
	spec.Symbol, spec.Fees = "m2707", append([]SpecFee(nil), venueFut.Fees...)
	rs, _ := r.Resolve("cn_future", &spec)
	spec.Fees[0].Rate = 99
	if rs.Spec().Fees[0].Rate != 1.5 {
		t.Errorf("rule set aliases the caller's fee items")
	}
}
