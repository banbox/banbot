package rule_test

import (
	"testing"

	. "github.com/banbox/banbot/market/rule"
)

// Values below were checked against primary sources (exchange/regulator rulebooks and fee tables);
// doc/project/10_rule.md "Source table" lists the source and effective date of each. A failing case
// means a profile value drifted from the verified number: re-verify before changing the expectation.

func feeByName(t *testing.T, rs *RuleSet, f Fill) map[string]float64 {
	t.Helper()
	res := rs.Fee(f, nil)
	out := make(map[string]float64, res.N)
	for _, it := range res.Items[:res.N] {
		out[it.Name] = it.Amount
	}
	return out
}

func TestVerifiedRegulatoryFees(t *testing.T) {
	ny, hk, sh, chi := "America/New_York", "Asia/Hong_Kong", "Asia/Shanghai", "America/Chicago"
	opt := Spec{Symbol: "AAPL260116C00200000", Scope: "XNAS", Asset: "stock", Kind: KindOption, Multiplier: 100, Tick: 0.01, QtyStep: 1, Quote: "USD", Settle: "USD"}
	etfHK := Spec{Symbol: "2800.HK", Scope: "XHKG", Asset: "etf", Kind: KindSpot, Quote: "HKD", Settle: "HKD", Lot: 500}
	// 1,000,000 of notional on a sale: 10,000 shares at 100; 100 option contracts at a premium of 100.
	sell := Fill{Side: Sell, Price: 100, Qty: 10000}
	osell := Fill{Side: Sell, Price: 100, Qty: 100}
	big := Fill{Side: Sell, Price: 10, Qty: 100000} // 1,000,000 of notional, large enough to hit the per-trade TAF maximum
	cases := []struct {
		name    string
		profile string
		spec    Spec
		fill    Fill
		date    string
		tz      string
		item    string
		want    float64
	}{
		// SEC Section 31 fee rate advisories (per million of sales): 8.00 -> 27.80 -> 0.00 -> 20.60.
		{"sec 8.00 until 2024-05-21", "us_stock", usStock, sell, "2024-05-21", ny, "sec_fee", 8},
		{"sec 27.80 from 2024-05-22", "us_stock", usStock, sell, "2024-05-22", ny, "sec_fee", 27.8},
		{"sec 27.80 until 2025-05-13", "us_stock", usStock, sell, "2025-05-13", ny, "sec_fee", 27.8},
		{"sec 0.00 from 2025-05-14", "us_stock", usStock, sell, "2025-05-14", ny, "sec_fee", 0},
		{"sec 0.00 until 2026-04-03", "us_stock", usStock, sell, "2026-04-03", ny, "sec_fee", 0},
		{"sec 20.60 from 2026-04-04", "us_stock", usStock, sell, "2026-04-04", ny, "sec_fee", 20.6},
		{"sec applies to option sales", "us_stock", opt, osell, "2026-06-01", ny, "sec_fee", 20.6},
		// FINRA TAF on shares: 0.000166 (max 8.30), 0.000195 (max 9.79) from 2026, paused for 2026-Q4, resumed 2027.
		{"taf 2025 per share, capped at 8.30", "us_stock", usStock, big, "2025-06-01", ny, "finra_taf", 8.3},
		{"taf 2026 per share, capped at 9.79", "us_stock", usStock, big, "2026-06-01", ny, "finra_taf", 9.79},
		{"taf 2025 per share below the cap", "us_stock", usStock, sell, "2025-06-01", ny, "finra_taf", 1.66},
		{"taf 2026 below the cap", "us_stock", usStock, Fill{Side: Sell, Price: 100, Qty: 2500}, "2026-06-01", ny, "finra_taf", 0.49},
		{"taf paused 2026-10-01", "us_stock", usStock, sell, "2026-10-01", ny, "finra_taf", 0},
		{"taf paused 2026-12-31", "us_stock", usStock, sell, "2026-12-31", ny, "finra_taf", 0},
		{"taf resumed 2027-01-01", "us_stock", usStock, big, "2027-01-01", ny, "finra_taf", 9.79},
		{"taf not charged on buys", "us_stock", usStock, Fill{Side: Buy, Price: 100, Qty: 10000}, "2026-06-01", ny, "finra_taf", 0},
		// FINRA TAF on option sales: per contract, no cap.
		{"option taf 2025 0.00279", "us_stock", opt, Fill{Side: Sell, Price: 100, Qty: 10000}, "2025-06-01", ny, "finra_taf", 27.9},
		{"option taf 2026 0.00329", "us_stock", opt, Fill{Side: Sell, Price: 100, Qty: 10000}, "2026-06-01", ny, "finra_taf", 32.9},
		{"option taf paused 2026-Q4", "us_stock", opt, Fill{Side: Sell, Price: 100, Qty: 10000}, "2026-11-01", ny, "finra_taf", 0},
		{"option taf resumed 2027", "us_stock", opt, Fill{Side: Sell, Price: 100, Qty: 10000}, "2027-02-01", ny, "finra_taf", 32.9},
		// NFA assessment fee per futures contract side.
		{"nfa 0.02 before the 2026-07 cut", "us_future", esFut, Fill{Side: Buy, Price: 5000, Qty: 100}, "2026-06-30", chi, "nfa_fee", 2},
		{"nfa 0.01 from 2026-07-01", "us_future", esFut, Fill{Side: Buy, Price: 5000, Qty: 100}, "2026-07-01", chi, "nfa_fee", 1},
		{"nfa 0.02 again from 2027-07-01", "us_future", esFut, Fill{Side: Buy, Price: 5000, Qty: 100}, "2027-07-01", chi, "nfa_fee", 2},
		// Hong Kong: stamp duty 0.1% / 0.13% / 0.1% (rounded up to the dollar), levies, settlement fee.
		{"hk stamp 0.1% before 2021-08-01", "hk_stock", hkStock, sell, "2021-07-31", hk, "stamp_duty", 1000},
		{"hk stamp 0.13% 2021-08-01", "hk_stock", hkStock, sell, "2021-08-01", hk, "stamp_duty", 1300},
		{"hk stamp 0.13% until 2023-11-16", "hk_stock", hkStock, sell, "2023-11-16", hk, "stamp_duty", 1300},
		{"hk stamp 0.1% from 2023-11-17", "hk_stock", hkStock, sell, "2023-11-17", hk, "stamp_duty", 1000},
		{"hk stamp rounds up to the dollar", "hk_stock", hkStock, Fill{Side: Buy, Price: 10.01, Qty: 100}, "2024-06-03", hk, "stamp_duty", 2},
		{"hk etf is exempt", "hk_stock", etfHK, sell, "2024-06-03", hk, "stamp_duty", 0},
		{"hk trading fee 0.005% before 2023", "hk_stock", hkStock, sell, "2022-12-31", hk, "trading_fee", 50},
		{"hk trading fee 0.00565% from 2023", "hk_stock", hkStock, sell, "2023-01-01", hk, "trading_fee", 56.5},
		{"hk sfc levy 0.0027%", "hk_stock", hkStock, sell, "2024-06-03", hk, "sfc_levy", 27},
		{"hk afrc levy 0.00015% from 2022", "hk_stock", hkStock, sell, "2022-01-01", hk, "afrc_levy", 1.5},
		{"hk afrc levy absent in 2021", "hk_stock", hkStock, sell, "2021-12-31", hk, "afrc_levy", 0},
		{"hk settlement 0.002% capped at 100", "hk_stock", hkStock, Fill{Side: Sell, Price: 1000, Qty: 10000}, "2025-06-29", hk, "settlement_fee", 100},
		{"hk settlement 0.002% below the cap", "hk_stock", hkStock, sell, "2025-06-29", hk, "settlement_fee", 20},
		{"hk settlement 0.0042% from 2025-06-30", "hk_stock", hkStock, sell, "2025-06-30", hk, "settlement_fee", 42},
		{"hk settlement minimum 2 before the restructure", "hk_stock", hkStock, Fill{Side: Buy, Price: 10, Qty: 1000}, "2025-06-29", hk, "settlement_fee", 2},
		// China A-shares: stamp duty (sell only), transfer fee, ETF exemption.
		{"cn stamp 0.1% before 2023-08-28", "cn_stock", aShare, sell, "2023-08-27", sh, "stamp_duty", 1000},
		{"cn stamp 0.05% from 2023-08-28", "cn_stock", aShare, sell, "2023-08-28", sh, "stamp_duty", 500},
		{"cn stamp not on buys", "cn_stock", aShare, Fill{Side: Buy, Price: 100, Qty: 10000}, "2024-01-02", sh, "stamp_duty", 0},
		{"cn transfer 0.002% before 2022-04-29", "cn_stock", aShare, sell, "2022-04-28", sh, "transfer_fee", 20},
		{"cn transfer 0.001% from 2022-04-29", "cn_stock", aShare, sell, "2022-04-29", sh, "transfer_fee", 10},
		{"cn etf no stamp duty", "cn_stock", aETF, sell, "2024-01-02", sh, "stamp_duty", 0},
		// China futures (CFFEX index futures, SHFE rebar): by value.
		{"cffex IF open 0.0023%", "cn_future", ifFut, Fill{Side: Buy, Offset: OffsetOpen, Price: 4000, Qty: 100}, "", "", "commission", 2760},
		{"cffex IF close today 0.023%", "cn_future", ifFut, Fill{Side: Sell, Offset: OffsetCloseToday, Price: 4000, Qty: 100}, "", "", "commission", 27600},
		{"shfe rb 0.01%", "cn_future", rbFut, Fill{Side: Buy, Offset: OffsetOpen, Price: 3500, Qty: 100}, "", "", "commission", 350},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs := resolve(t, c.profile, c.spec)
			f := c.fill
			if c.date != "" {
				f.TimeMS = dateMS(t, c.date, c.tz)
			}
			if got := feeByName(t, rs, f)[c.item]; !near(got, c.want) {
				t.Fatalf("%s = %v, want %v", c.item, got, c.want)
			}
		})
	}
}

func TestVerifiedTickTables(t *testing.T) {
	etfHK := Spec{Symbol: "2800.HK", Scope: "XHKG", Asset: "etf", Kind: KindSpot, Quote: "HKD", Settle: "HKD", Lot: 500}
	cases := []struct {
		name    string
		profile string
		spec    Spec
		price   float64
		want    float64
	}{
		// SEHK Part A (equities) after both minimum spread reduction phases.
		{"hk 0.2", "hk_stock", hkStock, 0.2, 0.001},
		{"hk 0.4", "hk_stock", hkStock, 0.4, 0.005},
		{"hk 5 (phase 2)", "hk_stock", hkStock, 5, 0.005},
		{"hk 15 (phase 1)", "hk_stock", hkStock, 15, 0.01},
		{"hk 30 (phase 1)", "hk_stock", hkStock, 30, 0.02},
		{"hk 80", "hk_stock", hkStock, 80, 0.05},
		{"hk 150", "hk_stock", hkStock, 150, 0.1},
		{"hk 300", "hk_stock", hkStock, 300, 0.2},
		{"hk 700", "hk_stock", hkStock, 700, 0.5},
		{"hk 1500", "hk_stock", hkStock, 1500, 1},
		{"hk 3000", "hk_stock", hkStock, 3000, 2},
		{"hk 8000", "hk_stock", hkStock, 8000, 5},
		// SEHK Part D (ETFs).
		{"hk etf 0.5", "hk_stock", etfHK, 0.5, 0.001},
		{"hk etf 3", "hk_stock", etfHK, 3, 0.002},
		{"hk etf 8", "hk_stock", etfHK, 8, 0.005},
		{"hk etf 15", "hk_stock", etfHK, 15, 0.01},
		{"hk etf 50", "hk_stock", etfHK, 50, 0.02},
		{"hk etf 150", "hk_stock", etfHK, 150, 0.05},
		{"hk etf 300", "hk_stock", etfHK, 300, 0.1},
		{"hk etf 800", "hk_stock", etfHK, 800, 0.2},
		{"hk etf 1500", "hk_stock", etfHK, 1500, 0.5},
		{"hk etf 3000", "hk_stock", etfHK, 3000, 1},
		// Regulation NMS Rule 612: 0.0001 below USD 1, 0.01 from USD 1 (half-penny tick not in force before 2027-11).
		{"us 0.5", "us_stock", usStock, 0.5, 0.0001},
		{"us 1.00", "us_stock", usStock, 1, 0.01},
		{"us 150", "us_stock", usStock, 150, 0.01},
		// SSE Trading Rules 3.3.11: 0.01 for A-shares, 0.001 for funds.
		{"cn a-share", "cn_stock", aShare, 10, 0.01},
		{"cn etf", "cn_stock", aETF, 4, 0.001},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := resolve(t, c.profile, c.spec).TickAt(c.price); !near(got, c.want) {
				t.Fatalf("TickAt(%v) = %v, want %v", c.price, got, c.want)
			}
		})
	}
}

func TestVerifiedSettlementAndLots(t *testing.T) {
	cases := []struct {
		name     string
		profile  string
		spec     Spec
		sellLock int
		cashDays int
		short    bool
	}{
		{"cn a-share T+1 trading, T+1 funds, no shorting", "cn_stock", aShare, 1, 1, false},
		{"hk T+0 trading, T+2 settlement", "hk_stock", hkStock, 0, 2, false},
		{"us T+0 trading, T+1 settlement since 2024-05-28 (cash account: no shorting)", "us_stock", usStock, 0, 1, false},
		{"us treasury T+1", "bond", usBond, 0, 1, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs := resolve(t, c.profile, c.spec)
			if rs.SellLockDays() != c.sellLock || rs.Settlement().CashDays != c.cashDays || rs.ShortAllowed() != c.short {
				t.Fatalf("sell lock %d, cash days %d, short %v; want %d, %d, %v", rs.SellLockDays(), rs.Settlement().CashDays, rs.ShortAllowed(), c.sellLock, c.cashDays, c.short)
			}
		})
	}
	// SSE Trading Rules 3.3.8: buys in multiples of 100, the odd remainder is sold in one order.
	cn := resolve(t, "cn_stock", aShare)
	if q, why := cn.RoundQty(true, 250, 0); q != 200 || why != OK {
		t.Errorf("a-share buy 250 -> %v %v, want 200", q, why)
	}
	if q, why := cn.RoundQty(false, 250, 250); q != 250 || why != OK {
		t.Errorf("a-share sell the whole 250 -> %v %v, want 250", q, why)
	}
}

func TestVerifiedMarginDefaults(t *testing.T) {
	// ESMA retail CFD limits: 30:1 for major FX (3.33%), 20:1 for major indices (5%).
	if r := resolve(t, "forex", eurUsd).Margin().Rate; !near(r, 0.0333) {
		t.Errorf("forex margin rate = %v, want 0.0333", r)
	}
	cfd := Spec{Symbol: "US500", Scope: "saxo", Asset: "cfd", Kind: KindSpot, Quote: "USD", Settle: "USD", Tick: 0.1}
	if r := resolve(t, "forex", cfd).Margin().Rate; !near(r, 0.05) {
		t.Errorf("index cfd margin rate = %v, want 0.05", r)
	}
	// FINRA Rule 4210(f)(2)(E) / Cboe strategy-based margin: 20% of the underlying, floor 10%.
	opt := Spec{Symbol: "AAPL260116C00200000", Scope: "XNAS", Asset: "stock", Kind: KindOption, Multiplier: 100, Tick: 0.01, QtyStep: 1}
	if m := resolve(t, "us_stock", opt).Margin().Option; m != (OptionMargin{Rate: 0.2, Floor: 0.1}) {
		t.Errorf("equity option margin = %+v, want 20%%/10%%", m)
	}
}
