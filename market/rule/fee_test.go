package rule_test

import (
	"strings"
	"testing"

	. "github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/market/rule/profile"
)

func TestFee(t *testing.T) {
	spotNoRates, perpNoRates := btcSpot, btcPerp
	perpNoRates.Maker, perpNoRates.Taker = 0, 0
	mes := esFut
	mes.Symbol, mes.Product, mes.Multiplier = "MESH7", "MES", 5
	sh, ny, hk := "Asia/Shanghai", "America/New_York", "Asia/Hong_Kong"
	type item struct {
		name string
		amt  float64
	}
	cases := []struct {
		name    string
		profile string
		spec    Spec
		fill    Fill
		date    string // fill date in tz, "" = latest rates
		tz      string
		cur     string
		total   float64
		items   []item
	}{
		// China A-shares: broker commission with CNY 5 minimum, seller stamp duty, transfer fee.
		{"a-share small buy pays min commission", "cn_stock", aShare, Fill{Side: Buy, Price: 10, Qty: 100}, "", "", "CNY", 5.01,
			[]item{{"commission", 5}, {"transfer_fee", 0.01}}},
		{"a-share small sell adds stamp duty", "cn_stock", aShare, Fill{Side: Sell, Price: 10, Qty: 100}, "", "", "CNY", 5.51,
			[]item{{"commission", 5}, {"stamp_duty", 0.5}, {"transfer_fee", 0.01}}},
		{"a-share large buy", "cn_stock", aShare, Fill{Side: Buy, Price: 50, Qty: 10000}, "", "", "CNY", 130,
			[]item{{"commission", 125}, {"transfer_fee", 5}}},
		{"a-share large sell", "cn_stock", aShare, Fill{Side: Sell, Price: 50, Qty: 10000}, "", "", "CNY", 380,
			[]item{{"commission", 125}, {"stamp_duty", 250}, {"transfer_fee", 5}}},
		{"stamp duty 0.1% the day before the cut", "cn_stock", aShare, Fill{Side: Sell, Price: 10, Qty: 1000}, "2023-08-27", sh, "CNY", 15.1,
			[]item{{"commission", 5}, {"stamp_duty", 10}, {"transfer_fee", 0.1}}},
		{"stamp duty 0.05% from 2023-08-28", "cn_stock", aShare, Fill{Side: Sell, Price: 10, Qty: 1000}, "2023-08-28", sh, "CNY", 10.1,
			[]item{{"commission", 5}, {"stamp_duty", 5}, {"transfer_fee", 0.1}}},
		{"transfer fee 0.002% before 2022-04-29", "cn_stock", aShare, Fill{Side: Buy, Price: 10, Qty: 1000}, "2022-04-28", sh, "CNY", 5.2,
			[]item{{"commission", 5}, {"transfer_fee", 0.2}}},
		{"transfer fee 0.001% from 2022-04-29", "cn_stock", aShare, Fill{Side: Buy, Price: 10, Qty: 1000}, "2022-04-29", sh, "CNY", 5.1,
			[]item{{"commission", 5}, {"transfer_fee", 0.1}}},
		{"etf has no stamp duty or transfer fee", "cn_stock", aETF, Fill{Side: Sell, Price: 4, Qty: 1000}, "", "", "CNY", 5,
			[]item{{"commission", 5}}},

		// US stocks: per-share commission with min and 1% cap, sell-side regulatory fees.
		{"us buy min commission", "us_stock", usStock, Fill{Side: Buy, Price: 150, Qty: 100}, "", "", "USD", 1, []item{{"commission", 1}}},
		{"us sell 2026 rates", "us_stock", usStock, Fill{Side: Sell, Price: 150, Qty: 100}, "2026-06-01", ny, "USD", 1.33,
			[]item{{"commission", 1}, {"sec_fee", 0.31}, {"finra_taf", 0.02}}},
		{"us sell while the sec fee was zero", "us_stock", usStock, Fill{Side: Sell, Price: 150, Qty: 100}, "2025-06-01", ny, "USD", 1.02,
			[]item{{"commission", 1}, {"sec_fee", 0}, {"finra_taf", 0.02}}},
		{"us sell 2024 sec fee", "us_stock", usStock, Fill{Side: Sell, Price: 150, Qty: 100}, "2024-06-01", ny, "USD", 1.44,
			[]item{{"commission", 1}, {"sec_fee", 0.42}, {"finra_taf", 0.02}}},
		{"us taf per-trade maximum", "us_stock", usStock, Fill{Side: Sell, Price: 10, Qty: 100000}, "2026-06-01", ny, "USD", 530.39,
			[]item{{"commission", 500}, {"sec_fee", 20.6}, {"finra_taf", 9.79}}},
		{"us taf maximum before 2026", "us_stock", usStock, Fill{Side: Sell, Price: 10, Qty: 100000}, "2025-06-01", ny, "USD", 508.3,
			[]item{{"commission", 500}, {"sec_fee", 0}, {"finra_taf", 8.3}}},
		{"us 1% cap on a penny stock", "us_stock", usStock, Fill{Side: Buy, Price: 0.05, Qty: 1000}, "", "", "USD", 0.5, []item{{"commission", 0.5}}},
		{"us cap beats the minimum", "us_stock", usStock, Fill{Side: Buy, Price: 0.5, Qty: 10}, "", "", "USD", 0.05, []item{{"commission", 0.05}}},

		// Hong Kong: stamp duty rounded up to the dollar, levies to the cent.
		{"hk buy", "hk_stock", hkStock, Fill{Side: Buy, Price: 123.45, Qty: 100}, "", "", "HKD", 18.27,
			[]item{{"commission", 3.7}, {"stamp_duty", 13}, {"trading_fee", 0.7}, {"sfc_levy", 0.33}, {"afrc_levy", 0.02}, {"settlement_fee", 0.52}}},
		{"hk 2022: 0.13% stamp duty, settlement minimum, afrc levy", "hk_stock", hkStock, Fill{Side: Sell, Price: 100, Qty: 100}, "2022-06-01", hk, "HKD", 18.79,
			[]item{{"commission", 3}, {"stamp_duty", 13}, {"trading_fee", 0.5}, {"sfc_levy", 0.27}, {"afrc_levy", 0.02}, {"settlement_fee", 2}}},
		{"hk 2021: before the afrc levy", "hk_stock", hkStock, Fill{Side: Sell, Price: 100, Qty: 100}, "2021-06-01", hk, "HKD", 15.77,
			[]item{{"commission", 3}, {"stamp_duty", 10}, {"trading_fee", 0.5}, {"sfc_levy", 0.27}, {"afrc_levy", 0}, {"settlement_fee", 2}}},
		{"hk settlement fee maximum before 2025-06-30", "hk_stock", hkStock, Fill{Side: Buy, Price: 100, Qty: 100000}, "2025-06-27", hk, "HKD", 13950,
			[]item{{"commission", 3000}, {"stamp_duty", 10000}, {"trading_fee", 565}, {"sfc_levy", 270}, {"afrc_levy", 15}, {"settlement_fee", 100}}},

		// China futures: by value with a close-today rate; contract multiplier from the product rule.
		{"index future open", "cn_future", ifFut, Fill{Side: Buy, Offset: OffsetOpen, Price: 4000, Qty: 2}, "", "", "CNY", 55.2, []item{{"commission", 55.2}}},
		{"index future close yesterday", "cn_future", ifFut, Fill{Side: Sell, Offset: OffsetCloseYesterday, Price: 4000, Qty: 2}, "", "", "CNY", 55.2, []item{{"commission", 55.2}}},
		{"index future close today is 10x", "cn_future", ifFut, Fill{Side: Sell, Offset: OffsetCloseToday, Price: 4000, Qty: 2}, "", "", "CNY", 552, []item{{"commission", 552}}},
		{"rebar close today", "cn_future", rbFut, Fill{Side: Sell, Offset: OffsetCloseToday, Price: 3500, Qty: 10}, "", "", "CNY", 35, []item{{"commission", 35}}},

		// US futures: per contract.
		{"e-mini", "us_future", esFut, Fill{Side: Buy, Price: 5000, Qty: 3}, "", "", "USD", 6.75,
			[]item{{"commission", 2.55}, {"exchange_fee", 4.14}, {"nfa_fee", 0.06}}},
		{"micro product rule", "us_future", mes, Fill{Side: Sell, Price: 5000, Qty: 3}, "", "", "USD", 1.86,
			[]item{{"commission", 0.75}, {"exchange_fee", 1.05}, {"nfa_fee", 0.06}}},

		// Crypto: maker/taker, from the instrument when it has rates.
		{"perp taker rate from spec", "crypto", btcPerp, Fill{Side: Buy, Price: 50000, Qty: 0.02}, "", "", "USDT", 0.45, []item{{"commission", 0.45}}},
		{"perp maker rate from spec", "crypto", btcPerp, Fill{Side: Sell, Maker: true, Price: 50000, Qty: 0.02}, "", "", "USDT", 0.18, []item{{"commission", 0.18}}},
		{"perp profile taker", "crypto", perpNoRates, Fill{Side: Buy, Price: 50000, Qty: 0.02}, "", "", "USDT", 0.5, []item{{"commission", 0.5}}},
		{"perp profile maker", "crypto", perpNoRates, Fill{Side: Buy, Maker: true, Price: 50000, Qty: 0.02}, "", "", "USDT", 0.2, []item{{"commission", 0.2}}},
		{"spot profile rate", "crypto", spotNoRates, Fill{Side: Buy, Price: 50000, Qty: 0.02}, "", "", "USDT", 1, []item{{"commission", 1}}},
		{"inverse fee in base", "crypto", btcCoinM, Fill{Side: Buy, Price: 50000, Qty: 10}, "", "", "BTC", 0.00001, []item{{"commission", 0.00001}}},

		{"forex spread only", "forex", eurUsd, Fill{Side: Buy, Price: 1.1, Qty: 10000}, "", "", "USD", 0, nil},
		{"bond min commission", "bond", usBond, Fill{Side: Buy, Price: 99.5, Qty: 10000}, "", "", "USD", 5, []item{{"commission", 5}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rs := resolve(t, c.profile, c.spec)
			if c.date != "" {
				c.fill.TimeMS = dateMS(t, c.date, c.tz)
			}
			res := rs.Fee(c.fill, nil)
			if res.Currency != c.cur || !near(res.Total, c.total) || res.N != len(c.items) {
				t.Fatalf("Fee = %v %s with %+v; want %v %s with %d items", res.Total, res.Currency, res.List(), c.total, c.cur, len(c.items))
			}
			for i, it := range c.items {
				if got := res.Items[i]; got.Name != it.name || !near(got.Amount, it.amt) {
					t.Errorf("item %d = %s %v, want %s %v", i, got.Name, got.Amount, it.name, it.amt)
				}
			}
		})
	}
}

func TestFeeScheduleBoundary(t *testing.T) {
	rs := resolve(t, "cn_stock", aShare)
	cut := dateMS(t, "2023-08-28", "Asia/Shanghai") // midnight Shanghai, not UTC
	for _, c := range []struct {
		ms   int64
		want float64
	}{{cut - 1, 10}, {cut, 5}, {cut + 1, 5}, {0, 5}, {1, 10}} {
		res := rs.Fee(Fill{Side: Sell, Price: 10, Qty: 1000, TimeMS: c.ms}, nil)
		if got := res.ByType(FeeTax); !near(got, c.want) {
			t.Errorf("stamp duty at %d = %v, want %v", c.ms, got, c.want)
		}
	}
}

func TestFeeByType(t *testing.T) {
	res := resolve(t, "hk_stock", hkStock).Fee(Fill{Side: Buy, Price: 123.45, Qty: 100}, nil)
	for typ, want := range map[string]float64{FeeCommission: 3.7, FeeTax: 13, FeeExchange: 0.7, FeeRegulatory: 0.35, FeeClearing: 0.52, FeeTransfer: 0} {
		if got := res.ByType(typ); !near(got, want) {
			t.Errorf("ByType(%s) = %v, want %v", typ, got, want)
		}
	}
}

// A per-order minimum is charged once however the order fills.
func TestFeeMinimumOncePerOrder(t *testing.T) {
	rs := resolve(t, "cn_stock", aShare)
	cases := []struct {
		name       string
		fills      []Fill
		commission []float64 // per fill
		transfer   []float64
	}{
		{"three small fills share one minimum",
			[]Fill{{Side: Buy, Price: 10, Qty: 100}, {Side: Buy, Price: 10, Qty: 100}, {Side: Buy, Price: 10, Qty: 100}},
			[]float64{5, 0, 0}, []float64{0.01, 0.01, 0.01}},
		{"later fills pay only what exceeds the minimum",
			[]Fill{{Side: Buy, Price: 100, Qty: 100}, {Side: Buy, Price: 100, Qty: 300}, {Side: Buy, Price: 100, Qty: 400}},
			[]float64{5, 5, 10}, []float64{0.1, 0.3, 0.4}},
		{"a first fill above the minimum",
			[]Fill{{Side: Buy, Price: 100, Qty: 1000}, {Side: Buy, Price: 100, Qty: 100}},
			[]float64{25, 2.5}, []float64{1, 0.1}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var st FeeState
			sumFee, whole := 0.0, Fill{Side: Buy}
			for i, f := range c.fills {
				res := rs.Fee(f, &st)
				if got := res.ByType(FeeCommission); !near(got, c.commission[i]) {
					t.Errorf("fill %d commission = %v, want %v", i+1, got, c.commission[i])
				}
				if got := res.ByType(FeeTransfer); !near(got, c.transfer[i]) {
					t.Errorf("fill %d transfer = %v, want %v", i+1, got, c.transfer[i])
				}
				sumFee += res.Total
				whole.Qty += f.Qty
				whole.Price = f.Price
			}
			// Same price on every fill: the order costs what a single fill of it would.
			if one := rs.Fee(whole, nil); !near(sumFee, one.Total) {
				t.Errorf("sum over fills = %v, single fill = %v", sumFee, one.Total)
			}
		})
	}
	// Without state every fill is its own order.
	if res := rs.Fee(Fill{Side: Buy, Price: 10, Qty: 100}, nil); !near(res.ByType(FeeCommission), 5) {
		t.Errorf("stateless fill commission = %v, want 5", res.ByType(FeeCommission))
	}
	// Cap and minimum across fills (US: min 1, max 1% of the order's value).
	us := resolve(t, "us_stock", usStock)
	var st FeeState
	got := []float64{us.Fee(Fill{Side: Buy, Price: 0.5, Qty: 10}, &st).Total, us.Fee(Fill{Side: Buy, Price: 150, Qty: 100}, &st).Total, us.Fee(Fill{Side: Buy, Price: 150, Qty: 100}, &st).Total}
	for i, want := range []float64{0.05, 0.95, 0.05} { // capped at 1% of 5; min 1 for 110 shares; 210 shares × 0.005 = 1.05
		if !near(got[i], want) {
			t.Errorf("us fill %d = %v, want %v", i+1, got[i], want)
		}
	}
}

const feeProfile = `
name: f
default:
  fees:
    - {name: commission, basis: notional, rate: 0.001, maker: -0.0001, currency: received}
rules:
  - match: {asset: flat}
    set:
      multiplier: 10
      fees:
        - {name: commission, disabled: true}
        - {name: ticket, type: commission, basis: flat, rate: 2}
        - {name: per_unit, type: exchange, basis: unit, rate: 0.01}
        - {name: per_contract, type: clearing, basis: contract, rate: 0.5}
        - {name: open_only, type: other, basis: contract, rate: 1, offsets: [open]}
        - {name: closes, type: other, basis: contract, rate: 3, offsets: [close, close_today], side: sell}
        - {name: literal, basis: flat, rate: 0, currency: settle}
`

func TestFeeComponents(t *testing.T) {
	r := NewEmptyResolver()
	if err := profile.Load(r, []byte(feeProfile)); err != nil {
		t.Fatal(err)
	}
	spot, err := r.Resolve("f", &Spec{Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"})
	if err != nil {
		t.Fatal(err)
	}
	// "received": a buy pays in base on the quantity, a sell pays in quote on the value.
	if res := spot.Fee(Fill{Side: Buy, Price: 2000, Qty: 3}, nil); res.Currency != "ETH" || !near(res.Total, 0.003) {
		t.Errorf("buy fee = %v %s, want 0.003 ETH", res.Total, res.Currency)
	}
	if res := spot.Fee(Fill{Side: Sell, Price: 2000, Qty: 3}, nil); res.Currency != "USDT" || !near(res.Total, 6) {
		t.Errorf("sell fee = %v %s, want 6 USDT", res.Total, res.Currency)
	}
	// A maker rebate is negative and never raised to a minimum.
	if res := spot.Fee(Fill{Side: Sell, Maker: true, Price: 2000, Qty: 3}, nil); !near(res.Total, -0.6) {
		t.Errorf("maker rebate = %v, want -0.6", res.Total)
	}

	flat, err := r.Resolve("f", &Spec{Symbol: "X", Asset: "flat", Settle: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name  string
		fill  Fill
		want  map[string]float64
		total float64
	}{
		{"open", Fill{Side: Buy, Offset: OffsetOpen, Price: 7, Qty: 4}, map[string]float64{"ticket": 2, "per_unit": 0.4, "per_contract": 2, "open_only": 4, "literal": 0}, 8.4},
		{"sell close", Fill{Side: Sell, Offset: OffsetClose, Price: 7, Qty: 4}, map[string]float64{"ticket": 2, "per_unit": 0.4, "per_contract": 2, "closes": 12, "literal": 0}, 16.4},
		{"buy close: side filter", Fill{Side: Buy, Offset: OffsetClose, Price: 7, Qty: 4}, map[string]float64{"ticket": 2, "per_unit": 0.4, "per_contract": 2, "literal": 0}, 4.4},
		{"close yesterday: offset filter", Fill{Side: Sell, Offset: OffsetCloseYesterday, Price: 7, Qty: 4}, map[string]float64{"ticket": 2, "per_unit": 0.4, "per_contract": 2, "literal": 0}, 4.4},
		{"no offset: unfiltered components only", Fill{Side: Sell, Price: 7, Qty: 4}, map[string]float64{"ticket": 2, "per_unit": 0.4, "per_contract": 2, "literal": 0}, 4.4},
	}
	for _, c := range cases {
		res := flat.Fee(c.fill, nil)
		if res.N != len(c.want) || !near(res.Total, c.total) {
			t.Errorf("%s: %+v total %v, want %d items total %v", c.name, res.List(), res.Total, len(c.want), c.total)
			continue
		}
		for _, it := range res.List() {
			if want, ok := c.want[it.Name]; !ok || !near(it.Amount, want) {
				t.Errorf("%s: item %s = %v, want %v (present %v)", c.name, it.Name, it.Amount, want, ok)
			}
		}
	}
	// A flat fee is charged once per order.
	var st FeeState
	first, second := flat.Fee(Fill{Side: Buy, Offset: OffsetOpen, Price: 7, Qty: 1}, &st), flat.Fee(Fill{Side: Buy, Offset: OffsetOpen, Price: 7, Qty: 1}, &st)
	if !near(first.ByType(FeeCommission), 2) || !near(second.ByType(FeeCommission), 0) {
		t.Errorf("flat fee over two fills = %v, %v; want 2, 0", first.ByType(FeeCommission), second.ByType(FeeCommission))
	}
	if got := len(flat.Fees()); got != 6 {
		t.Errorf("Fees() lists %d components, want 6 (disabled one omitted)", got)
	}
}

func TestFeeErrors(t *testing.T) {
	cases := []struct{ name, fees, want string }{
		{"mixed currencies", `[{name: a, rate: 0.1, currency: quote}, {name: b, rate: 0.1, currency: base}]`, "currency"},
		{"duplicate name", `[{name: a, rate: 0.1}, {name: a, rate: 0.2}]`, "duplicate"},
		{"no name", `[{rate: 0.1}]`, "no name"},
		{"unknown basis", `[{name: a, basis: weight}]`, "basis"},
		{"unknown type", `[{name: a, type: bribe}]`, "type"},
		{"unknown side", `[{name: a, side: long}]`, "side"},
		{"unknown offset", `[{name: a, offsets: [flip]}]`, "offsets"},
		{"unknown round mode", `[{name: a, round_mode: bank}]`, "round_mode"},
		{"bad schedule date", `[{name: a, schedule: [{from: 2023/08/28, rate: 1}]}]`, "schedule"},
		{"schedule out of order", `[{name: a, schedule: [{from: "2023-08-28", rate: 1}, {from: "2022-01-01", rate: 2}]}]`, "not after"},
		{"negative minimum", `[{name: a, min: -1}]`, "min"},
		{"too many", `[{name: a}, {name: b}, {name: c}, {name: d}, {name: e}, {name: f}, {name: g}, {name: h}, {name: i}]`, "at most"},
	}
	for _, c := range cases {
		r := NewEmptyResolver()
		if err := profile.Load(r, []byte("name: p\ndefault:\n  fees: "+c.fees)); err != nil {
			t.Errorf("%s: Load: %v", c.name, err)
			continue
		}
		_, err := r.Resolve("p", &Spec{Symbol: "S", Base: "B", Quote: "Q"})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: Resolve error = %v, want it to mention %q", c.name, err, c.want)
		}
	}
}
