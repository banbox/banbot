package entry

// Scenario (e): ONE strategy (examples:ma_cross, fast 5 / slow 20 on 1h bars) over three markets in one run:
//
//	crypto  binance spot, 24h calendar, settles USDT, taker fee 0.1%
//	US      alpaca spot, America/New_York 09:30-16:00, Good Friday 2024-03-29 closed, settles USD, profile us_stock
//	A-share tushare (data-only; the paper venue fills), Asia/Shanghai 09:30-11:30 + 13:00-15:00, Qingming
//	        (04-04, 04-05) and Labor Day (05-01..05-03) closed, settles CNY, profile cn_stock
//
// The account is CNY (fx_rates USD/CNY 7, USDT/CNY 7.2), wallet CNY 1,000,000 + USD 100,000 + USDT 100,000, stake CNY
// 10,000 per entry. The run is repeated with each market alone; the orders of a market in the combined run must equal
// its single-market run (the markets do not influence each other: separate calendars, fills and per-currency cash),
// and the combined report totals (in CNY) must equal the sum of the single-market totals and of the orders'
// profits converted at the configured rates. Both databases must give the identical normalized report.

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

type multiMarket struct {
	name   string
	venue  string
	cfg    string // the `markets:` entry
	bases  []string
	rate   float64 // settle currency -> CNY
	market func(env *e2eEnv, base string) *banexg.Market
	price  func(base string, phase int) float64
	cal    func(env *e2eEnv, v *e2eVenue, m *banexg.Market)
}

func multiMarkets() []multiMarket {
	return []multiMarket{
		{name: "crypto", venue: "binance", cfg: "{venue: binance, type: spot, profile: crypto}", bases: []string{"BTC", "ETH"}, rate: 7.2,
			market: func(env *e2eEnv, base string) *banexg.Market {
				return &banexg.Market{ID: base + env.Tag, Symbol: base + env.Tag + "/USDT", Base: base + env.Tag, Quote: "USDT", Settle: "USDT",
					Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetCrypto, Active: true, ContractSize: 1, Taker: 0.001, Maker: 0.001,
					Created:   1_500_000_000_000,
					Precision: &banexg.Precision{Amount: 0.0001, Price: 0.01, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
					Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 0.0001, Max: 1e9}}}
			},
			price: func(base string, phase int) float64 { return map[string]float64{"BTC": 40000, "ETH": 2500}[base] }},
		{name: "us", venue: "alpaca", cfg: "{venue: alpaca, type: spot, profile: us_stock}", bases: []string{"AAPL", "MSFT"}, rate: 7,
			market: func(env *e2eEnv, base string) *banexg.Market { return e2eUSStock(env, base, false) },
			price:  func(base string, phase int) float64 { return map[string]float64{"AAPL": 180, "MSFT": 400}[base] },
			cal: func(env *e2eEnv, v *e2eVenue, m *banexg.Market) {
				env.SeedCalendar(v, m, 20240101, 20241231, []int32{20240329}, nil)
			}},
		{name: "cn", venue: "tushare", cfg: "{data: tushare, type: spot, profile: cn_stock}", bases: []string{"600000", "000001"}, rate: 1,
			market: func(env *e2eEnv, base string) *banexg.Market {
				return &banexg.Market{ID: "C" + base + env.Tag, Symbol: "C" + base + env.Tag, Base: "C" + base + env.Tag, Quote: "CNY", Settle: "CNY",
					Type: banexg.MarketSpot, Spot: true, Asset: banexg.AssetStock, Active: true, ContractSize: 1,
					ExgReal: "Y" + env.Tag, TimeZone: "Asia/Shanghai",
					Sessions: []banexg.SessionSpec{{Kind: "regular", Start: 9*60 + 30, End: 11*60 + 30}, {Kind: "regular", Start: 13 * 60, End: 15 * 60}},
					Stock:    &banexg.StockSpec{LotSize: 100}, Created: 1_500_000_000_000,
					Precision: &banexg.Precision{Amount: 1, Price: 0.01, ModeAmount: banexg.PrecModeTickSize, ModePrice: banexg.PrecModeTickSize},
					Limits:    banexg.MarketLimits{Amount: banexg.LimitRange{Min: 100, Max: 1e9}}}
			},
			price: func(base string, phase int) float64 { return map[string]float64{"600000": 10, "000001": 12}[base] },
			cal: func(env *e2eEnv, v *e2eVenue, m *banexg.Market) {
				env.SeedCalendar(v, m, 20240101, 20241231, []int32{20240404, 20240405, 20240501, 20240502, 20240503}, nil)
			}},
	}
}

// multiScenario builds the run of the markets named in include.
func multiScenario(include map[string]bool) func(env *e2eEnv) *e2eSetup {
	return func(env *e2eEnv) *e2eSetup {
		t := env.T
		from, to := nyMS(t, "2024-03-04 00:00"), nyMS(t, "2024-05-08 00:00")
		var marketsYAML, pairs []string
		for _, mm := range multiMarkets() {
			if !include[mm.name] {
				continue
			}
			marketsYAML = append(marketsYAML, fmt.Sprintf("  %s: %s", mm.name, mm.cfg))
			var ms []*banexg.Market
			for _, base := range mm.bases {
				ms = append(ms, mm.market(env, base))
			}
			v := env.Venue(mm.venue, banexg.MarketSpot, ms...)
			if mm.cal != nil {
				mm.cal(env, v, ms[0])
			}
			inss := env.Seed(v)
			for i, m := range ms {
				ins := inss[m.Symbol]
				pairs = append(pairs, m.Symbol)
				p0, phase := mm.price(mm.bases[i], i), float64(i)*17
				bars := env.SessionBars(ins, "1h", from, to, func(ms int64) (o, h, l, c float64) {
					hr := float64(ms / 3600000)
					at := func(x float64) float64 {
						return math.Round(p0*(1+0.06*math.Sin(2*math.Pi*(x+phase)/90)+0.02*math.Sin(2*math.Pi*(x+phase)/23))*100) / 100
					}
					o, c = at(hr), at(hr+1)
					return o, math.Max(o, c), math.Min(o, c), c
				})
				env.InsertBars(ins, "1h", bars)
			}
		}
		cfg := fmt.Sprintf(`
markets:
%s
base_currency: CNY
fx_rates: {USD/CNY: 7, USDT/CNY: 7.2}
wallet_amounts: {CNY: 1000000, USD: 100000, USDT: 100000}
stake_amount: 10000
accounts: {default: {leverage: 1}}
run_policy:
  - name: examples:ma_cross
    run_timeframes: [1h]
    pairs: [%s]
`, strings.Join(marketsYAML, "\n"), strings.Join(pairs, ", "))
		return &e2eSetup{Config: cfg, TimeStart: "2024-03-05T00:00:00Z", TimeEnd: "2024-05-08T00:00:00Z"}
	}
}

func multiNames(all ...string) map[string]bool {
	res := map[string]bool{}
	for _, n := range all {
		res[n] = true
	}
	return res
}

// multiLines normalizes the orders of one market of a run (the run tag removed from the symbols).
func multiLines(res *e2eResult, mm multiMarket) []string {
	var lines []string
	for _, od := range res.Orders {
		if od.Currency() != map[string]string{"crypto": "USDT", "us": "USD", "cn": "CNY"}[mm.name] {
			continue
		}
		sym := strings.ReplaceAll(od.Symbol, res.Tag, "")
		exitAt := od.ExitAt
		if od.ExitTag == core.ExitTagBotStop {
			// the run's last bar closes what is still open at the global end of the timeline: a market that closed
			// earlier (A-share 15:00) is closed at the end of the longer calendar of the combined run, same price
			exitAt = 0
		}
		lines = append(lines, fmt.Sprintf("%s|%v|%s|%s|%d|%s|%s|%s|%s|%s|%s|%d|%d", sym, od.Short, od.EnterTag, od.ExitTag, od.Status,
			e2eNum(od.Enter.Filled), e2eNum(od.Enter.Average), e2eNum(od.Exit.Average), e2eFee(od.Enter), e2eFee(od.Exit),
			e2eNum(od.Profit), od.EnterAt, exitAt))
	}
	sort.Strings(lines)
	return lines
}

func TestE2EMultiMarketOneStrategy(t *testing.T) {
	all := e2eRun(t, "multi_all", multiScenario(multiNames("crypto", "us", "cn")))
	single := map[string]map[string]*e2eResult{}
	for _, mm := range multiMarkets() {
		single[mm.name] = e2eRun(t, "multi_"+mm.name, multiScenario(multiNames(mm.name)))
	}
	for backend, comb := range all {
		var sumProfit, sumFee, sumFin float64
		var orders int
		for _, mm := range multiMarkets() {
			one := single[mm.name][backend]
			a, b := multiLines(comb, mm), multiLines(one, mm)
			if len(b) < 2 {
				t.Errorf("%s/%s: only %d orders in the single-market run: the strategy never traded", backend, mm.name, len(b))
			}
			if strings.Join(a, "\n") != strings.Join(b, "\n") {
				t.Errorf("%s/%s: orders of the combined run differ from the single-market run\ncombined (%d):\n%s\nsingle (%d):\n%s",
					backend, mm.name, len(a), strings.Join(a, "\n"), len(b), strings.Join(b, "\n"))
			}
			orders += len(b)
			sumProfit += one.Num("totProfit")
			sumFee += one.Num("totFee")
			sumFin += one.Num("finBalance") - 1_000_000 - 100_000*7 - 100_000*7.2
			t.Logf("%s/%s: %d orders, profit %.2f CNY, fee %.2f CNY, final %.2f", backend, mm.name, len(b), one.Num("totProfit"), one.Num("totFee"), one.Num("finBalance"))
		}
		if len(comb.Orders) != orders {
			t.Errorf("%s: combined run has %d orders, single runs %d", backend, len(comb.Orders), orders)
		}
		e2eCents(t, backend+" combined totProfit (CNY)", comb.Num("totProfit"), sumProfit)
		e2eCents(t, backend+" combined totFee (CNY)", comb.Num("totFee"), sumFee)
		e2eCents(t, backend+" combined finBalance (CNY)", comb.Num("finBalance"), 1_000_000+700_000+720_000+sumFin)
		var conv float64
		rates := map[string]float64{"USDT": 7.2, "USD": 7, "CNY": 1}
		for _, od := range comb.Orders {
			conv += od.Profit * rates[od.Currency()]
		}
		if math.Abs(conv-comb.Num("totProfit")) > 0.5 {
			t.Errorf("%s: totProfit %.4f is not the FX-converted sum of the order profits %.4f", backend, comb.Num("totProfit"), conv)
		}
		if got, ok := comb.Detail["fxUnavailable"].([]any); !ok || len(got) != 0 {
			t.Errorf("%s: fxUnavailable = %v", backend, comb.Detail["fxUnavailable"])
		}
		t.Logf("%s combined: %d orders, totProfit %.2f CNY, totFee %.2f CNY, finBalance %.2f", backend, len(comb.Orders), comb.Num("totProfit"), comb.Num("totFee"), comb.Num("finBalance"))
	}
}
