package trader

import (
	"fmt"
	"github.com/banbox/banbot/strat/engine"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

func scnCNYAccountUSStock(t *testing.T) *scnEnv {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
			Multiplier: 1, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XNYS": cal},
		TZ:        "America/New_York", TF: "1h", Base: "CNY",
		Wallet:  map[string]float64{"CNY": 1_000_000, "USD": 100_000},
		FxRates: map[string]float64{"USD/CNY": 7},
	})
}

func scnCryptoSpot(t *testing.T) *scnEnv {
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "BTC/USDT", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Base: "BTC", Quote: "USDT", Settle: "USDT",
			Multiplier: 1, Tick: 0.01, Lot: 0.001, MinQty: 0.001, Fractional: true,
			Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 5}, Fees: orm.InsFees{RatesKnown: true}}},
		TF: "1h", Base: "USDT", Wallet: map[string]float64{"USDT": 10_000},
	})
}

// An inverse perpetual: 100 USD per contract, settled in BTC; the account counts in USD.
func scnInversePerp(t *testing.T) *scnEnv {
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "BTC/USD:BTC", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Inverse: true, Base: "BTC", Quote: "USD", Settle: "BTC",
			Multiplier: 100, Tick: 0.1, Lot: 1, MinQty: 1, MaxLeverage: 20, Rules: orm.InsRules{QtyStep: 1}, Fees: orm.InsFees{RatesKnown: true}}},
		TF: "1h", Market: banexg.MarketInverse, Base: "USD", Wallet: map[string]float64{"BTC": 10},
		FxRates: map[string]float64{"BTC/USD": 50_000},
	})
}

func scnAShareWithWallet(t *testing.T, cny float64) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "600000", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XSHG": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Base: "CNY", Wallet: map[string]float64{"CNY": cny},
	})
}

func (e *scnEnv) rejections() []strat.Rejection {
	var res []strat.Rejection
	for _, evt := range e.events {
		if evt.Kind == strat.EvtOrderRejected {
			res = append(res, *evt.Reject)
		}
	}
	return res
}

func (e *scnEnv) rejectReasons() []string {
	var res []string
	for _, r := range e.rejections() {
		res = append(res, r.Reason)
	}
	return res
}

// The stake of an EnterReq is an amount in the account base currency; the framework converts it with the FX
// rates, the multiplier and the lot rules of the instrument.
func TestStrategySizesInTheAccountBaseCurrency(t *testing.T) {
	cases := []struct {
		name     string
		env      func(*testing.T) *scnEnv
		open     string
		fill     string
		price    float64
		req      strat.EnterReq
		wantQty  float64
		wantRej  string
		wantCost float64 // the stake the strategy sees in the rejection
	}{
		// CNY 7,000 = USD 1,000 at 7.00: 10 shares at USD 100
		{name: "CNY account, USD stock", env: scnCNYAccountUSStock, open: "2024-06-03 10:00", fill: "2024-06-03 11:00",
			price: 100, req: strat.EnterReq{Tag: "t", LegalCost: 7_000}, wantQty: 10},
		// 1,000 USDT at 40,000 = 0.025 BTC on a 0.001 step
		{name: "crypto in USDT", env: scnCryptoSpot, open: "2024-03-05 20:00", fill: "2024-03-05 21:00",
			price: 40_000, req: strat.EnterReq{Tag: "t", LegalCost: 1_000}, wantQty: 0.025},
		// 1,000.55 USDT is 0.0250138 BTC: rounded down to the step
		{name: "crypto step rounding", env: scnCryptoSpot, open: "2024-03-05 20:00", fill: "2024-03-05 21:00",
			price: 40_000, req: strat.EnterReq{Tag: "t", LegalCost: 1_000.55}, wantQty: 0.025},
		// USD 1,000 = BTC 0.02 at 50,000; a contract is USD 100 = BTC 0.002: 10 contracts
		{name: "inverse perpetual", env: scnInversePerp, open: "2024-03-05 20:00", fill: "2024-03-05 21:00",
			price: 50_000, req: strat.EnterReq{Tag: "t", LegalCost: 1_000}, wantQty: 10},
		// CNY 10,550 at 10.00 = 1,055 shares: 10 lots of 100
		{name: "A-share board lot", env: scnAShare, open: "2024-03-04 10:00", fill: "2024-03-04 13:00",
			price: 10, req: strat.EnterReq{Tag: "t", LegalCost: 10_550}, wantQty: 1000},
		// CNY 500 at 10.00 = 50 shares: below one lot of 100
		{name: "A-share odd lot is below one lot", env: scnAShare, open: "2024-03-04 10:00", fill: "2024-03-04 13:00",
			price: 10, req: strat.EnterReq{Tag: "t", LegalCost: 500}, wantRej: "below_lot", wantCost: 500},
		// a stake in the base currency is not turned into a smaller order by a quantity request
		{name: "explicit quantity on the lot grid", env: scnAShare, open: "2024-03-04 10:00", fill: "2024-03-04 13:00",
			price: 10, req: strat.EnterReq{Tag: "t", Amount: 300}, wantQty: 300},
		{name: "explicit odd quantity", env: scnAShare, open: "2024-03-04 10:00", fill: "2024-03-04 13:00",
			price: 10, req: strat.EnterReq{Tag: "t", Amount: 50}, wantRej: "below_lot"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := tc.env(t)
			env.feed(scnBar{At: tc.open, C: tc.price}) // one earlier bar so the strategy has a price
			req := tc.req
			env.feedWith(scnBar{At: tc.fill, C: tc.price}, func(s *strat.StratJob) {
				if err := engine.Of(s).SubmitEnter(&req); err != nil {
					t.Fatalf("OpenOrder: %v", err.Short())
				}
			})
			env.feed(scnBar{At: nextHour(env, tc.fill), C: tc.price})
			if tc.wantRej != "" {
				if got := env.rejectReasons(); !reflect.DeepEqual(got, []string{tc.wantRej}) {
					t.Fatalf("rejections %v, want [%s]", got, tc.wantRej)
				}
				if tc.wantCost != 0 && env.rejections()[0].Cost != tc.wantCost {
					t.Fatalf("rejected stake %v, want %v", env.rejections()[0].Cost, tc.wantCost)
				}
				if n := len(env.OpenOrders()); n != 0 {
					t.Fatalf("%d orders open after a refusal", n)
				}
				return
			}
			if got := env.rejectReasons(); len(got) != 0 {
				t.Fatalf("unexpected rejections %v", got)
			}
			od := env.oneOpen()
			if od.Status != ormo.InOutStatusFullEnter {
				t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
			}
			scnExact(t, "filled quantity", od.Enter.Filled, tc.wantQty)
		})
	}
}

func nextHour(e *scnEnv, at string) string {
	return time.UnixMilli(e.ms(at) + e.tfMS).In(e.loc).Format("2006-01-02 15:04")
}

// Every reason a request or an order can be refused for reaches the strategy as EvtOrderRejected and is counted
// by reason, whether it was caught by OpenOrder or by the ledger when the order filled.
func TestEveryRejectionReasonIsDeliveredAndCounted(t *testing.T) {
	cases := []struct {
		name   string
		env    func(*testing.T) *scnEnv
		script func(t *testing.T, env *scnEnv)
		want   []string // reasons in delivery order
	}{
		{name: "no_short", env: scnAShare, want: []string{"no_short"}, script: func(t *testing.T, env *scnEnv) {
			env.feed(scnBar{At: "2024-03-04 10:00", C: 10})
			env.feedWith(scnBar{At: "2024-03-04 13:00", C: 10}, func(s *strat.StratJob) {
				if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", Short: true, Amount: 100}); err != nil {
					t.Fatalf("OpenOrder: %v", err.Short())
				}
			})
			env.feed(scnBar{At: "2024-03-04 14:00", C: 10})
		}},
		{name: "below_lot", env: scnAShare, want: []string{"below_lot"}, script: func(t *testing.T, env *scnEnv) {
			env.feed(scnBar{At: "2024-03-04 10:00", C: 10})
			env.feedWith(scnBar{At: "2024-03-04 13:00", C: 10}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 500})
			})
			env.feed(scnBar{At: "2024-03-04 14:00", C: 10})
		}},
		{name: "not_sellable (T+1)", env: scnAShare, want: []string{"not_sellable"}, script: func(t *testing.T, env *scnEnv) {
			env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", Amount: 1000})
			})
			env.feed(scnBar{At: "2024-03-04 13:00", C: 10})
			env.feedWith(scnBar{At: "2024-03-04 14:00", C: 10}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "same_day"})
			})
			env.feed(scnBar{At: "2024-03-05 10:00", C: 10}) // delivered with the next bar
		}},
		{name: "suspended", env: scnAShare, want: []string{"suspended"}, script: func(t *testing.T, env *scnEnv) {
			env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", Amount: 1000})
			})
			env.feed(scnBar{At: "2024-03-04 13:00", C: 10, Values: map[string]any{"status": "suspended"}})
		}},
		{name: "insufficient_funds", env: func(t *testing.T) *scnEnv { return scnAShareWithWallet(t, 500) }, want: []string{"insufficient_funds"},
			script: func(t *testing.T, env *scnEnv) {
				env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
					_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 10_000})
				})
				env.feed(scnBar{At: "2024-03-04 13:00", C: 10})
			}},
		{name: "fx_unavailable", env: func(t *testing.T) *scnEnv {
			return scnForex(t, "EUR", map[string]float64{"EUR": 100_000}, nil)
		}, want: []string{"fx_unavailable"}, script: func(t *testing.T, env *scnEnv) {
			env.feed(scnBar{At: "2024-03-05 20:00", C: 150})
			env.feedWith(scnBar{At: "2024-03-05 21:00", C: 150}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 5_000})
			})
			env.feed(scnBar{At: "2024-03-05 22:00", C: 150})
		}},
		{name: "value_unavailable (ledger)", env: func(t *testing.T) *scnEnv {
			return scnForex(t, "EUR", map[string]float64{"EUR": 100_000}, nil)
		}, want: []string{"value_unavailable"}, script: func(t *testing.T, env *scnEnv) {
			env.feed(scnBar{At: "2024-03-05 20:00", C: 150})
			env.feedWith(scnBar{At: "2024-03-05 21:00", C: 150}, func(s *strat.StratJob) {
				_ = engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "t", Amount: 10_000})
			})
			env.feed(scnBar{At: "2024-03-05 22:00", C: 150})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := tc.env(t)
			tc.script(t, env)
			if got := env.rejectReasons(); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("events: %v, want %v", got, tc.want)
			}
			counts := env.deps.Strategies.RejectCounts()
			if len(counts) != len(tc.want) || counts[tc.want[0]] != 1 {
				t.Fatalf("RejectCounts %v, want one %s", counts, tc.want[0])
			}
		})
	}
}

// The session, day and suspension events of a job arrive in the same order as the bars that cause them.
func TestSessionEventsOnTheBacktestPath(t *testing.T) {
	env := scnAShare(t)
	env.feed(scnBar{At: "2024-03-04 10:00", C: 10})
	env.feed(scnBar{At: "2024-03-04 13:00", C: 10, Values: map[string]any{"status": "suspended"}})
	env.feed(scnBar{At: "2024-03-04 14:00", C: 10})
	env.feed(scnBar{At: "2024-03-05 10:00", C: 10})
	var got []string
	for _, e := range env.events {
		got = append(got, fmt.Sprintf("%s/%d", e.Kind, e.Day))
	}
	want := []string{"day_roll/20240304", "session_open/20240304", "suspend/20240304", "resume/20240304", "session_close/20240304",
		"day_roll/20240305", "session_open/20240305"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	if open := env.events[1]; open.TimeMS != env.ms("2024-03-04 09:30") || open.Warmup {
		t.Fatalf("session open: %+v", open)
	}
	if closeEvt := env.events[4]; closeEvt.TimeMS != env.ms("2024-03-04 15:00") {
		t.Fatalf("session close: %+v", closeEvt)
	}
}

// A corporate action reaches the strategy through the same path the feeder uses, after the ledger restated the
// position (observers run first).
func TestCorporateActionEventReachesTheStrategy(t *testing.T) {
	env := scnAShare(t)
	sid := env.setup.Instruments[0].ID
	env.feed(scnBar{At: "2024-03-06 10:00", C: 11})
	ex := env.ms("2024-03-07 00:00")
	env.deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: sid, TimeMS: ex, Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5})
	last := env.events[len(env.events)-1]
	if last.Kind != strat.EvtCorpAction || last.Corp == nil || last.Corp.Sid != sid || last.TimeMS != ex {
		t.Fatalf("last event %+v", last)
	}
}

// job.Exposure reads the position from the account ledger: today / yesterday / sellable quantities, average
// cost and the open profit in the instrument's currency and in the base currency.
func TestJobExposureFacts(t *testing.T) {
	t.Run("A-share T+1", func(t *testing.T) {
		env := scnAShare(t)
		env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
			if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", Amount: 1000}); err != nil {
				t.Fatal(err.Short())
			}
		})
		env.feedWith(scnBar{At: "2024-03-04 13:00", C: 10}, func(s *strat.StratJob) {
			x, ok := s.Facts().Exposure()
			if !ok {
				t.Fatal("no exposure on a simulated account")
			}
			scnExact(t, "quantity", x.Long.Qty, 1000)
			scnExact(t, "today", x.Long.Today, 1000)
			scnExact(t, "yesterday", x.Long.Yesterday, 0)
			scnExact(t, "sellable on the buy day", x.Long.Sellable, 0)
			scnExact(t, "average cost", x.Long.AvgCost, 10)
			scnExact(t, "net", x.Net(), 1000)
			if x.Currency != "CNY" || x.Base != "CNY" || !x.BaseKnown || x.Short.Qty != 0 {
				t.Fatalf("exposure %+v", x)
			}
		})
		env.feed(scnBar{At: "2024-03-05 10:00", C: 10.5})
		env.feedWith(scnBar{At: "2024-03-05 13:00", C: 10.5}, func(s *strat.StratJob) {
			x, _ := s.Facts().Exposure()
			scnExact(t, "today after the roll", x.Long.Today, 0)
			scnExact(t, "yesterday after the roll", x.Long.Yesterday, 1000)
			scnExact(t, "sellable on T+1", x.Long.Sellable, 1000)
			scnExact(t, "mark", x.Mark, 10.5)
			// (10.50 - 10.00) x 1000
			scnCents(t, "unrealised", x.Long.Unrealized, 500)
			scnCents(t, "unrealised in base", x.Long.UnrealizedBase, 500)
		})
	})
	t.Run("USD stock in a CNY account", func(t *testing.T) {
		env := scnCNYAccountUSStock(t)
		env.feedWith(scnBar{At: "2024-06-03 10:00", C: 100}, func(s *strat.StratJob) {
			if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 7_000}); err != nil {
				t.Fatal(err.Short())
			}
		})
		env.feed(scnBar{At: "2024-06-03 11:00", C: 100})
		env.feedWith(scnBar{At: "2024-06-03 12:00", C: 110}, func(s *strat.StratJob) {
			x, ok := s.Facts().Exposure()
			if !ok {
				t.Fatal("no exposure")
			}
			scnExact(t, "quantity", x.Long.Qty, 10)
			scnExact(t, "average cost", x.Long.AvgCost, 100)
			scnCents(t, "unrealised in USD", x.Long.Unrealized, 100)
			scnCents(t, "unrealised in CNY", x.Long.UnrealizedBase, 700)
			if x.Currency != "USD" || x.Base != "CNY" {
				t.Fatalf("currencies %s/%s", x.Currency, x.Base)
			}
		})
	})
	t.Run("rules view", func(t *testing.T) {
		env := scnAShare(t)
		env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
			r := s.Facts().Rules()
			if !r.Known || r.ShortAllowed || r.Lot != 100 || r.Tick != 0.01 || r.Multiplier != 1 || r.AdjustableLeverage || r.SellLockDays != 1 {
				t.Fatalf("A-share rules %+v", r)
			}
			if day, ok := s.Facts().TradingDay(); !ok || day != 20240304 {
				t.Fatalf("trading day %d %v", day, ok)
			}
			if !s.Facts().IsOpen() {
				t.Fatal("the market is open during the bar")
			}
		})
	})
}
