package trader

import (
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// Listed US equity options on the us_stock profile's option class (market/rule/profile/profiles/us_stock.yml): contract
// multiplier 100, premium quoted per share, commission USD 0.65 per contract (minimum USD 1.00 per order), cash
// settled at expiry at the intrinsic value of the underlying's close. The expiry of the scenario is Friday
// 2024-06-14 16:00 New York.
func scnOptions(t *testing.T, right string, strike float64, delivery string) *scnEnv {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	ny := mustLoc(t, "America/New_York")
	expiry := mustTime(t, ny, "2024-06-14 16:00").UnixMilli()
	opt := &orm.Instrument{Symbol: "AAPL240614" + right, Asset: banexg.AssetStock, Kind: orm.KindOption, Base: "AAPL", Quote: "USD", Settle: "USD",
		Multiplier: 100, Tick: 0.01, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Strike: strike, OptType: map[string]string{"C": "call", "P": "put"}[right],
		Expiry: expiry, Rules: orm.InsRules{QtyStep: 1, Underlying: "AAPL", Delivery: delivery}}
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{
			{Symbol: "AAPL", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "AAPL", Quote: "USD", Settle: "USD",
				Multiplier: 1, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1}},
			opt},
		Calendars: map[string]*calendar.Calendar{"XNYS": cal},
		TZ:        "America/New_York", TF: "1h", Base: "USD", Wallet: map[string]float64{"USD": 100_000},
		Kinds: []string{"spot", "option"},
	})
}

func TestScenarioOptionLongCallCashSettled(t *testing.T) {
	for _, tc := range []struct {
		name         string
		fixing       float64
		cash, profit float64
	}{
		// 2 calls bought at 3.50: premium 2 x 100 x 3.50 = 700.00, commission 2 x 0.65 = 1.30
		{"in the money", 110, 100_000 - 701.30 + 2_000, 2_000 - 701.30},
		{"out of the money", 95, 100_000 - 701.30, -701.30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := scnOptions(t, "C", 100, "cash")
			opt := env.setup.Instruments[1]
			env.feed(scnBar{Sym: 0, At: "2024-06-12 10:00", C: 104})
			env.feed(scnBar{Sym: 1, At: "2024-06-12 10:00", C: 3.5})
			od, err := env.mgr.EnterOrder(opt, "1h", &strat.EnterReq{Tag: "long_call", StratName: scnStrat, Amount: 2})
			if err != nil || od == nil {
				t.Fatalf("enter: od=%v err=%v", od, err)
			}
			env.feed(scnBar{Sym: 1, At: "2024-06-12 11:00", C: 3.5})
			if od.Status != ormo.InOutStatusFullEnter {
				t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
			}
			scnExact(t, "contracts", od.Enter.Filled, 2)
			scnFees(t, "entry fees", od.Ledger().EnterFees, "USD", 1.30, 0, 0, 0, 0)
			avail, _, _ := env.cash("USD")
			scnCents(t, "cash after the premium", avail, 100_000-701.30)
			// marked to market at the last option price: equity = cash + premium value 700
			scnCents(t, "equity", env.Equity(), 100_000-1.30)
			// the underlying closes the expiry day at the fixing; the option expires at 16:00
			env.feed(scnBar{Sym: 0, At: "2024-06-14 15:00", C: tc.fixing})
			env.feed(scnBar{Sym: 1, At: "2024-06-14 15:00", C: 3.5})
			env.feed(scnBar{Sym: 0, At: "2024-06-17 10:00", C: tc.fixing})
			scnExact(t, "position after expiry", env.Ledger().Exposure(2).Long, 0)
			avail, _, _ = env.cash("USD")
			scnCents(t, "cash after expiry", avail, tc.cash)
			scnCents(t, "equity after expiry", env.Equity(), tc.cash)
			// the order's profit is the settlement against the premium, also when the option expires worthless
			scnCents(t, "order profit", od.Profit, tc.profit)
		})
	}
}

// A written option: the margin comes from the profile's option model (premium + max(20% S - OTM, 10% S)); the
// short option is cash settled at expiry and the writer pays the intrinsic value out of the premium.
func TestScenarioOptionShortCall(t *testing.T) {
	env := scnOptions(t, "C", 105, "cash")
	opt := env.setup.Instruments[1]
	env.feed(scnBar{Sym: 0, At: "2024-06-12 10:00", C: 100})
	env.feed(scnBar{Sym: 1, At: "2024-06-12 10:00", C: 2})
	od, err := env.mgr.EnterOrder(opt, "1h", &strat.EnterReq{Tag: "short_call", StratName: scnStrat, Short: true, Amount: 1})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	env.feed(scnBar{Sym: 1, At: "2024-06-12 11:00", C: 2})
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("short call not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	// sold 1 x 100 x 2.00 = 200.00 premium, commission 1.00 (minimum)
	exp := env.Ledger().Exposure(2)
	scnExact(t, "short contracts", exp.Short, 1)
	val, verr := env.Ledger().Value()
	if verr != nil || !val.Available {
		t.Fatalf("value: %+v %v", val, verr)
	}
	// margin per share 2 + max(0.2 x 100 - 5, 0.1 x 100) = 17 -> 100 shares: 1,700.00
	scnCents(t, "initial margin", val.InitMargin.InexactFloat64(), 1_700)
	if len(val.MarginUnknown) != 0 {
		t.Fatalf("margin model reported unknown: %v", val.MarginUnknown)
	}
	// expires in the money at 108: the writer owes (108 - 105) x 100 = 300 out of the 200 premium
	env.feed(scnBar{Sym: 0, At: "2024-06-14 15:00", C: 108})
	env.feed(scnBar{Sym: 0, At: "2024-06-17 10:00", C: 108})
	scnExact(t, "position after expiry", env.Ledger().Exposure(2).Short, 0)
	avail, _, _ := env.cash("USD")
	// the sale also pays the SEC fee (USD 27.80 per million of 200.00, rounded up to the cent: 0.01) and the
	// FINRA TAF on option sales (USD 0.00279 per contract in 2024, rounded up to the cent: 0.01)
	scnCents(t, "cash after expiry", avail, 100_000+200-1.02-300)
}

// Physically delivered options are closed before delivery at the last option price (a typed event, not a
// silent expiry), the default of the ledger.
func TestScenarioOptionPhysicalAutoClose(t *testing.T) {
	env := scnOptions(t, "C", 100, "physical")
	opt := env.setup.Instruments[1]
	env.feed(scnBar{Sym: 0, At: "2024-06-12 10:00", C: 104})
	env.feed(scnBar{Sym: 1, At: "2024-06-12 10:00", C: 3.5})
	od, err := env.mgr.EnterOrder(opt, "1h", &strat.EnterReq{Tag: "long_call", StratName: scnStrat, Amount: 1})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	env.feed(scnBar{Sym: 1, At: "2024-06-12 11:00", C: 3.5})
	env.feed(scnBar{Sym: 1, At: "2024-06-14 15:00", C: 11})
	env.feed(scnBar{Sym: 0, At: "2024-06-14 15:00", C: 110})
	env.feed(scnBar{Sym: 0, At: "2024-06-17 10:00", C: 110})
	scnExact(t, "contracts", env.Ledger().Exposure(2).Long, 0)
	scnExact(t, "no shares delivered", env.Ledger().Exposure(1).Long, 0)
	avail, _, _ := env.cash("USD")
	// bought 350 + 1.00 fee, closed at the last option price 11.00: 1,100
	scnCents(t, "cash", avail, 100_000-351+1_100)
}

func mustLoc(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func mustTime(t *testing.T, loc *time.Location, at string) time.Time {
	t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, loc)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// A US Treasury note on the bond profile (market/rule/profile/profiles/bond.yml): quantity in units of face value, price per
// 100 of face (multiplier 0.01), commission 0.2 basis points of the trade value with a USD 5 minimum, cash
// settlement T+1, the buyer pays the accrued interest on top of the clean price.
//
// The note pays 4% semi-annually on 15 February and 15 August, ACT/ACT, and matures on 2024-08-15. USD 100,000
// face bought on Friday 2024-03-01 at 99.50 settles on Monday 2024-03-04: 18 of the 182 days of the coupon
// period have accrued, 2,000.00 x 18 / 182 = 197.80.
func scnBond(t *testing.T) *scnEnv {
	cal := scnTemplateCalendar(t, "America/New_York", calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60})
	env := newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "UST4-2024", Asset: banexg.AssetBond, Kind: orm.KindSpot, Base: "UST4-2024", Quote: "USD", Settle: "USD",
			Tick: 0.001, Lot: 1, CalendarID: "XNYS", TZ: "America/New_York", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XNYS": cal},
		TZ:        "America/New_York", TF: "1h", Base: "USD", Wallet: map[string]float64{"USD": 200_000},
	})
	ny := mustLoc(t, "America/New_York")
	env.Ledger().SetBondInfo(func(*orm.Instrument) (refdata.BondFacts, bool, error) {
		return refdata.BondFacts{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: mustTime(t, ny, "2023-02-15 00:00").UnixMilli(),
			MaturityMS: mustTime(t, ny, "2024-08-15 00:00").UnixMilli(), DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace,
			QuoteMode: banexg.BondQuoteClean}, true, nil
	})
	return env
}

func TestScenarioBondCarryCouponAndRedemption(t *testing.T) {
	env := scnBond(t)
	bond := env.setup.Instruments[0]
	env.feed(scnBar{At: "2024-03-01 10:00", C: 99.5})
	od, err := env.mgr.EnterOrder(bond, "1h", &strat.EnterReq{Tag: "carry", StratName: scnStrat, Amount: 100_000})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	env.feed(scnBar{At: "2024-03-01 11:00", C: 99.5})
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "face bought", od.Enter.Filled, 100_000)
	// clean 100,000 x 99.5% = 99,500.00 + accrued 197.80 + commission max(1.99, 5.00)
	scnFees(t, "fees", od.Ledger().EnterFees, "USD", 5, 0, 0, 0, 0)
	avail, _, _ := env.cash("USD")
	scnCents(t, "cash after the purchase", avail, 200_000-99_500-197.80-5)

	// mid-life: marked clean at 99.80 on 2024-04-15 (60 days accrued: 659.34), shown separately
	env.feed(scnBar{At: "2024-04-15 10:00", C: 99.8})
	val, verr := env.Ledger().Value()
	if verr != nil || !val.Available {
		t.Fatalf("value: %+v %v", val, verr)
	}
	scnCents(t, "position value is the clean mark", val.PositionValue.InexactFloat64(), 99_800)
	scnCents(t, "unrealised profit is clean", val.Unrealized.InexactFloat64(), 300)
	scnCents(t, "accrued interest", val.Accrued.InexactFloat64(), 659.34)
	scnCents(t, "equity", env.Equity(), 200_000-99_500-197.80-5+99_800+659.34)

	// maturity: the final coupon 2,000.00 and the redemption at par
	env.feed(scnBar{At: "2024-08-16 10:00", C: 100})
	scnExact(t, "position after maturity", env.Ledger().Exposure(1).Long, 0)
	avail, unsettled, _ := env.cash("USD")
	// 200,000 - 99,500 - 197.80 - 5 + 2,000 + 100,000
	scnCents(t, "cash after maturity", avail+unsettled, 202_297.20)
	scnCents(t, "equity after maturity", env.Equity(), 202_297.20)
	// the order's profit: price 500.00 + coupon 2,000.00 - the accrued interest bought 197.80 - commission 5.00
	scnCents(t, "order profit", od.Profit, 2_297.20)
}
