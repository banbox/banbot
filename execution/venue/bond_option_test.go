package venue

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/rule/profile"
)


func utcMS(t testing.TB, at string) int64 {
	t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return v.UnixMilli()
}


// A 4% semi-annual ACT/ACT note (coupon dates 15 January and 15 July) of USD 100,000 face, quoted clean per 100 of
// face, quantity in units of face value.
func treasuryNote(t testing.TB, id string, override *rule.Patch) ledger.Instrument {
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: utcMS(t, "2023-07-15 00:00"), MaturityMS: utcMS(t, "2026-01-15 00:00"),
		DayCount: "ACT/ACT", QtyUnit: ledger.BondQtyFace}
	return bookInstrument(t, id, "bond", rule.Spec{Symbol: id, Scope: "otc", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.001, QtyStep: 1, QtyUnit: "face", Accrued: rule.Yes, Override: override}, 2, func(is *ledger.InstrumentSpec) { is.Bond, is.Calendar = terms, ledgerDay })
}


const ledgerDay = "24x7"


// bondFixture holds a note bought on 2024-03-01 (settling 2024-03-04) and an emitter scheduling its coupons.
func bondFixture(t *testing.T, override *rule.Patch) (*emitterFixture, ledger.Instrument) {
	inst := treasuryNote(t, "UST4-2026", override)
	x := newEmitterFixture(t, "USD", "UTC", inst)
	x.f.deposit("USD", "200000")
	x.e.Track(ledger.SettleInstrument{ID: inst.ID, CalendarID: ledgerDay, Rules: inst.Rules, Bond: inst.Bond})
	x.advance("2024-03-01 00:00")
	return x, inst
}


func (x *emitterFixture) buyBond(inst ledger.Instrument, steps int64, price, settle string) ledger.TradeResult {
	x.t.Helper()
	per, err := inst.Bond.AccruedPerUnit(utcMS(x.t, settle))
	if err != nil {
		x.t.Fatal(err)
	}
	accrued := dnum.NewFromFloat(per).Mul(dnum.NewFromInt(steps)).Round(2)
	res, err := x.f.b.ApplyTrade(ledger.Trade{ID: x.f.id("fill"), OrderID: x.f.id("o"), Instrument: inst.ID, Side: ledger.Buy, Steps: steps, Price: bd(price), Accrued: accrued})
	if err != nil {
		x.t.Fatal(err)
	}
	return res
}


// Accrual to the cent: ACT/ACT, period 2024-01-15..2024-07-15 is 182 days, 49 days elapse to the 2024-03-04
// settlement date, so the accrued interest of USD 100,000 face is 2,000 x 49 / 182 = 538.46.
func TestBondTradeCouponAndRedemptionToTheCent(t *testing.T) {
	x, inst := bondFixture(t, nil)
	if !inst.Bond.Known() || inst.Bond.QtyUnit != ledger.BondQtyFace || !inst.ContractSize.Equal(bd("0.01")) {
		t.Fatalf("bond facts %+v size %s", inst.Bond, inst.ContractSize)
	}
	buy := x.buyBond(inst, 100000, "99.5", "2024-03-04 00:00")
	wantDec(t, "cash paid: clean 99,500 + accrued 538.46 + commission", buy.Cash, "-100043.46")
	p := x.f.b.Position(inst.ID)
	wantDec(t, "clean basis", p.Long.Cost, "99500")
	wantDec(t, "accrued carried in the position", p.Long.Accrued, "538.46")

	// valuation: clean mark 99.8; on 2024-04-15 91 of 182 days elapsed -> accrued 1,000.00
	x.f.b.SetValuationTime(utcMS(t, "2024-04-15 00:00"))
	val, err := x.f.b.Value(ledger.MarkTable{inst.ID: bd("99.8")}, nil)
	if err != nil || !val.Available {
		t.Fatal(val, err)
	}
	wantDec(t, "position value is the clean mark", val.PositionValue, "99800")
	wantDec(t, "unrealised profit is clean", val.Unrealized, "300")
	wantDec(t, "accrued shown separately", val.Accrued, "1000")
	wantDec(t, "equity: cash 99,956.54 + clean 99,800 + accrued 1,000", val.Equity, "200756.54")
	ai, err := x.f.b.AccruedInterest(inst.ID, utcMS(t, "2024-04-15 00:00"))
	if err != nil {
		t.Fatal(err)
	}
	wantDec(t, "AccruedInterest", ai, "1000")

	// the coupons come from the schedule: 2024-07-15, 2025-01-15, 2025-07-15, 2026-01-15, 2,000 each
	x.advance("2024-07-14 23:59")
	cashBefore := x.f.b.Cash("USD").Available
	got := x.advance("2024-07-15 00:00")
	if len(of(got, "Coupon")) != 1 {
		t.Fatalf("first coupon: %q", got)
	}
	wantDec(t, "coupon cash", x.f.b.Cash("USD").Available.Sub(cashBefore), "2000")
	wantDec(t, "income = coupon - accrued bought", x.f.b.Position(inst.ID).Income, "1461.54")
	wantDec(t, "accrued repaid", x.f.b.Position(inst.ID).Long.Accrued, "0")

	got = x.advance("2026-01-16 00:00")
	coupons, redeems := len(of(got, "Coupon")), len(of(got, "Redeem"))
	if coupons != 3 || redeems != 1 {
		t.Fatalf("remaining coupons %d redemptions %d: %q", coupons, redeems, got)
	}
	p = x.f.b.Position(inst.ID)
	if !p.Closed || p.Long.Total() != 0 {
		t.Fatalf("matured position %+v", p)
	}
	wantDec(t, "income: 4 coupons less the accrued bought", p.Income, "7461.54")
	wantDec(t, "realised: pull to par", p.Realized, "500")
	wantDec(t, "fees", p.Fees, "5")
	wantDec(t, "final cash: 200,000 + 7,461.54 + 500 - 5", x.f.b.Cash("USD").Total(), "207956.54")
	if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "late", Instrument: inst.ID, Side: ledger.Buy, Steps: 1, Price: bd("100"), AtMS: utcMS(t, "2026-01-16 00:00")}); err == nil {
		t.Fatal("a matured bond accepts no trade")
	}
}


// Selling before the coupon returns the accrued interest the buyer bought plus the interest earned since.
func TestBondSaleCarriesAccrued(t *testing.T) {
	x, inst := bondFixture(t, nil)
	x.buyBond(inst, 100000, "99.5", "2024-03-04 00:00")
	per, _ := inst.Bond.AccruedPerUnit(utcMS(t, "2024-05-15 00:00")) // 121 of 182 days: 1,329.67
	accrued := dnum.NewFromFloat(per).Mul(dnum.NewFromInt(100000)).Round(2)
	wantDec(t, "accrued at sale", accrued, "1329.67")
	sell, err := x.f.b.ApplyTrade(ledger.Trade{ID: "sell", OrderID: "sell", Instrument: inst.ID, Side: ledger.Sell, Steps: 100000, Price: bd("100.25"), Accrued: accrued})
	if err != nil {
		t.Fatal(err)
	}
	wantDec(t, "clean realised", sell.Realized, "750")
	wantDec(t, "dirty proceeds 100,250 + 1,329.67 less commission 5", sell.Cash, "101574.67")
	p := x.f.b.Position(inst.ID)
	wantDec(t, "interest earned while held", p.Income, "791.21") // 1,329.67 - 538.46
}


// A market whose holder of record is fixed before the pay date: the coupon is declared as a receivable and paid
// on the pay date.
func TestBondCouponRecordDate(t *testing.T) {
	patch, err := profile.ParsePatch([]byte(`{settlement: {coupon_record_days: 7}}`))
	if err != nil {
		t.Fatal(err)
	}
	x, inst := bondFixture(t, patch)
	x.buyBond(inst, 100000, "99.5", "2024-03-04 00:00")
	cash := x.f.b.Cash("USD").Available
	x.advance("2024-07-08 00:00")
	c := x.f.b.Cash("USD")
	wantDec(t, "declared, not paid", c.Receivable, "2000")
	wantDec(t, "cash unchanged", c.Available, cash.String())
	wantDec(t, "income waits for the pay date", x.f.b.Position(inst.ID).Income, "0")
	x.advance("2024-07-15 00:00")
	c = x.f.b.Cash("USD")
	wantDec(t, "paid", c.Available.Sub(cash), "2000")
	wantDec(t, "no receivable left", c.Receivable, "0")
	wantDec(t, "income net of accrued", x.f.b.Position(inst.ID).Income, "1461.54")
	// the pay event of a coupon that declared nothing is absorbed by the emitter
	if _, err := x.f.b.Apply(ledger.BookEvent{ID: "again", Kind: ledger.EventCouponPay, Ref: "coupon:none"}); !errors.Is(err, ledger.ErrNoReceivable) {
		t.Fatalf("payment without a declaration: %v", err)
	}
}


// A bill is a zero-coupon discount instrument counted in bonds: 10 bills of 1,000 face bought at 98.7 per 100
// are redeemed at 100.
func TestBondDiscountBill(t *testing.T) {
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0, Freq: 0, IssueMS: utcMS(t, "2024-01-02 00:00"), MaturityMS: utcMS(t, "2024-07-02 00:00"),
		DayCount: "ACT/360", QtyUnit: ledger.BondQtyBonds}
	inst := bookInstrument(t, "BILL", "bond", rule.Spec{Symbol: "BILL", Scope: "otc", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.001, QtyStep: 1, Multiplier: 10, QtyUnit: "bonds"}, 2, func(is *ledger.InstrumentSpec) { is.Bond, is.Calendar = terms, ledgerDay })
	x := newEmitterFixture(t, "USD", "UTC", inst)
	x.f.deposit("USD", "20000")
	x.e.Track(ledger.SettleInstrument{ID: inst.ID, CalendarID: ledgerDay, Rules: inst.Rules, Bond: inst.Bond})
	x.advance("2024-01-02 00:00")
	acc, err := inst.Bond.AccruedPerUnit(utcMS(t, "2024-03-01 00:00"))
	if err != nil || acc != 0 {
		t.Fatalf("a discount instrument accrues nothing: %v %v", acc, err)
	}
	res, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: "BILL", Side: ledger.Buy, Steps: 10, Price: bd("98.7")})
	if err != nil {
		t.Fatal(err)
	}
	wantDec(t, "cost: 10 bills x 1,000 x 98.7% + commission 5", res.Cash, "-9875")
	if got := x.advance("2024-07-02 00:00"); len(of(got, "Redeem")) != 1 {
		t.Fatalf("redemption: %q", got)
	}
	p := x.f.b.Position("BILL")
	wantDec(t, "realised: discount earned", p.Realized, "130")
	wantDec(t, "cash", x.f.b.Cash("USD").Total(), "20125") // 20,000 - 9,870 - 5 + 10,000
}


// Bond terms and conventions that are unknown are reported, not assumed; terms must be valid.
func TestBondTermsValidationAndUnknownUnit(t *testing.T) {
	ok := ledger.BondTerms{Face: 1000, Coupon: 0.05, Freq: 2, IssueMS: utcMS(t, "2020-01-15 00:00"), MaturityMS: utcMS(t, "2030-01-15 00:00"), DayCount: "30/360"}
	if err := ok.Validate(); err != nil || ok.Known() {
		t.Fatalf("a bond without a documented unit is valid but not known: %v", err)
	}
	for name, mod := range map[string]func(*ledger.BondTerms){
		"no face":      func(b *ledger.BondTerms) { b.Face = 0 },
		"inverted":     func(b *ledger.BondTerms) { b.MaturityMS = b.IssueMS },
		"day count":    func(b *ledger.BondTerms) { b.DayCount = "BOGUS" },
		"qty unit":     func(b *ledger.BondTerms) { b.QtyUnit = "lots" },
		"zone":         func(b *ledger.BondTerms) { b.Zone = "Nowhere/Land" },
		"bad coupon":   func(b *ledger.BondTerms) { b.Coupon = -1 },
		"bad schedule": func(b *ledger.BondTerms) { b.Freq = 5 },
	} {
		b := ok
		mod(&b)
		if b.Validate() == nil {
			t.Errorf("%s: invalid terms accepted", name)
		}
	}
	// 30/360: accrued of 100 face from 2020-01-15 to 2024-03-04 within the 2024-01-15..07-15 period is 49 days
	// of 30/360 = 1 month 19 days = 49: 5 x 49/360
	per, err := ok.AccruedPerUnit(utcMS(t, "2024-03-04 00:00"))
	if err != nil {
		t.Fatal(err)
	}
	if want := 0.05 * 49 / 360; per < want-1e-12 || per > want+1e-12 {
		t.Fatalf("30/360 accrued per unit of face %v, want %v", per, want)
	}
}


func optionFixture(t *testing.T, right string, strike string, mod func(*ledger.EuropeanOption), override *rule.Patch) (*emitterFixture, ledger.Instrument, ledger.Instrument) {
	t.Helper()
	under := bookInstrument(t, "AAPL", "us_stock", rule.Spec{Symbol: "AAPL", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.01, QtyStep: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = ledgerDay })
	opt := &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: right, Strike: bd(strike), ExpiryMS: utcMS(t, "2024-03-15 20:00"), Exercise: ledger.ExerciseEuropean, Delivery: ledger.DeliveryCash}
	if mod != nil {
		mod(opt)
	}
	option := bookInstrument(t, "AAPL-"+right, "us_stock", rule.Spec{Symbol: "AAPL-" + right, Scope: "XNAS", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
		Multiplier: 100, Tick: 0.01, QtyStep: 1, Delivery: opt.Delivery, Exercise: opt.Exercise, Override: override},
		2, func(is *ledger.InstrumentSpec) { is.Option, is.Calendar, is.ExpiryMS = opt, ledgerDay, opt.ExpiryMS })
	x := newEmitterFixture(t, "USD", "UTC", under, option)
	x.f.deposit("USD", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "AAPL", CalendarID: ledgerDay, Rules: under.Rules})
	x.e.Track(ledger.SettleInstrument{ID: option.ID, CalendarID: ledgerDay, Rules: option.Rules, ExpiryMS: option.ExpiryMS, Option: option.Option})
	x.advance("2024-03-01 00:00")
	return x, under, option
}


func (x *emitterFixture) Observe(id string, at string, close float64) {
	x.e.ObserveBar(id, utcMS(x.t, at), map[string]any{"close": close})
}


// Long call: the premium is paid in full (no margin), marked to market, and cash-settled at expiry at the
// intrinsic value of the underlying's price - in the money and out of the money.
func TestOptionLongCallLifecycleCashSettled(t *testing.T) {
	for _, tc := range []struct {
		name, fixing, cash, realized string
		payoff                       bool
	}{{"in the money", "110", "101298.7", "1300", true}, {"out of the money", "95", "99298.7", "-700", false}} {
		t.Run(tc.name, func(t *testing.T) {
			x, _, option := optionFixture(t, "call", "100", nil, nil)
			buy, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 2, Price: bd("3.5")})
			if err != nil {
				t.Fatal(err)
			}
			wantDec(t, "premium 2 x 100 x 3.5 + commission 2 x 0.65", buy.Cash, "-701.3")
			val, err := x.f.b.Value(ledger.MarkTable{option.ID: bd("5"), "AAPL": bd("108")}, nil)
			if err != nil || !val.Available {
				t.Fatal(val, err)
			}
			wantDec(t, "marked premium", val.PositionValue, "1000")
			wantDec(t, "unrealised", val.Unrealized, "300")
			wantDec(t, "no margin for a long option beyond the premium", val.InitMargin, "1000")
			wantDec(t, "equity: cash 99,298.7 + premium 1,000", val.Equity, "100298.7")
			if len(val.MarginUnknown) != 0 {
				t.Fatal("a long option has a margin")
			}
			x.Observe("AAPL", "2024-03-15 20:00", mustFloat(tc.fixing))
			x.advance("2024-03-15 19:59")
			if x.f.b.Position(option.ID).Closed {
				t.Fatal("not expired yet")
			}
			x.advance("2024-03-15 20:00")
			p := x.f.b.Position(option.ID)
			if !p.Closed || p.Long.Total() != 0 {
				t.Fatalf("expired position %+v", p)
			}
			wantDec(t, "realised", p.Realized, tc.realized)
			wantDec(t, "cash", x.f.b.Cash("USD").Total(), tc.cash)
		})
	}
}


func mustFloat(s string) float64 {
	v, _ := bd(s).Float64()
	return v
}


// Short option: the margin comes from the rule set's model (premium + max(20% S - OTM, 10% S)) and the
// underlying's price; without a model or without the price the order is refused, never margined at zero.
func TestOptionShortMarginAndAdmission(t *testing.T) {
	x, _, option := optionFixture(t, "call", "105", nil, nil)
	b := x.f.b
	// no underlying price: refused
	_, err := b.CheckOrder(ledger.OrderRequest{Instrument: option.ID, Side: ledger.Sell, Qty: 1, Price: 2, CheckFunds: true})
	wantReject(t, err, ledger.RejectUnderlyingUnavailable)
	// S=100, K=105 (OTM 5): 2 + max(20 - 5, 10) = 17 per unit, 100 units = 1,700; premium 200 offsets it
	plan, err := b.CheckOrder(ledger.OrderRequest{Instrument: option.ID, Side: ledger.Sell, Qty: 1, Price: 2, UnderlyingPrice: 100, CheckFunds: true})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Need.LessThan(bd("1500")) || plan.Need.GreaterThan(bd("1502")) {
		t.Fatalf("need %s: margin 1,700 less premium 200 plus the fee", plan.Need)
	}
	if _, err := b.ApplyTrade(ledger.Trade{ID: "s", Instrument: option.ID, Side: ledger.Sell, Steps: 1, Price: bd("2")}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Value(ledger.MarkTable{option.ID: bd("2")}, nil); err != nil {
		t.Fatal(err)
	}
	val, _ := b.Value(ledger.MarkTable{option.ID: bd("2")}, nil)
	if val.Available || len(val.MissingMarks) != 1 || val.MissingMarks[0] != "AAPL" {
		t.Fatalf("a short option needs the underlying's price: %+v", val)
	}
	val, err = b.Value(ledger.MarkTable{option.ID: bd("2"), "AAPL": bd("100")}, nil)
	if err != nil || !val.Available {
		t.Fatal(val, err)
	}
	wantDec(t, "initial margin", val.InitMargin, "1700")
	wantDec(t, "maintenance margin", val.MaintMargin, "1700")
	wantDec(t, "short premium is a liability", val.PositionValue, "-200")
	wantDec(t, "unrealised", val.Unrealized, "0")

	// a profile without the model: typed refusal, no silent zero
	noModel := bookInstrument(t, "CN-C", "cn_stock", rule.Spec{Symbol: "CN-C", Scope: "XSHG", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
		Multiplier: 10000, Tick: 0.0001, QtyStep: 1, ShortSell: rule.Yes,
		Override: mustPatch(t, `{sizing: {lot: 1, odd_lot: any}}`)}, 4, func(is *ledger.InstrumentSpec) {
		is.Calendar = ledgerDay
		is.Option = &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: "call", Strike: bd("5"), ExpiryMS: utcMS(t, "2024-03-15 20:00")}
	})
	if err := b.Register(noModel); err != nil {
		t.Fatal(err)
	}
	_, err = b.CheckOrder(ledger.OrderRequest{Instrument: noModel.ID, Side: ledger.Sell, Qty: 1, Price: 0.2, UnderlyingPrice: 4.8})
	wantReject(t, err, ledger.RejectNoMarginModel)
	// buying it is fine: the premium is the whole requirement
	if _, err := b.CheckOrder(ledger.OrderRequest{Instrument: noModel.ID, Side: ledger.Buy, Qty: 1, Price: 0.2}); err != nil {
		t.Fatal(err)
	}
	// a venue-reported short position without any model is reported on the value
	if _, err := b.ApplyTrade(ledger.Trade{ID: "venue", Instrument: noModel.ID, Side: ledger.Sell, Steps: 1, Price: bd("0.2"), Venue: true}); err != nil {
		t.Fatal(err)
	}
	val, err = b.Value(ledger.MarkTable{option.ID: bd("2"), "AAPL": bd("100"), noModel.ID: bd("0.2")}, nil)
	if err != nil || len(val.MarginUnknown) != 1 || val.MarginUnknown[0] != noModel.ID {
		t.Fatalf("unknown margin must be reported: %+v %v %+v", val.MarginUnknown, err, val)
	}
}


// A short call is cash-settled at expiry: the writer pays the intrinsic value out of the premium received.
func TestOptionShortCallExpiry(t *testing.T) {
	x, _, option := optionFixture(t, "call", "100", nil, nil)
	if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "s", Instrument: option.ID, Side: ledger.Sell, Steps: 1, Price: bd("4")}); err != nil {
		t.Fatal(err)
	}
	x.Observe("AAPL", "2024-03-15 20:00", 103)
	x.advance("2024-03-15 20:00")
	p := x.f.b.Position(option.ID)
	wantDec(t, "realised: premium 400 less payoff 300", p.Realized, "100")
	if !p.Closed {
		t.Fatal("expired")
	}
}


// Physically delivered options: by default the position is closed before delivery at the last price with its own
// event; a rule set can ask for exercise into the underlying, and an exercise the account cannot carry out falls
// back to the close.
func TestOptionPhysicalAutoCloseAndExercise(t *testing.T) {
	physical := func(o *ledger.EuropeanOption) { o.Delivery = ledger.DeliveryPhysical }
	t.Run("auto close", func(t *testing.T) {
		x, _, option := optionFixture(t, "call", "100", physical, nil)
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
			t.Fatal(err)
		}
		x.Observe(option.ID, "2024-03-15 19:00", 10.5)
		x.Observe("AAPL", "2024-03-15 19:00", 110)
		got := x.advance("2024-03-15 20:00")
		if len(of(got, "ExpiryClose")) != 1 || len(of(got, "Expiry")) != 0 {
			t.Fatalf("events %q", got)
		}
		p := x.f.b.Position(option.ID)
		wantDec(t, "closed at the last premium 10.5: 1,050 - 300", p.Realized, "750")
		if !p.Closed || x.f.b.Position("AAPL").Long.Total() != 0 {
			t.Fatal("closed, no delivery")
		}
		found := false
		for _, e := range x.f.b.Journal() {
			found = found || e.Kind == string(ledger.EventExpiryClose) && e.Note == "closed before physical delivery"
		}
		if !found {
			t.Fatal("the close is journaled with its own event")
		}
	})
	exercise, err := profile.ParsePatch([]byte(`{settlement: {exercise_policy: exercise}}`))
	if err != nil {
		t.Fatal(err)
	}
	t.Run("exercise call into the underlying", func(t *testing.T) {
		x, _, option := optionFixture(t, "call", "100", physical, exercise)
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
			t.Fatal(err)
		}
		cash := x.f.b.Cash("USD").Total()
		x.Observe("AAPL", "2024-03-15 19:00", 110)
		got := x.advance("2024-03-15 20:00")
		if len(of(got, "Exercise")) != 1 {
			t.Fatalf("events %q", got)
		}
		wantDec(t, "pays the strike for 100 shares", x.f.b.Cash("USD").Total().Sub(cash), "-10000")
		u := x.f.b.Position("AAPL")
		wantDec(t, "shares", dnum.NewFromInt(u.Long.Total()), "100")
		wantDec(t, "booked at the fixing", u.Long.Cost, "11000")
		wantDec(t, "option leg: intrinsic 1,000 - premium 300", x.f.b.Position(option.ID).Realized, "700")
		val, _ := x.f.b.Value(ledger.MarkTable{"AAPL": bd("110")}, nil)
		wantDec(t, "equity: 100,000 + intrinsic 1,000 - premium 300 - fee 1", val.Equity, "100699")
	})
	t.Run("assigned short put buys the underlying", func(t *testing.T) {
		x, _, option := optionFixture(t, "put", "100", physical, exercise)
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "s", Instrument: option.ID, Side: ledger.Sell, Steps: 1, Price: bd("2")}); err != nil {
			t.Fatal(err)
		}
		x.Observe("AAPL", "2024-03-15 19:00", 90)
		x.advance("2024-03-15 20:00")
		u := x.f.b.Position("AAPL")
		if u.Long.Total() != 100 {
			t.Fatalf("assigned shares %d", u.Long.Total())
		}
		wantDec(t, "option leg: premium 200 - intrinsic 1,000", x.f.b.Position(option.ID).Realized, "-800")
		wantDec(t, "cash: 100,000 + premium 200 - fees 1.02 (incl. FINRA TAF 0.01 on the sale) - strike 10,000", x.f.b.Cash("USD").Total(), "90198.98")
	})
	t.Run("long put delivers the held shares", func(t *testing.T) {
		x, under, option := optionFixture(t, "put", "100", physical, exercise)
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "u", Instrument: under.ID, Side: ledger.Buy, Steps: 100, Price: bd("98")}); err != nil {
			t.Fatal(err)
		}
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
			t.Fatal(err)
		}
		x.Observe("AAPL", "2024-03-15 19:00", 90)
		x.advance("2024-03-15 20:00")
		u := x.f.b.Position("AAPL")
		if u.Long.Total() != 0 {
			t.Fatalf("shares delivered: %d left", u.Long.Total())
		}
		wantDec(t, "stock leg realised at the fixing: (90-98) x 100", u.Realized, "-800")
		wantDec(t, "option leg: intrinsic 1,000 - premium 300", x.f.b.Position(option.ID).Realized, "700")
	})
	t.Run("exercise impossible without the underlying falls back to the close", func(t *testing.T) {
		x, _, option := optionFixture(t, "call", "100", physical, exercise)
		under := x.f.b.Insts["AAPL"]
		under.Valuation = ledger.ValuationLinearPerpetual // the underlying is not a fully paid instrument
		under.CashSettled, under.Spot, under.ShortDefault = false, false, true
		if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
			t.Fatal(err)
		}
		x.Observe("AAPL", "2024-03-15 19:00", 110)
		got := x.advance("2024-03-15 20:00")
		if len(of(got, "ExpiryClose")) != 1 || len(x.skips) != 1 {
			t.Fatalf("events %q skips %q", got, x.skips)
		}
		wantDec(t, "closed at the intrinsic value 10: 1,000 - 300", x.f.b.Position(option.ID).Realized, "700")
	})
}


// Early exercise of an American option by the holder; a European option refuses it.
func TestOptionEarlyExercise(t *testing.T) {
	american := func(o *ledger.EuropeanOption) { o.Exercise, o.Delivery = ledger.ExerciseAmerican, ledger.DeliveryPhysical }
	x, _, option := optionFixture(t, "call", "100", american, nil)
	if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 3, Price: bd("3")}); err != nil {
		t.Fatal(err)
	}
	at := utcMS(t, "2024-03-05 15:00")
	if _, err := x.f.b.Apply(ledger.BookEvent{ID: "x0", Kind: ledger.EventExercise, Instrument: option.ID, Price: bd("99"), Steps: 1, AtMS: at}); !errors.Is(err, ledger.ErrExerciseNotPossible) {
		t.Fatalf("out of the money: %v", err)
	}
	if _, err := x.f.b.Apply(ledger.BookEvent{ID: "x1", Kind: ledger.EventExercise, Instrument: option.ID, Price: bd("108"), Steps: 2, AtMS: at}); err != nil {
		t.Fatal(err)
	}
	p := x.f.b.Position(option.ID)
	if p.Long.Total() != 1 || p.Closed {
		t.Fatalf("one contract left and still tradable: %+v", p)
	}
	wantDec(t, "cost left", p.Long.Cost, "300")
	wantDec(t, "realised on 2 contracts: 1,600 - 600", p.Realized, "1000")
	wantDec(t, "shares", dnum.NewFromInt(x.f.b.Position("AAPL").Long.Total()), "200")
	wantDec(t, "cash: 100,000 - premium 900 - fees 1.95 - strike 20,000", x.f.b.Cash("USD").Total(), "79098.05")

	europe, _, eoption := optionFixture(t, "call", "100", nil, nil)
	if _, err := europe.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: eoption.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
		t.Fatal(err)
	}
	if _, err := europe.f.b.Apply(ledger.BookEvent{ID: "x", Kind: ledger.EventExercise, Instrument: eoption.ID, Price: bd("108"), AtMS: at}); !errors.Is(err, ledger.ErrExerciseNotPossible) {
		t.Fatalf("European early exercise: %v", err)
	}
}


// A physically delivered option expiry that was not routed (a direct Expiry event) is a typed unsupported error,
// as is an inverse option, and an option without its underlying.
func TestOptionTypedUnsupported(t *testing.T) {
	physical := func(o *ledger.EuropeanOption) { o.Delivery = ledger.DeliveryPhysical }
	x, _, option := optionFixture(t, "call", "100", physical, nil)
	if _, err := x.f.b.ApplyTrade(ledger.Trade{ID: "b", Instrument: option.ID, Side: ledger.Buy, Steps: 1, Price: bd("3")}); err != nil {
		t.Fatal(err)
	}
	_, err := x.f.b.Apply(ledger.BookEvent{ID: "e", Kind: ledger.EventExpiry, Instrument: option.ID, Price: bd("110"), AtMS: utcMS(t, "2024-03-15 20:00")})
	var u *ledger.UnsupportedError
	if !errors.As(err, &u) || !errors.Is(err, ledger.ErrUnsupported) {
		t.Fatalf("physical expiry: %v", err)
	}
	rs, err := bookResolver.Resolve("crypto", &rule.Spec{Symbol: "BTC-C", Scope: "deribit", Kind: rule.KindOption, Quote: "USD", Settle: "BTC", Inverse: true,
		Multiplier: 1, Tick: 0.0005, QtyStep: 0.1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "BTC-C", Rules: rs, MoneyScale: 8, Option: &ledger.EuropeanOption{UnderlyingID: "BTC", Right: "call", Strike: bd("1"), ExpiryMS: 5}}); !errors.Is(err, ledger.ErrUnsupported) {
		t.Fatalf("inverse option: %v", err)
	}
}


// The descriptor with its bond terms and option payoff survives JSON (the stored form of lots and plans) and
// changes the version hash when a term changes.
func TestInstrumentFactsRoundTrip(t *testing.T) {
	note := treasuryNote(t, "N1", nil)
	body, err := json.Marshal(note)
	if err != nil {
		t.Fatal(err)
	}
	var back ledger.Instrument
	if err := json.Unmarshal(body, &back); err != nil {
		t.Fatal(err)
	}
	if back.Bond == nil || *back.Bond != *note.Bond || back.Version != note.Version {
		t.Fatalf("bond round trip: %+v", back.Bond)
	}
	other := treasuryNote(t, "N1", nil)
	other.Bond.Coupon = 0.05
	changed := bookInstrument(t, "N1", "bond", rule.Spec{Symbol: "N1", Scope: "otc", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.001, QtyStep: 1, QtyUnit: "face", Accrued: rule.Yes}, 2, func(is *ledger.InstrumentSpec) { is.Bond, is.Calendar = other.Bond, ledgerDay })
	if changed.Version == note.Version {
		t.Fatal("bond terms are part of the descriptor version")
	}
	_, _, option := optionFixture(t, "put", "100", func(o *ledger.EuropeanOption) { o.Exercise = ledger.ExerciseAmerican }, nil)
	body, _ = json.Marshal(option)
	var ob ledger.Instrument
	if err := json.Unmarshal(body, &ob); err != nil {
		t.Fatal(err)
	}
	if ob.Option == nil || ob.Option.Exercise != ledger.ExerciseAmerican || ob.Option.Delivery != ledger.DeliveryCash || !ob.Option.Strike.Equal(bd("100")) {
		t.Fatalf("option round trip: %+v", ob.Option)
	}
	if option.Option.StressBounded() {
		t.Fatal("a venue-derived option declares no stress bound")
	}
	if err := option.Validate(); err != nil {
		t.Fatalf("a venue-derived option is valid on the account store without a stress bound: %v", err)
	}
	// a written option without a stress bound reserves the strike notional (never the premium or zero)
	if got := option.Collateral(-2, bd("3"), bd("1")); !got.Equal(option.Notional(2, bd("100"))) {
		t.Fatalf("short collateral without a stress bound: %s", got)
	}
}


// The Book state of a coupon receivable and carried accrued interest survives a snapshot and restore.
func TestBondStateSnapshotRoundTrip(t *testing.T) {
	patch, _ := profile.ParsePatch([]byte(`{settlement: {coupon_record_days: 7}}`))
	x, inst := bondFixture(t, patch)
	x.buyBond(inst, 100000, "99.5", "2024-03-04 00:00")
	x.advance("2024-07-08 00:00") // declared, not yet paid
	snap := x.f.b.Snapshot()
	restored, err := ledger.RestoreBook(snap, ledger.BookOptions{Base: "USD"}, inst)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Apply(ledger.BookEvent{ID: "pay", Kind: ledger.EventCouponPay, Ref: "coupon:" + inst.ID + ":" + itoa(utcMS(t, "2024-07-15 00:00")), AtMS: utcMS(t, "2024-07-15 00:00")}); err != nil {
		t.Fatal(err)
	}
	wantDec(t, "income net of the accrued bought, after restore", restored.Position(inst.ID).Income, "1461.54")
}


func itoa(v int64) string { return dnum.NewFromInt(v).String() }


// of filters the events of one kind out of advance's "Kind@time" lines.
func of(lines []string, kind string) []string {
	var out []string
	for _, s := range lines {
		if len(s) > len(kind) && s[:len(kind)] == kind && s[len(kind)] == '@' {
			out = append(out, s)
		}
	}
	return out
}


func mustPatch(t testing.TB, doc string) *rule.Patch {
	t.Helper()
	p, err := profile.ParsePatch([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return p
}
