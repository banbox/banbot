package venue

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rule"
	"github.com/banbox/banbot/rule/profile"
)


func bd(s string) dnum.Dec { return dnum.RequireFromString(s) }


var bookResolver = func() *rule.Resolver {
	r, err := profile.NewResolver()
	if err != nil {
		panic(err)
	}
	return r
}()


func bookInstrument(t testing.TB, id, profile string, spec rule.Spec, scale int32, mod func(*ledger.InstrumentSpec)) ledger.Instrument {
	t.Helper()
	rs, err := bookResolver.Resolve(profile, &spec)
	if err != nil {
		t.Fatal(err)
	}
	is := ledger.InstrumentSpec{ID: id, Rules: rs, MoneyScale: scale, Calendar: profile}
	if mod != nil {
		mod(&is)
	}
	inst, err := ledger.NewInstrument(is)
	if err != nil {
		t.Fatal(err)
	}
	return inst
}


type bookFixture struct {
	t *testing.T
	b *ledger.Book
	n int
}


func newBookFixture(t *testing.T, base string, instruments ...ledger.Instrument) *bookFixture {
	t.Helper()
	b, err := ledger.NewBook(ledger.BookOptions{Base: base, KeepJournal: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Register(instruments...); err != nil {
		t.Fatal(err)
	}
	return &bookFixture{t: t, b: b}
}


func (f *bookFixture) id(prefix string) string {
	f.n++
	return prefix + "-" + dnum.NewFromInt(int64(f.n)).String()
}


func (f *bookFixture) event(ev ledger.BookEvent) ledger.EventResult {
	f.t.Helper()
	if ev.ID == "" {
		ev.ID = f.id(string(ev.Kind))
	}
	res, err := f.b.Apply(ev)
	if err != nil || !res.Applied {
		f.t.Fatalf("%s: applied=%v err=%v", ev.Kind, res.Applied, err)
	}
	return res
}


func (f *bookFixture) deposit(currency, amount string) {
	f.t.Helper()
	f.event(ledger.BookEvent{Kind: ledger.EventDeposit, Currency: currency, Amount: bd(amount)})
}


func (f *bookFixture) roll(calendar string, day int32) {
	f.t.Helper()
	f.event(ledger.BookEvent{Kind: ledger.EventRollDay, Calendar: calendar, TradingDay: day})
}


// fill books a trade given quantity in instrument units.
func (f *bookFixture) fill(order, instrument string, side ledger.OrderSide, offset rule.Offset, qty, price string) ledger.TradeResult {
	f.t.Helper()
	inst, _ := f.b.Instrument(instrument)
	steps := bd(qty).Div(inst.QuantityStep).IntPart()
	res, err := f.b.ApplyTrade(ledger.Trade{ID: f.id("fill"), OrderID: order, Instrument: instrument, Side: side, Offset: offset, Steps: steps, Price: bd(price)})
	if err != nil || !res.Applied {
		f.t.Fatalf("fill %s %s %s@%s: applied=%v err=%v", instrument, side, qty, price, res.Applied, err)
	}
	return res
}


func wantDec(t *testing.T, name string, got dnum.Dec, want string) {
	t.Helper()
	if !got.Equal(bd(want)) {
		t.Fatalf("%s = %s, want %s", name, got, want)
	}
}


func wantFee(t *testing.T, name string, got ledger.FeeBreakdown, total, commission, tax, transfer, exchange, other string) {
	t.Helper()
	wantDec(t, name+" total", got.Total, total)
	wantDec(t, name+" commission", got.Commission, commission)
	wantDec(t, name+" tax", got.Tax, tax)
	wantDec(t, name+" transfer", got.Transfer, transfer)
	wantDec(t, name+" exchange", got.Exchange, exchange)
	wantDec(t, name+" other", got.Other, other)
}


func wantReject(t *testing.T, err error, code string) {
	t.Helper()
	var rej *ledger.OrderRejection
	if !errors.As(err, &rej) || rej.Code != code {
		t.Fatalf("rejection = %v, want code %s", err, code)
	}
}


func aShare(t testing.TB) ledger.Instrument {
	return bookInstrument(t, "600519.SH", "cn_stock", rule.Spec{Symbol: "600519.SH", Scope: "XSHG", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY"}, 2, nil)
}


// A-share: 100-share lots, T+1 sell lock, minimum commission once per order, stamp duty on sells, T+1 cash,
// dividend and bonus split on the ex-date, odd lot only when selling everything.
func TestBookAShareLifecycle(t *testing.T) {
	inst := aShare(t)
	if inst.Valuation != ledger.ValuationSpot || inst.SettlementCurrency != "CNY" || !inst.QuantityStep.Equal(bd("1")) || !inst.PriceTick.Equal(bd("0.01")) {
		t.Fatalf("derived instrument %+v", inst)
	}
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "1000000")
	f.roll("cn_stock", 20240102)

	// lot rounding and rejections come from the rule set
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 1050, Price: 10.004, CheckFunds: true}); err != nil || plan.Steps != 1000 || !plan.Price.Equal(bd("10")) || plan.Legs[0].Send != rule.OffsetNone {
		t.Fatalf("buy plan %+v %v", plan, err)
	}
	_, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 50, Price: 10})
	wantReject(t, err, "below_lot")
	_, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Qty: 100, Price: 10})
	wantReject(t, err, "no_short")
	_, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 100, Price: 10, Status: rule.StatusSuspended})
	wantReject(t, err, "suspended")
	_, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 1000000, Price: 10, CheckFunds: true})
	wantReject(t, err, ledger.RejectInsufficientFunds)

	// one order, two partial fills: the 5 yuan minimum commission is charged once
	r1 := f.fill("buy-1", inst.ID, ledger.Buy, rule.OffsetNone, "300", "10")
	wantFee(t, "fill 1", r1.Fee, "5.03", "5", "0", "0.03", "0", "0")
	r2 := f.fill("buy-1", inst.ID, ledger.Buy, rule.OffsetNone, "700", "10")
	wantFee(t, "fill 2", r2.Fee, "0.07", "0", "0", "0.07", "0", "0")
	order, _ := f.b.Order("buy-1")
	wantFee(t, "order", order.Fees, "5.10", "5", "0", "0.10", "0", "0")
	wantDec(t, "cash after buy", f.b.Cash("CNY").Available, "989994.90")
	p := f.b.Position(inst.ID)
	if p.Long.Today != 1000 || p.Long.Yesterday != 0 || p.Long.Locked() != 1000 || p.Long.Sellable() != 0 {
		t.Fatalf("position after buy %+v", p.Long)
	}

	// T+1: nothing is sellable on the day of purchase
	_, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 100, Price: 10})
	wantReject(t, err, "not_sellable")
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "locked-sell", Instrument: inst.ID, Side: ledger.Sell, Steps: 100, Price: bd("10")}); !errors.Is(err, ledger.ErrNotSellable) {
		t.Fatalf("locked sell: %v", err)
	}
	wantDec(t, "cash untouched by refused fill", f.b.Cash("CNY").Available, "989994.90")

	f.roll("cn_stock", 20240103)
	if p = f.b.Position(inst.ID); p.Long.Today != 0 || p.Long.Yesterday != 1000 || p.Long.Sellable() != 1000 {
		t.Fatalf("position after roll %+v", p.Long)
	}

	// ex-date: cash dividend becomes a receivable, the 10-for-0.5 bonus restates quantity at the same basis
	f.event(ledger.BookEvent{ID: "div-2024", Kind: ledger.EventDividend, Instrument: inst.ID, PerUnit: bd("0.5")})
	wantDec(t, "receivable", f.b.Cash("CNY").Receivable, "500")
	wantDec(t, "cash before pay date", f.b.Cash("CNY").Available, "989994.90")
	f.event(ledger.BookEvent{Kind: ledger.EventSplit, Instrument: inst.ID, Ratio: bd("1.05"), Price: bd("10")})
	if p = f.b.Position(inst.ID); p.Long.Yesterday != 1050 || !p.Long.Cost.Equal(bd("10000")) {
		t.Fatalf("position after bonus %+v", p.Long)
	}

	// 100-share lots; an odd lot can only leave with the whole position
	_, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 30, Price: 11})
	wantReject(t, err, "below_lot")
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 560, Price: 11}); err != nil || plan.Steps != 500 {
		t.Fatalf("lot sell plan %+v %v", plan, err)
	}
	s1 := f.fill("sell-1", inst.ID, ledger.Sell, rule.OffsetNone, "500", "11")
	wantFee(t, "sell 1", s1.Fee, "7.81", "5", "2.75", "0.06", "0", "0")
	wantDec(t, "sell 1 realized", s1.Realized, "738.10")
	wantDec(t, "sell 1 unsettled", s1.Unsettled, "5492.19")
	cash := f.b.Cash("CNY")
	wantDec(t, "available", cash.Available, "989994.90")
	wantDec(t, "unsettled", cash.UnsettledTotal(), "5492.19")
	wantDec(t, "buying power", cash.BuyingPower(true), "995487.09")
	wantDec(t, "withdrawable", cash.Withdrawable(), "989994.90")
	if _, err := f.b.Apply(ledger.BookEvent{ID: "wd", Kind: ledger.EventWithdraw, Currency: "CNY", Amount: bd("990000")}); !errors.Is(err, ledger.ErrInsufficientCash) {
		t.Fatalf("withdrawal of unsettled proceeds: %v", err)
	}
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 550, Price: 11}); err != nil || plan.Steps != 550 {
		t.Fatalf("odd-lot close-all plan %+v %v", plan, err)
	}
	s2 := f.fill("sell-2", inst.ID, ledger.Sell, rule.OffsetNone, "550", "11")
	wantFee(t, "sell 2", s2.Fee, "8.09", "5", "3.03", "0.06", "0", "0")
	wantDec(t, "sell 2 realized", s2.Realized, "811.90")

	f.roll("cn_stock", 20240104)
	wantDec(t, "settled", f.b.Cash("CNY").Available, "1001529.00")
	f.event(ledger.BookEvent{Kind: ledger.EventDividendPay, Ref: "div-2024"})
	cash = f.b.Cash("CNY")
	wantDec(t, "final cash", cash.Available, "1002029.00")
	wantDec(t, "final receivable", cash.Receivable, "0")
	p = f.b.Position(inst.ID)
	wantDec(t, "realized", p.Realized, "1550.00")
	wantDec(t, "fees", p.Fees, "21.00")
	wantDec(t, "income", p.Income, "500")
	if p.Net() != 0 {
		t.Fatalf("position left %+v", p)
	}
	v, err := f.b.Value(nil, nil)
	if err != nil || !v.Available || !v.Equity.Equal(bd("1002029")) {
		t.Fatalf("value %+v %v", v, err)
	}
	if due, err := v.LiquidationDue(); err != nil || due {
		t.Fatalf("cash account liquidation %v %v", due, err)
	}
}


// Hong Kong: board lot from the venue, tiered tick, stamp duty rounded up to the dollar, T+2 cash.
func TestBookHongKongBoardLotAndTick(t *testing.T) {
	inst := bookInstrument(t, "0700.HK", "hk_stock", rule.Spec{Symbol: "0700.HK", Scope: "XHKG", Asset: "stock", Kind: rule.KindSpot, Quote: "HKD", Lot: 100}, 2, nil)
	if !inst.PriceTick.Equal(bd("0.001")) {
		t.Fatalf("ledger tick is the finest band, got %s", inst.PriceTick)
	}
	f := newBookFixture(t, "HKD", inst)
	f.deposit("HKD", "100000")
	f.roll("hk_stock", 20240102)
	plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 250, Price: 320.3})
	if err != nil || plan.Steps != 200 || !plan.Price.Equal(bd("320.2")) {
		t.Fatalf("plan %+v %v", plan, err)
	}
	buy := f.fill("b", inst.ID, ledger.Buy, rule.OffsetNone, "200", "320.2")
	wantFee(t, "buy", buy.Fee, "92.35", "19.21", "65", "0", "3.62", "4.52")
	wantDec(t, "cash", f.b.Cash("HKD").Available, "35867.65")
	if plan, err = f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 200, Price: 329.9}); err != nil || !plan.Price.Equal(bd("330")) {
		t.Fatalf("sell plan %+v %v", plan, err)
	}
	sell := f.fill("s", inst.ID, ledger.Sell, rule.OffsetNone, "200", "330")
	wantFee(t, "sell", sell.Fee, "94.18", "19.8", "66", "0", "3.73", "4.65")
	wantDec(t, "realized", sell.Realized, "1960")
	f.roll("hk_stock", 20240103)
	wantDec(t, "T+1 still unsettled", f.b.Cash("HKD").UnsettledTotal(), "65905.82")
	f.roll("hk_stock", 20240104)
	wantDec(t, "T+2 settled", f.b.Cash("HKD").Available, "101773.47")
}


// US stock: fractional quantity, short selling where the venue allows it, sell-side regulatory fees.
func TestBookUSStockFractionalAndShort(t *testing.T) {
	spec := rule.Spec{Symbol: "AAPL.US", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD", Fractional: true, QtyStep: 0.0001}
	noShort := bookInstrument(t, "AAPL-CASH", "us_stock", spec, 2, nil)
	spec.ShortSell = rule.Yes
	inst := bookInstrument(t, "AAPL.US", "us_stock", spec, 2, nil)
	f := newBookFixture(t, "USD", inst, noShort)
	f.deposit("USD", "10000")
	f.roll("us_stock", 20260601)
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Buy, Qty: 10.50004, Price: 200}); err != nil || plan.Steps != 105000 {
		t.Fatalf("fractional plan %+v %v", plan, err)
	}
	buy := f.fill("b", inst.ID, ledger.Buy, rule.OffsetNone, "10.5", "200")
	wantFee(t, "buy", buy.Fee, "1", "1", "0", "0", "0", "0")
	wantDec(t, "cash", f.b.Cash("USD").Available, "7899")
	sell := f.fill("s", inst.ID, ledger.Sell, rule.OffsetNone, "10.5", "210")
	wantFee(t, "sell", sell.Fee, "1.06", "1", "0", "0", "0", "0.06")
	wantDec(t, "realized", sell.Realized, "105")
	wantDec(t, "unsettled", sell.Unsettled, "2203.94")

	_, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: noShort.ID, Side: ledger.Sell, Qty: 100, Price: 210})
	wantReject(t, err, "no_short")
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "naked", Instrument: noShort.ID, Side: ledger.Sell, Steps: 10000, Price: bd("210")}); err == nil {
		t.Fatal("short fill booked on a no-short instrument")
	}
	short := f.fill("ss", inst.ID, ledger.Sell, rule.OffsetNone, "100", "210")
	wantFee(t, "short", short.Fee, "1.46", "1", "0", "0", "0", "0.46")
	if p := f.b.Position(inst.ID); p.Short.Total() != 1000000 || !p.Short.Cost.Equal(bd("21000")) {
		t.Fatalf("short position %+v", p.Short)
	}
	v, _ := f.b.Value(ledger.MarkTable{inst.ID: bd("205")}, nil)
	wantDec(t, "equity with short marked at 205", v.Equity, "10601.48") // 7899 + 2203.94 + 20998.54 - 20500
	cover := f.fill("c", inst.ID, ledger.Buy, rule.OffsetNone, "100", "200")
	wantDec(t, "cover realized", cover.Realized, "1000")
	wantDec(t, "total cash", f.b.Cash("USD").Total(), "11100.48")
}


func cnFuture(t testing.TB, id, product, mic string, mult, tick float64, mod func(*rule.Spec)) ledger.Instrument {
	spec := rule.Spec{Symbol: id, Scope: mic, Asset: "future", Kind: rule.KindFuture, Product: product, Quote: "CNY", Settle: "CNY", Multiplier: mult, Tick: tick, Delivery: "cash"}
	if mod != nil {
		mod(&spec)
	}
	return bookInstrument(t, id, "cn_future", spec, 2, nil)
}


// China futures on an exchange with a close-today flag: two-sided position, open / close-yesterday /
// close-today, by-notional fees, daily mark-to-market, a night session booked into the next trading day.
func TestBookChinaFuturesCloseTodayExchange(t *testing.T) {
	inst := cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
	if inst.Valuation != ledger.ValuationLinearFuture || !inst.Hedged() || !inst.UsesOffsets() {
		t.Fatalf("derived %+v", inst)
	}
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "1000000")
	f.roll("cn_future", 20240102)
	open := f.fill("o1", inst.ID, ledger.Buy, rule.OffsetOpen, "10", "3500")
	wantFee(t, "open", open.Fee, "35", "35", "0", "0", "0", "0")
	wantDec(t, "cash after open: contracts move only fees", f.b.Cash("CNY").Available, "999965")
	// day settlement at 3520, then the roll: the night session that follows belongs to 20240103
	mark := f.event(ledger.BookEvent{Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("3520")})
	wantDec(t, "variation", mark.Realized, "2000")
	wantDec(t, "cash after settlement", f.b.Cash("CNY").Available, "1001965")
	f.roll("cn_future", 20240103)
	night := f.fill("o2", inst.ID, ledger.Buy, rule.OffsetOpen, "5", "3530")
	wantFee(t, "night open", night.Fee, "17.65", "17.65", "0", "0", "0", "0")
	p := f.b.Position(inst.ID)
	if p.Long.Today != 5 || p.Long.Yesterday != 10 || !p.Long.Cost.Equal(bd("528500")) {
		t.Fatalf("position %+v", p.Long)
	}
	// a short opened on the other side does not net against the long
	f.fill("sh", inst.ID, ledger.Sell, rule.OffsetOpen, "1", "3535")
	if p = f.b.Position(inst.ID); p.Long.Total() != 15 || p.Short.Today != 1 {
		t.Fatalf("two-sided position %+v", p)
	}
	f.fill("shc", inst.ID, ledger.Buy, rule.OffsetCloseToday, "1", "3535")

	plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 12, Price: 3540})
	if err != nil || plan.N != 2 || !plan.BucketsKnown ||
		plan.Legs[0] != (ledger.OrderLeg{Send: rule.OffsetCloseYesterday, Bucket: rule.OffsetCloseYesterday, Steps: 10}) ||
		plan.Legs[1] != (ledger.OrderLeg{Send: rule.OffsetCloseToday, Bucket: rule.OffsetCloseToday, Steps: 2}) {
		t.Fatalf("reduce plan %+v %v", plan, err)
	}
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "too-much-today", Instrument: inst.ID, Side: ledger.Sell, Offset: rule.OffsetCloseToday, Steps: 6, Price: bd("3540")}); !errors.Is(err, ledger.ErrBucketShort) {
		t.Fatalf("close-today beyond today's bucket: %v", err)
	}
	cy := f.fill("c1", inst.ID, ledger.Sell, rule.OffsetCloseYesterday, "10", "3540")
	wantFee(t, "close yesterday", cy.Fee, "35.4", "35.4", "0", "0", "0", "0")
	wantDec(t, "close yesterday realized", cy.Realized, "1666.67")
	ct := f.fill("c2", inst.ID, ledger.Sell, rule.OffsetCloseToday, "2", "3540")
	wantFee(t, "close today", ct.Fee, "7.08", "7.08", "0", "0", "0", "0")
	wantDec(t, "close today realized", ct.Realized, "333.34")
	if p = f.b.Position(inst.ID); p.Long.Today != 3 || p.Long.Yesterday != 0 {
		t.Fatalf("buckets %+v", p.Long)
	}
	f.event(ledger.BookEvent{Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("3550")})
	// short round trip: 2 fills of 1 lot at 3535 = 3.54 fee each (3.535 rounds half away from zero)
	wantDec(t, "final cash", f.b.Cash("CNY").Available, "1004697.79")
	v, _ := f.b.Value(ledger.MarkTable{inst.ID: bd("3550")}, nil)
	wantDec(t, "equity equals cash after the mark", v.Equity, "1004697.79")
	wantDec(t, "initial margin 12%", v.InitMargin, "12780")
}


// China futures where the exchange takes one close flag: the rules do not know the bucket. The simulation
// books oldest-first, flags the split as assumed and reports the fee of the other extreme; the venue's
// position report restates the buckets.
func TestBookChinaFuturesUnknownCover(t *testing.T) {
	inst := cnFuture(t, "i2409", "i", "XDCE", 100, 0.5, func(s *rule.Spec) {
		s.FeeSource = rule.SourceAccount
		s.Fees = []rule.SpecFee{{Type: rule.FeeCommission, Basis: "contract", Rate: 2, CloseToday: rule.RateOf(6)}}
	})
	if inst.Rules.CoverKnown() {
		t.Fatal("fixture must have an unknown cover rule")
	}
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "1000000")
	f.roll("cn_future", 20240102)
	wantFee(t, "by-lot open", f.fill("o1", inst.ID, ledger.Buy, rule.OffsetOpen, "4", "800").Fee, "8", "8", "0", "0", "0", "0")
	f.event(ledger.BookEvent{Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("800")})
	f.roll("cn_future", 20240103)
	f.fill("o2", inst.ID, ledger.Buy, rule.OffsetOpen, "3", "810")
	plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: inst.ID, Side: ledger.Sell, Reduce: true, Qty: 5, Price: 820})
	if err != nil || plan.N != 1 || plan.BucketsKnown || plan.Legs[0] != (ledger.OrderLeg{Send: rule.OffsetClose, Bucket: rule.OffsetClose, Steps: 5}) {
		t.Fatalf("plan %+v %v", plan, err)
	}
	res := f.fill("c", inst.ID, ledger.Sell, rule.OffsetClose, "5", "820")
	if !res.Assumed {
		t.Fatal("split must be flagged as assumed")
	}
	wantFee(t, "assumed close (4 yesterday + 1 today)", res.Fee, "14", "14", "0", "0", "0", "0")
	wantDec(t, "fee had today gone first (3 today + 2 yesterday)", res.FeeAlt, "22")
	wantDec(t, "realized", res.Realized, "7857.15")
	p := f.b.Position(inst.ID)
	if p.Long.Today != 2 || p.Long.Yesterday != 0 || !p.BucketsAssumed {
		t.Fatalf("assumed buckets %+v", p)
	}
	wantDec(t, "cash", f.b.Cash("CNY").Available, "1007829.15")
	journal := f.b.Journal()
	if last := journal[len(journal)-1]; !last.Assumed || last.FeeAlt == nil || !last.FeeAlt.Equal(bd("22")) {
		t.Fatalf("journal must record the assumption: %+v", last)
	}
	// the venue says both remaining lots are yesterday's
	if _, err := f.b.Apply(ledger.BookEvent{ID: "bad", Kind: ledger.EventVenuePosition, Instrument: inst.ID, Long: &ledger.VenueSide{Total: 3}}); !errors.Is(err, ledger.ErrPositionMismatch) {
		t.Fatalf("mismatching venue total: %v", err)
	}
	f.event(ledger.BookEvent{Kind: ledger.EventVenuePosition, Instrument: inst.ID, Long: &ledger.VenueSide{Total: 2, Today: 0, TodayKnown: true}})
	if p = f.b.Position(inst.ID); p.Long.Today != 0 || p.Long.Yesterday != 2 || p.BucketsAssumed {
		t.Fatalf("restated buckets %+v", p)
	}
	// an unambiguous reduction is not an assumption
	if res = f.fill("c2", inst.ID, ledger.Sell, rule.OffsetClose, "2", "820"); res.Assumed {
		t.Fatal("closing a single bucket is not ambiguous")
	}
}


// US futures: one-way position, per-contract fees, multiplier PnL, daily mark, cash settlement at expiry,
// and the explicit refusal of physical delivery.
func TestBookUSFuturesExpiry(t *testing.T) {
	const expiry = int64(1734710400000)
	spec := rule.Spec{Symbol: "ESZ4", Scope: "XCME", Asset: "future", Kind: rule.KindFuture, Product: "ES", Quote: "USD", Settle: "USD", Multiplier: 50, Tick: 0.25, Delivery: "cash"}
	dated := func(s *ledger.InstrumentSpec) { s.ExpiryMS = expiry }
	es := bookInstrument(t, "ESZ4", "us_future", spec, 2, dated)
	spec.Symbol, spec.Product, spec.Multiplier, spec.Tick, spec.Delivery = "CLZ4", "CL", 1000, 0.01, "physical"
	cl := bookInstrument(t, "CLZ4", "us_future", spec, 2, dated)
	f := newBookFixture(t, "USD", es, cl)
	f.deposit("USD", "100000")
	f.roll("us_future", 20241216)
	wantFee(t, "per contract", f.fill("b", es.ID, ledger.Buy, rule.OffsetNone, "2", "5000").Fee, "4.5", "1.7", "0", "0", "2.76", "0.04")
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: es.ID, Side: ledger.Sell, Reduce: true, Qty: 2, Price: 5000.1}); err != nil || plan.Legs[0].Send != rule.OffsetNone || !plan.Price.Equal(bd("5000.25")) {
		t.Fatalf("net-mode reduce plan %+v %v", plan, err)
	}
	wantDec(t, "mark", f.event(ledger.BookEvent{Kind: ledger.EventMarkToMarket, Instrument: es.ID, Price: bd("5010")}).Realized, "1000")
	if _, err := f.b.Apply(ledger.BookEvent{ID: "early", Kind: ledger.EventExpiry, Instrument: es.ID, Price: bd("5025.5"), AtMS: expiry - 1}); err == nil {
		t.Fatal("expiry before the contract's expiry time")
	}
	res := f.event(ledger.BookEvent{Kind: ledger.EventExpiry, Instrument: es.ID, Price: bd("5025.5"), AtMS: expiry})
	wantDec(t, "expiry realized", res.Realized, "1550")
	wantDec(t, "cash", f.b.Cash("USD").Available, "102545.5")
	if p := f.b.Position(es.ID); p.Net() != 0 || !p.Closed {
		t.Fatalf("expired position %+v", p)
	}
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "late", Instrument: es.ID, Side: ledger.Buy, Steps: 1, Price: bd("5000"), AtMS: expiry + 1}); !errors.Is(err, ledger.ErrPositionClosed) {
		t.Fatalf("trade after expiry: %v", err)
	}
	_, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: es.ID, Side: ledger.Buy, Qty: 1, Price: 5000})
	wantReject(t, err, ledger.RejectPositionClosed)

	f.fill("cl", cl.ID, ledger.Sell, rule.OffsetNone, "1", "70")
	var unsupportedErr *ledger.UnsupportedError
	if _, err := f.b.Apply(ledger.BookEvent{ID: "deliver", Kind: ledger.EventExpiry, Instrument: cl.ID, Price: bd("71"), AtMS: expiry}); !errors.Is(err, ledger.ErrUnsupported) || !errors.As(err, &unsupportedErr) {
		t.Fatalf("physical delivery: %v", err)
	}
	if p := f.b.Position(cl.ID); p.Short.Total() != 1 || p.Closed {
		t.Fatalf("refused delivery must leave the position: %+v", p)
	}
}


// Crypto: spot through cash, linear and inverse perpetuals through PnL, funding on both.
func TestBookCryptoSpotLinearInverse(t *testing.T) {
	spot := bookInstrument(t, "BTC/USDT", "crypto", rule.Spec{Symbol: "BTC/USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindSpot, Base: "BTC", Quote: "USDT", QtyStep: 0.0001, Tick: 0.01, Taker: 0.001, Maker: 0.001}, 8, nil)
	linear := bookInstrument(t, "BTC/USDT:USDT", "crypto", rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}, 8, nil)
	inverse := bookInstrument(t, "BTC/USD:BTC", "crypto", rule.Spec{Symbol: "BTC/USD:BTC", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true, Multiplier: 100, QtyStep: 1, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}, 8, nil)
	for inst, want := range map[*ledger.Instrument]string{&spot: ledger.ValuationSpot, &linear: ledger.ValuationLinearPerpetual, &inverse: ledger.ValuationInversePerpetual} {
		if inst.Valuation != want {
			t.Fatalf("%s valuation %s, want %s", inst.ID, inst.Valuation, want)
		}
	}
	if spot.HasPerpetualFunding() || !linear.HasPerpetualFunding() || !inverse.HasPerpetualFunding() || spot.ShortAllowed() || !linear.ShortAllowed() {
		t.Fatal("funding and short flags must follow the rule sets")
	}
	f := newBookFixture(t, "USDT", spot, linear, inverse)
	f.deposit("USDT", "100000")
	f.deposit("BTC", "1")

	wantFee(t, "spot buy", f.fill("s1", spot.ID, ledger.Buy, rule.OffsetNone, "0.5", "60000").Fee, "30", "30", "0", "0", "0", "0")
	if _, err := f.b.Apply(ledger.BookEvent{ID: "spot-funding", Kind: ledger.EventFunding, Instrument: spot.ID, Rate: bd("0.0001"), Price: bd("60000")}); !errors.Is(err, ledger.ErrNotApplicable) {
		t.Fatalf("funding on spot: %v", err)
	}
	sell := f.fill("s2", spot.ID, ledger.Sell, rule.OffsetNone, "0.5", "61000")
	wantDec(t, "spot realized", sell.Realized, "500")
	wantDec(t, "spot cash, settled at once", f.b.Cash("USDT").Available, "100439.5")

	f.fill("l1", linear.ID, ledger.Sell, rule.OffsetNone, "2", "60000")
	wantDec(t, "linear funding received by the short", f.event(ledger.BookEvent{Kind: ledger.EventFunding, Instrument: linear.ID, Rate: bd("0.0001"), Price: bd("60000")}).Cash["USDT"], "12")
	wantDec(t, "linear realized", f.fill("l2", linear.ID, ledger.Buy, rule.OffsetNone, "2", "59000").Realized, "2000")
	wantDec(t, "USDT", f.b.Cash("USDT").Available, "102332.5")

	wantFee(t, "inverse open", f.fill("i1", inverse.ID, ledger.Buy, rule.OffsetNone, "100", "50000").Fee, "0.0001", "0.0001", "0", "0", "0", "0")
	if p := f.b.Position(inverse.ID); !p.Long.Cost.Equal(bd("0.2")) {
		t.Fatalf("inverse basis %s BTC", p.Long.Cost)
	}
	v, _ := f.b.Value(ledger.MarkTable{inverse.ID: bd("62500")}, ledger.FXTable{"BTC/USDT": bd("62500")})
	wantDec(t, "unrealized inverse profit in base currency", v.Unrealized, "2500") // 0.04 BTC
	wantDec(t, "inverse funding paid by the long", f.event(ledger.BookEvent{Kind: ledger.EventFunding, Instrument: inverse.ID, Rate: bd("0.0001"), Price: bd("50000")}).Cash["BTC"], "-0.00002")
	wantDec(t, "inverse realized", f.fill("i2", inverse.ID, ledger.Sell, rule.OffsetNone, "100", "62500").Realized, "0.04")
	wantDec(t, "BTC", f.b.Cash("BTC").Available, "1.0398")
	p := f.b.Position(inverse.ID)
	wantDec(t, "inverse funding total", p.Funding, "-0.00002")
	wantDec(t, "inverse fees", p.Fees, "0.00018")
}


// Margin FX: PnL in the quote currency, overnight swap, the account valued in another base currency through
// the injected FX rates. A missing rate makes the value unavailable, never zero.
func TestBookForexSwapAndFXValuation(t *testing.T) {
	inst := bookInstrument(t, "EUR/USD", "forex", rule.Spec{Symbol: "EUR/USD", Scope: "oanda", Asset: "forex", Kind: rule.KindSpot, Base: "EUR", Quote: "USD", QtyStep: 1000, Tick: 0.00001}, 2, nil)
	if inst.Valuation != ledger.ValuationLinearPerpetual || inst.HasPerpetualFunding() || !inst.ShortAllowed() {
		t.Fatalf("margin FX is a PnL-settled contract without funding: %+v", inst)
	}
	f := newBookFixture(t, "EUR", inst)
	f.deposit("EUR", "10000")
	wantFee(t, "no commission", f.fill("b", inst.ID, ledger.Buy, rule.OffsetNone, "100000", "1.08").Fee, "0", "0", "0", "0", "0", "0")
	if _, err := f.b.Apply(ledger.BookEvent{ID: "mtm", Kind: ledger.EventMarkToMarket, Instrument: inst.ID, Price: bd("1.09")}); !errors.Is(err, ledger.ErrNotApplicable) {
		t.Fatalf("daily mark on FX: %v", err)
	}
	wantDec(t, "swap", f.event(ledger.BookEvent{Kind: ledger.EventSwap, Instrument: inst.ID, PerUnit: bd("-0.00001"), PerUnitShort: bd("0.000004")}).Cash["USD"], "-1")

	marks, rates := ledger.MarkTable{inst.ID: bd("1.085")}, ledger.FXTable{"EUR/USD": bd("1.25")}
	v, err := f.b.Value(marks, rates)
	if err != nil || !v.Available {
		t.Fatalf("value %+v %v", v, err)
	}
	wantDec(t, "equity", v.Equity, "10399.2")          // 10000 + (-1 + 500) USD * 0.8
	wantDec(t, "init margin", v.InitMargin, "2890.44") // 108500 * 0.0333 = 3613.05 USD * 0.8
	for name, missing := range map[string]ledger.AccountValue{} {
		_ = name
		_ = missing
	}
	v, err = f.b.Value(marks, ledger.FXTable{})
	if err != nil || v.Available || len(v.MissingRates) != 1 || v.MissingRates[0] != "USD/EUR" {
		t.Fatalf("missing rate must make the value unavailable: %+v %v", v, err)
	}
	if amount, ok := v.Amount(); ok || !amount.IsZero() || !v.Cash.IsZero() {
		t.Fatalf("an unavailable value carries no amounts: %+v", v)
	}
	if _, err := v.LiquidationDue(); !errors.Is(err, ledger.ErrValueUnavailable) {
		t.Fatalf("liquidation decision on an unavailable value: %v", err)
	}
	if v, _ = f.b.Value(nil, rates); v.Available || len(v.MissingMarks) != 1 {
		t.Fatalf("missing mark must make the value unavailable: %+v", v)
	}

	wantDec(t, "realized USD", f.fill("s", inst.ID, ledger.Sell, rule.OffsetNone, "100000", "1.09").Realized, "1000")
	wantDec(t, "USD", f.b.Cash("USD").Available, "999")
	v, _ = f.b.Value(nil, rates)
	wantDec(t, "final equity", v.Equity, "10799.2")
	f.event(ledger.BookEvent{Kind: ledger.EventConvert, Currency: "USD", ToCurrency: "EUR", Amount: bd("999"), Rate: bd("0.8")})
	wantDec(t, "converted", f.b.Cash("EUR").Available, "10799.2")

	// a margined position that lost more than its cushion is liquidated; rule-driven, in base currency
	f.fill("b2", inst.ID, ledger.Buy, rule.OffsetNone, "300000", "1.09")
	v, _ = f.b.Value(ledger.MarkTable{inst.ID: bd("1.05")}, rates)
	if due, err := v.LiquidationDue(); err != nil || due || !v.MaintMargin.IsZero() {
		t.Fatalf("profile declares no maintenance rate, so no margin liquidation: %+v %v", v, err)
	}
}


// Bond: clean price plus accrued interest on trade, coupon, T+1 cash.
func TestBookBondAccruedAndCoupon(t *testing.T) {
	inst := bookInstrument(t, "US10Y", "bond", rule.Spec{Symbol: "US10Y", Scope: "XNYS", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Tick: 0.01}, 2, nil)
	if inst.Valuation != ledger.ValuationSpot || !inst.ContractSize.Equal(bd("0.01")) {
		t.Fatalf("bond instrument %+v", inst)
	}
	f := newBookFixture(t, "USD", inst)
	f.deposit("USD", "200000")
	f.roll("bond", 20240102)
	trade := func(id string, side ledger.OrderSide, price, accrued string) ledger.TradeResult {
		res, err := f.b.ApplyTrade(ledger.Trade{ID: id, OrderID: id, Instrument: inst.ID, Side: side, Steps: 100000, Price: bd(price), Accrued: bd(accrued)})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	buy := trade("buy", ledger.Buy, "98.5", "1234.56")
	wantFee(t, "buy", buy.Fee, "5", "5", "0", "0", "0", "0")
	wantDec(t, "dirty amount paid", buy.Cash, "-99739.56")
	p := f.b.Position(inst.ID)
	wantDec(t, "clean basis", p.Long.Cost, "98500")
	wantDec(t, "accrued bought", p.Long.Accrued, "1234.56")
	f.event(ledger.BookEvent{Kind: ledger.EventCoupon, Instrument: inst.ID, PerUnit: bd("0.02")})
	wantDec(t, "coupon income net of accrued bought", f.b.Position(inst.ID).Income, "765.44")
	sell := trade("sell", ledger.Sell, "99", "100")
	wantDec(t, "clean realized", sell.Realized, "500")
	wantDec(t, "dirty proceeds", sell.Cash, "99095")
	f.roll("bond", 20240103)
	wantDec(t, "cash", f.b.Cash("USD").Available, "201355.44")
	p = f.b.Position(inst.ID)
	wantDec(t, "income", p.Income, "865.44")
	wantDec(t, "fees", p.Fees, "10")
}


// Rights issue and delisting cash-out on a cash stock.
func TestBookRightsAndDelisting(t *testing.T) {
	inst := aShare(t)
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "100000")
	f.roll("cn_stock", 20240102)
	f.fill("b", inst.ID, ledger.Buy, rule.OffsetNone, "1000", "10")
	f.roll("cn_stock", 20240103)
	if _, err := f.b.Apply(ledger.BookEvent{ID: "over", Kind: ledger.EventRights, Instrument: inst.ID, Ratio: bd("0.3"), Price: bd("8"), Steps: 301}); !errors.Is(err, ledger.ErrExceedsPosition) {
		t.Fatalf("oversubscription: %v", err)
	}
	res := f.event(ledger.BookEvent{Kind: ledger.EventRights, Instrument: inst.ID, Ratio: bd("0.3"), Price: bd("8"), Steps: 300})
	wantDec(t, "subscription paid", res.Cash["CNY"], "-2400")
	p := f.b.Position(inst.ID)
	if p.Long.Total() != 1300 || p.Long.Sellable() != 1000 || !p.Long.Cost.Equal(bd("12400")) {
		t.Fatalf("after rights %+v", p.Long)
	}
	res = f.event(ledger.BookEvent{Kind: ledger.EventDelist, Instrument: inst.ID, Price: bd("2")})
	wantDec(t, "delisting cash", res.Cash["CNY"], "2600")
	wantDec(t, "delisting loss", res.Realized, "-9800")
	wantDec(t, "cash", f.b.Cash("CNY").Available, "90194.90") // 100000 - 10000 - 5.10 - 2400 + 2600
}


// Events are idempotent, atomic, and the whole state round-trips through its stored form.
func TestBookIdempotencyAtomicityAndRoundTrip(t *testing.T) {
	stock := aShare(t)
	future := cnFuture(t, "i2409", "i", "XDCE", 100, 0.5, nil)
	f := newBookFixture(t, "CNY", stock, future)
	f.deposit("CNY", "1000000")
	f.roll("cn_stock", 20240102)
	f.roll("cn_future", 20240102)
	if _, err := f.b.Apply(ledger.BookEvent{ID: "again", Kind: ledger.EventRollDay, Calendar: "cn_stock", TradingDay: 20240102}); err == nil {
		t.Fatal("a trading day cannot be rolled twice under another identity")
	}
	trade := ledger.Trade{ID: "t1", OrderID: "o1", Instrument: stock.ID, Side: ledger.Buy, Steps: 300, Price: bd("10")}
	if res, err := f.b.ApplyTrade(trade); err != nil || !res.Applied {
		t.Fatal(res, err)
	}
	before, _ := json.Marshal(f.b.Snapshot())
	if res, err := f.b.ApplyTrade(trade); err != nil || res.Applied {
		t.Fatalf("replay must be a no-op: %+v %v", res, err)
	}
	changed := trade
	changed.Steps = 400
	if _, err := f.b.ApplyTrade(changed); !errors.Is(err, ledger.ErrEventReused) {
		t.Fatalf("identity reuse: %v", err)
	}
	dep := ledger.BookEvent{ID: "dep", Kind: ledger.EventDeposit, Currency: "CNY", Amount: bd("1")}
	f.event(dep)
	if res, err := f.b.Apply(dep); err != nil || res.Applied || res.Cash != nil {
		t.Fatalf("event replay: %+v %v", res, err)
	}
	dep.Amount = bd("2")
	if _, err := f.b.Apply(dep); !errors.Is(err, ledger.ErrEventReused) {
		t.Fatalf("event identity reuse: %v", err)
	}
	// a failing event leaves nothing behind: the order's fee state included
	state, _ := json.Marshal(f.b.Snapshot())
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "bad", OrderID: "o1", Instrument: stock.ID, Side: ledger.Sell, Steps: 100, Price: bd("10")}); err == nil {
		t.Fatal("fill with the wrong side for its order")
	}
	if _, err := f.b.ApplyTrade(ledger.Trade{ID: "bad2", OrderID: "o9", Instrument: stock.ID, Side: ledger.Sell, Offset: rule.OffsetClose, Steps: 100, Price: bd("10")}); !errors.Is(err, ledger.ErrNotSellable) {
		t.Fatalf("locked: %v", err)
	}
	if after, _ := json.Marshal(f.b.Snapshot()); string(after) != string(state) || string(before) == string(state) {
		t.Fatal("failed events must not change the ledger")
	}
	if _, ok := f.b.Order("o9"); ok {
		t.Fatal("failed fill left a working order behind")
	}

	// reservations: a working reduce order freezes quantity, a working buy freezes cash
	f.roll("cn_stock", 20240103)
	if _, err := f.b.PlaceOrder(ledger.OrderRequest{ID: "w1", Instrument: stock.ID, Side: ledger.Sell, Reduce: true, Qty: 200, Price: 11}); err != nil {
		t.Fatal(err)
	}
	if plan, err := f.b.CheckOrder(ledger.OrderRequest{Instrument: stock.ID, Side: ledger.Sell, Reduce: true, Qty: 300, Price: 11}); err != nil || plan.Steps != 100 {
		t.Fatalf("frozen quantity must not be sellable twice: %+v %v", plan, err)
	}
	if _, err := f.b.PlaceOrder(ledger.OrderRequest{ID: "w2", Instrument: stock.ID, Side: ledger.Buy, Qty: 1000, Price: 10, CheckFunds: true}); err != nil {
		t.Fatal(err)
	}
	wantDec(t, "frozen cash", f.b.Cash("CNY").Frozen, "10005.10")
	f.fill("f1", future.ID, ledger.Buy, rule.OffsetOpen, "2", "800")
	f.event(ledger.BookEvent{ID: "div", Kind: ledger.EventDividend, Instrument: stock.ID, PerUnit: bd("0.1")})
	f.fill("w1", stock.ID, ledger.Sell, rule.OffsetNone, "100", "11")

	// stored form: buckets, locks, frozen, unsettled cash, receivables, fee state, days, seen events
	snapshot := f.b.Snapshot()
	body, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ledger.BookSnapshot
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.RestoreBook(decoded, ledger.BookOptions{}, stock); !errors.Is(err, ledger.ErrUnknownInstrument) {
		t.Fatalf("restore without a held instrument: %v", err)
	}
	restored, err := ledger.RestoreBook(decoded, ledger.BookOptions{}, stock, future)
	if err != nil {
		t.Fatal(err)
	}
	if again, _ := json.Marshal(restored.Snapshot()); string(again) != string(body) {
		t.Fatalf("round trip differs:\n%s\n%s", body, again)
	}
	// both continue identically: the second fill of w1 pays no second minimum commission
	next := ledger.Trade{ID: "w1-2", OrderID: "w1", Instrument: stock.ID, Side: ledger.Sell, Steps: 100, Price: bd("11")}
	a, errA := f.b.ApplyTrade(next)
	bRes, errB := restored.ApplyTrade(next)
	if errA != nil || errB != nil || !a.Fee.Total.Equal(bRes.Fee.Total) || !a.Fee.Commission.IsZero() {
		t.Fatalf("fee state must survive the round trip: %+v %+v %v %v", a.Fee, bRes.Fee, errA, errB)
	}
	if res, err := restored.ApplyTrade(trade); err != nil || res.Applied {
		t.Fatalf("seen events must survive the round trip: %+v %v", res, err)
	}
	if err := f.b.CloseOrder("w2"); err != nil || !f.b.Cash("CNY").Frozen.IsZero() {
		t.Fatalf("closing the order releases its cash: %v %s", err, f.b.Cash("CNY").Frozen)
	}
	if err := f.b.CloseOrder("w1"); err != nil || f.b.Position(stock.ID).Long.Frozen != 0 {
		t.Fatal("closing the order releases its quantity")
	}
	a1, _ := json.Marshal(f.b.Snapshot().Positions)
	restored.CloseOrder("w2")
	restored.CloseOrder("w1")
	if b1, _ := json.Marshal(restored.Snapshot().Positions); string(a1) != string(b1) {
		t.Fatal("ledgers diverged after the round trip")
	}
}


func TestInstrumentDerivationAndUnsupported(t *testing.T) {
	if _, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "x"}); err == nil {
		t.Fatal("instrument without rules")
	}
	rs, err := bookResolver.Resolve("crypto", &rule.Spec{Symbol: "BTC-OPT", Scope: "deribit", Asset: "crypto", Kind: rule.KindOption, Base: "BTC", Quote: "USD", Settle: "USD", QtyStep: 0.1, Tick: 0.5})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "BTC-OPT", Rules: rs, MoneyScale: 2}); !errors.Is(err, ledger.ErrUnsupported) {
		t.Fatalf("option without payoff descriptor: %v", err)
	}
	option, err := ledger.NewInstrument(ledger.InstrumentSpec{ID: "BTC-OPT", Rules: rs, MoneyScale: 2, Option: &ledger.EuropeanOption{UnderlyingID: "BTC", Right: "call", Strike: bd("60000"), ExpiryMS: 1000, UnderlyingStressMax: bd("200000")}})
	if err != nil || option.Valuation != ledger.ValuationCashOption || option.ExpiryMS != 1000 {
		t.Fatalf("option %+v %v", option, err)
	}
	a, b := aShare(t), aShare(t)
	if a.Version != b.Version || !a.RuleBound() {
		t.Fatal("version must be a deterministic hash of the rules")
	}
	etf := bookInstrument(t, "510300.SH", "cn_stock", rule.Spec{Symbol: "510300.SH", Scope: "XSHG", Asset: "etf", Kind: rule.KindSpot, Quote: "CNY"}, 2, nil)
	if etf.Version == a.Version || !etf.PriceTick.Equal(bd("0.001")) {
		t.Fatal("different rules must give a different version")
	}
	// a decoded descriptor has lost its rules and may not enter the ledger as a plain instrument
	body, _ := json.Marshal(a)
	var decoded ledger.Instrument
	if err := json.Unmarshal(body, &decoded); err != nil || decoded.Rules != nil {
		t.Fatal(err)
	}
	book, _ := ledger.NewBook(ledger.BookOptions{Base: "CNY"})
	if err := book.Register(decoded); !errors.Is(err, ledger.ErrRulesUnbound) {
		t.Fatalf("unbound rules: %v", err)
	}
	if a.MarginLiquidates() || !cnFuture(t, "rb2410", "rb", "XSGE", 10, 1, nil).MarginLiquidates() {
		t.Fatal("only margined instruments can be liquidated for margin")
	}
}
