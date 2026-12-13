package venue

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rule"
)


// emitterFixture drives a SettleEmitter against a real Book: every emitted event is recorded and applied.
type emitterFixture struct {
	t      *testing.T
	f      *bookFixture
	e      *ledger.SettleEmitter
	loc    *time.Location
	events []ledger.BookEvent
	skips  []string
	// applied[i] tells whether events[i] changed the book (false: absorbed by its identity).
	applied []bool
}


func newEmitterFixture(t *testing.T, base, tz string, instruments ...ledger.Instrument) *emitterFixture {
	t.Helper()
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	x := &emitterFixture{t: t, f: newBookFixture(t, base, instruments...), e: ledger.NewSettleEmitter(), loc: loc}
	x.e.Holdings = func(id string) (int64, int64) {
		p := x.f.b.Position(id)
		return p.Long.Total(), p.Short.Total()
	}
	x.e.Skipped = func(kind ledger.EventKind, id string, atMS int64, reason string) {
		x.skips = append(x.skips, fmt.Sprintf("%s %s: %s", kind, id, reason))
	}
	return x
}


func (x *emitterFixture) ms(at string) int64 {
	x.t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, x.loc)
	if err != nil {
		x.t.Fatal(err)
	}
	return v.UnixMilli()
}


func (x *emitterFixture) Emit(ev ledger.BookEvent) error {
	res, err := x.f.b.Apply(ev)
	if err != nil {
		if errors.Is(err, ledger.ErrNotApplicable) {
			return nil
		}
		return err
	}
	x.events = append(x.events, ev)
	x.applied = append(x.applied, res.Applied)
	return nil
}


// advance moves the emitter to at and returns the events emitted by this call as "Kind@local time[ detail]".
func (x *emitterFixture) advance(at string) []string {
	x.t.Helper()
	from := len(x.events)
	if err := x.e.Advance(x.ms(at), x.Emit); err != nil {
		x.t.Fatalf("advance to %s: %v", at, err)
	}
	var out []string
	for _, ev := range x.events[from:] {
		s := string(ev.Kind) + "@" + time.UnixMilli(ev.AtMS).In(x.loc).Format("01-02 15:04")
		switch ev.Kind {
		case ledger.EventRollDay:
			s += fmt.Sprintf(" %d", ev.TradingDay)
		case ledger.EventMarkToMarket, ledger.EventExpiry, ledger.EventDelist:
			s += " " + ev.Price.String()
		}
		out = append(out, s)
	}
	return out
}


func wantEvents(t *testing.T, name string, got []string, want ...string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: events = %q, want %q", name, got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: events = %q, want %q", name, got, want)
		}
	}
}


func emitterCalendar(t *testing.T, tz string, sessions ...calendar.Template) *calendar.Calendar {
	t.Helper()
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: tz, From: 20240101, To: 20241231, Sessions: sessions}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cal
}


func emitterFutureCalendar(t *testing.T) *calendar.Calendar {
	return emitterCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
}


func emitterStockCalendar(t *testing.T) *calendar.Calendar {
	return emitterCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
}


func emitterFuture(t *testing.T, expiryMS int64) ledger.Instrument {
	return bookInstrument(t, "rb", "cn_future", rule.Spec{Symbol: "rb2410", Asset: "future", Kind: rule.KindFuture, Product: "rb",
		Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1, Delivery: "cash"}, 2, func(is *ledger.InstrumentSpec) { is.Calendar, is.ExpiryMS = "SHFE", expiryMS })
}


// The trading day of a market with a night session rolls when the night session opens (21:00 belongs to the
// next trading day). The day that ends is marked to market first, at its settlement price, at the end of its
// last session; then the new day begins. A day without a settlement price is marked at its last close. The
// order holds whether the host advances at each boundary or jumps over both in one call.
func TestSettleEmitterDayRollAfterDailyMark(t *testing.T) {
	inst := emitterFuture(t, 0)
	x := newEmitterFixture(t, "CNY", "Asia/Shanghai", inst)
	x.f.deposit("CNY", "1000000")
	cal := emitterFutureCalendar(t)
	x.e.Track(ledger.SettleInstrument{ID: "rb", CalendarID: "SHFE", Calendar: cal, Rules: inst.Rules})
	if x.e.NextMS() != 1 {
		t.Fatalf("NextMS before the first advance = %d, want 1 (the current day is not established)", x.e.NextMS())
	}

	// Monday 2024-03-04 10:00: the first advance establishes trading day 2024-03-04, which began with the
	// night session of Friday 2024-03-01 21:00.
	wantEvents(t, "start", x.advance("2024-03-04 10:00"), "RollDay@03-01 21:00 20240304")
	if day := x.f.b.TradingDay("SHFE"); day != 20240304 {
		t.Fatalf("book trading day = %d", day)
	}
	if next := x.e.NextMS(); next != x.ms("2024-03-04 15:00") {
		t.Fatalf("NextMS = %d, want the end of the day session", next)
	}
	// long 2 lots at 3500 (multiplier 10), opened today
	x.f.fill("o1", "rb", ledger.Buy, rule.OffsetOpen, "2", "3500")
	x.e.ObserveBar("rb", x.ms("2024-03-04 15:00"), map[string]any{"close": 3520.0, "settle": 3510.0})

	// one jump from the day session into the night session: mark at the settlement price 3510, then roll
	cash := x.f.b.Cash("CNY").Available
	wantEvents(t, "jump", x.advance("2024-03-04 21:00"), "MarkToMarket@03-04 15:00 3510", "RollDay@03-04 21:00 20240305")
	// variation (3510 - 3500) x 10 x 2 = 200
	wantDec(t, "variation", x.f.b.Cash("CNY").Available.Sub(cash), "200")
	p := x.f.b.Position("rb")
	if p.Long.Today != 0 || p.Long.Yesterday != 2 {
		t.Fatalf("after the roll today=%d yesterday=%d, want 0 and 2", p.Long.Today, p.Long.Yesterday)
	}
	wantDec(t, "cost basis", p.Long.Cost, "70200")
	wantDec(t, "last settle", p.LastSettle, "3510")
	if day := x.f.b.TradingDay("SHFE"); day != 20240305 {
		t.Fatalf("book trading day in the night session = %d, want 20240305", day)
	}

	// the next day carries no settlement price: stepping to the session end marks at the last close 3550,
	// and the roll waits for the night session
	x.e.ObserveBar("rb", x.ms("2024-03-05 15:00"), map[string]any{"close": 3550.0})
	wantEvents(t, "before the day end", x.advance("2024-03-05 14:59"))
	wantEvents(t, "day end", x.advance("2024-03-05 15:00"), "MarkToMarket@03-05 15:00 3550")
	wantEvents(t, "evening", x.advance("2024-03-05 20:59"))
	wantEvents(t, "night open", x.advance("2024-03-05 21:00"), "RollDay@03-05 21:00 20240306")
	wantDec(t, "cost basis day 2", x.f.b.Position("rb").Long.Cost, "71000")

	// a flat instrument is not marked: close the position, then cross a day
	x.f.fill("o2", "rb", ledger.Sell, rule.OffsetClose, "2", "3550")
	x.e.ObserveBar("rb", x.ms("2024-03-06 15:00"), map[string]any{"close": 3600.0})
	wantEvents(t, "flat", x.advance("2024-03-06 21:00"), "RollDay@03-06 21:00 20240307")

	// a held instrument without any price for the day is reported, not marked at 0
	other := bookInstrument(t, "hc", "cn_future", rule.Spec{Symbol: "hc2410", Asset: "future", Kind: rule.KindFuture, Product: "hc",
		Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = "SHFE" })
	if err := x.f.b.Register(other); err != nil {
		t.Fatal(err)
	}
	x.e.Track(ledger.SettleInstrument{ID: "hc", CalendarID: "SHFE", Calendar: cal, Rules: other.Rules})
	x.f.fill("o3", "hc", ledger.Buy, rule.OffsetOpen, "1", "3000")
	wantEvents(t, "no price", x.advance("2024-03-07 21:00"), "RollDay@03-07 21:00 20240308")
	if len(x.skips) != 1 || x.skips[0] != "MarkToMarket hc: no settlement price or close" {
		t.Fatalf("skips = %q", x.skips)
	}
}


// A restarted host seeds the last rolled day: the emitter continues after it and does not roll it again.
func TestSettleEmitterSetRolledContinues(t *testing.T) {
	inst := emitterFuture(t, 0)
	x := newEmitterFixture(t, "CNY", "Asia/Shanghai", inst)
	x.f.roll("SHFE", 20240304)
	x.e.Track(ledger.SettleInstrument{ID: "rb", CalendarID: "SHFE", Calendar: emitterFutureCalendar(t), Rules: inst.Rules})
	x.e.SetRolled("SHFE", x.f.b.TradingDay("SHFE"))
	wantEvents(t, "same day", x.advance("2024-03-04 14:00"))
	wantEvents(t, "next day", x.advance("2024-03-04 21:30"), "RollDay@03-04 21:00 20240305")
}


// Overnight financing is charged for the day that ends, before the positions age into the new day.
func TestSettleEmitterSwapBeforeRoll(t *testing.T) {
	inst := bookInstrument(t, "eurusd", "forex", rule.Spec{Symbol: "EUR/USD", Asset: "forex", Kind: rule.KindSpot, Base: "EUR", Quote: "USD",
		Settle: "USD", Multiplier: 1, QtyStep: 1000, Lot: 1000, Tick: 0.00001}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" })
	x := newEmitterFixture(t, "USD", "UTC", inst)
	x.f.deposit("USD", "10000")
	x.e.Track(ledger.SettleInstrument{ID: "eurusd", CalendarID: "24x7", Rules: inst.Rules})
	wantEvents(t, "start", x.advance("2024-03-04 10:00"), "RollDay@03-04 00:00 20240304")
	x.f.fill("o1", "eurusd", ledger.Buy, rule.OffsetNone, "10000", "1.1")
	// no swap rate known: the roll alone
	wantEvents(t, "no rate", x.advance("2024-03-05 00:00"), "RollDay@03-05 00:00 20240305")
	// long pays 0.00002 per unit and night, short receives 0.00001
	x.e.SetSwap("eurusd", -0.00002, 0.00001)
	cash := x.f.b.Cash("USD").Available
	wantEvents(t, "swap", x.advance("2024-03-06 00:00"), "Swap@03-06 00:00", "RollDay@03-06 00:00 20240306")
	// 10,000 x -0.00002 = -0.20
	wantDec(t, "swap cash", x.f.b.Cash("USD").Available.Sub(cash), "-0.2")
	wantDec(t, "position funding", x.f.b.Position("eurusd").Funding, "-0.2")
	// two nights in one jump: one swap per night
	wantEvents(t, "two nights", x.advance("2024-03-08 00:00"),
		"Swap@03-07 00:00", "RollDay@03-07 00:00 20240307", "Swap@03-08 00:00", "RollDay@03-08 00:00 20240308")
	wantDec(t, "three nights", x.f.b.Position("eurusd").Funding, "-0.6")
}


// A funding point fed twice (a re-read series, a restart) carries one identity: the ledger charges it once.
// Without a mark price the settlement is reported as skipped, never charged at 0; a flat instrument emits
// nothing.
func TestSettleEmitterFundingDedup(t *testing.T) {
	inst := bookInstrument(t, "btc", "crypto", rule.Spec{Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT",
		Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1}, 8, func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" })
	x := newEmitterFixture(t, "USDT", "UTC", inst)
	x.f.deposit("USDT", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "btc", CalendarID: "24x7", Rules: inst.Rules})
	x.advance("2024-03-04 00:00")
	x.events, x.applied = nil, nil

	// flat: the funding time passes without an event
	x.e.ObserveFunding("btc", x.ms("2024-03-04 08:00"), 0.0001, 0)
	wantEvents(t, "flat", x.advance("2024-03-04 08:00"))

	x.f.fill("o1", "btc", ledger.Buy, rule.OffsetOpen, "2", "50000")
	// held but no mark yet: skipped with a reason
	x.e.ObserveFunding("btc", x.ms("2024-03-04 16:00"), 0.0001, 0)
	wantEvents(t, "no mark", x.advance("2024-03-04 16:00"))
	if len(x.skips) != 1 || x.skips[0] != "Funding btc: no mark price" {
		t.Fatalf("skips = %q", x.skips)
	}

	// the same point twice, mark 51000 from the last observed price
	x.e.ObservePrice("btc", x.ms("2024-03-04 23:59"), 51000)
	at := x.ms("2024-03-05 00:00")
	x.e.ObserveFunding("btc", at, 0.0001, 0)
	x.e.ObserveFunding("btc", at, 0.0001, 0)
	cash := x.f.b.Cash("USDT").Available
	got := x.advance("2024-03-05 00:00")
	var funding []int
	for i, ev := range x.events {
		if ev.Kind == ledger.EventFunding {
			funding = append(funding, i)
		}
	}
	if len(funding) != 2 || x.events[funding[0]].ID != x.events[funding[1]].ID {
		t.Fatalf("events = %q: want the point emitted under one identity", got)
	}
	if id := x.events[funding[0]].ID; id != fmt.Sprintf("fund:btc:%d", at) {
		t.Fatalf("funding identity = %q", id)
	}
	if !x.applied[funding[0]] || x.applied[funding[1]] {
		t.Fatalf("applied = %v: the first must charge, the second must be absorbed", x.applied)
	}
	// longs pay: 2 x 51000 x 0.0001 = 10.20, once
	wantDec(t, "funding cash", x.f.b.Cash("USDT").Available.Sub(cash), "-10.2")
	wantDec(t, "position funding", x.f.b.Position("btc").Funding, "-10.2")

	// an explicit mark of the settlement is used instead of the last price; a zero rate schedules nothing
	x.e.ObserveFunding("btc", x.ms("2024-03-05 08:00"), -0.0002, 50000)
	x.e.ObserveFunding("btc", x.ms("2024-03-05 16:00"), 0, 50000)
	cash = x.f.b.Cash("USDT").Available
	x.advance("2024-03-05 23:00")
	// a negative rate pays longs: 2 x 50000 x 0.0002 = 20
	wantDec(t, "negative funding", x.f.b.Cash("USDT").Available.Sub(cash), "20")
}


// A cash dividend is a receivable at the ex time and cash at the pay time, for the quantity held at the ex
// time: selling between the two does not lose it. An account that was flat at the ex time gets nothing and
// the payment is silently dropped.
func TestSettleEmitterDividendExThenPay(t *testing.T) {
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	x := newEmitterFixture(t, "CNY", "Asia/Shanghai", inst)
	x.f.deposit("CNY", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "sh", CalendarID: "XSHG", Calendar: emitterStockCalendar(t), Rules: inst.Rules})
	wantEvents(t, "start", x.advance("2024-03-04 10:00"), "RollDay@03-04 00:00 20240304")

	// declared while flat: nothing at the ex time, nothing at the pay time
	x.e.AddCorpAction(ledger.CorpAction{Instrument: "sh", ExMS: x.ms("2024-03-05 00:00"), Type: ledger.CorpDividend, Cash: 0.3, PayMS: x.ms("2024-03-06 00:00")})
	wantEvents(t, "flat ex and pay", x.advance("2024-03-06 10:00"), "RollDay@03-05 00:00 20240305", "RollDay@03-06 00:00 20240306")
	wantDec(t, "receivable when flat", x.f.b.Cash("CNY").Receivable, "0")

	x.f.fill("o1", "sh", ledger.Buy, rule.OffsetNone, "1000", "10")
	ex, pay := x.ms("2024-03-08 00:00"), x.ms("2024-03-12 00:00")
	div := ledger.CorpAction{Instrument: "sh", ExMS: ex, Type: ledger.CorpDividend, Cash: 0.5, PayMS: pay, TaxRate: 0.1}
	x.e.AddCorpAction(div)
	wantEvents(t, "before ex", x.advance("2024-03-07 15:00"), "RollDay@03-07 00:00 20240307")
	cash := x.f.b.Cash("CNY")
	got := x.advance("2024-03-08 10:00")
	// the day boundary comes before the events scheduled at the same instant
	wantEvents(t, "ex", got, "RollDay@03-08 00:00 20240308", "Dividend@03-08 00:00")
	// 1000 x 0.50 less 10% withholding = 450.00 receivable, no cash yet
	after := x.f.b.Cash("CNY")
	wantDec(t, "receivable", after.Receivable, "450")
	wantDec(t, "cash at ex", after.Available, cash.Available.String())

	// sold between ex and pay: the receivable stays
	x.f.fill("o2", "sh", ledger.Sell, rule.OffsetNone, "1000", "10")
	before := x.f.b.Cash("CNY").Total()
	x.advance("2024-03-11 15:00")
	wantDec(t, "receivable before pay", x.f.b.Cash("CNY").Receivable, "450")
	got = x.advance("2024-03-12 10:00")
	wantEvents(t, "pay", got, "RollDay@03-12 00:00 20240312", "DividendPay@03-12 00:00")
	after = x.f.b.Cash("CNY")
	wantDec(t, "receivable after pay", after.Receivable, "0")
	wantDec(t, "cash paid", after.Total().Sub(before), "450")
	wantDec(t, "position income", x.f.b.Position("sh").Income, "450")
}


// A split restates the position at the ex time; a fraction of a share that cannot be held is cashed at the
// last close before the ex time, restated to the new share count.
func TestSettleEmitterSplit(t *testing.T) {
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	x := newEmitterFixture(t, "CNY", "Asia/Shanghai", inst)
	x.f.deposit("CNY", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "sh", CalendarID: "XSHG", Calendar: emitterStockCalendar(t), Rules: inst.Rules})
	x.advance("2024-03-04 10:00")
	x.f.fill("o1", "sh", ledger.Buy, rule.OffsetNone, "100", "9")
	x.f.fill("o2", "sh", ledger.Buy, rule.OffsetNone, "1", "9") // an odd share left by an earlier action
	x.e.ObserveBar("sh", x.ms("2024-03-04 15:00"), map[string]any{"close": 9.0})

	// ratio 1 and non-positive ratios are not events
	x.e.AddCorpAction(ledger.CorpAction{Instrument: "sh", ExMS: x.ms("2024-03-05 00:00"), Type: ledger.CorpSplit, Ratio: 1})
	x.e.AddCorpAction(ledger.CorpAction{Instrument: "sh", ExMS: x.ms("2024-03-05 00:00"), Type: ledger.CorpSplit, Ratio: 0})
	wantEvents(t, "no split", x.advance("2024-03-05 10:00"), "RollDay@03-05 00:00 20240305")

	// 3-for-2: 101 shares become 151.5 -> 151 held, 0.5 cashed at 9.00 / 1.5 = 6.00 -> 3.00
	x.e.AddCorpAction(ledger.CorpAction{Instrument: "sh", ExMS: x.ms("2024-03-06 00:00"), Type: ledger.CorpSplit, Ratio: 1.5})
	cash := x.f.b.Cash("CNY").Total()
	wantEvents(t, "split", x.advance("2024-03-06 10:00"), "RollDay@03-06 00:00 20240306", "Split@03-06 00:00")
	split := x.events[len(x.events)-1]
	wantDec(t, "fraction price", split.Price, "6")
	p := x.f.b.Position("sh")
	if p.Long.Total() != 151 {
		t.Fatalf("position after the split = %d, want 151", p.Long.Total())
	}
	wantDec(t, "cash in lieu", x.f.b.Cash("CNY").Total().Sub(cash), "3")
	// cost 909.00 less the fraction's share 909 x 0.5 / 151.5 = 3.00
	wantDec(t, "cost after the split", p.Long.Cost, "906")
}


// A dated contract is cashed out at its expiry at the final settlement price (the day's settlement price,
// else the last close); afterwards the instrument emits nothing. Without any price the expiry is reported as
// skipped and the position is left alone.
func TestSettleEmitterExpiryCashOut(t *testing.T) {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	expiry := time.Date(2024, 3, 5, 15, 0, 0, 0, loc).UnixMilli()
	inst := emitterFuture(t, expiry)
	x := newEmitterFixture(t, "CNY", "Asia/Shanghai", inst)
	x.f.deposit("CNY", "1000000")
	cal := emitterFutureCalendar(t)
	x.e.Track(ledger.SettleInstrument{ID: "rb", CalendarID: "SHFE", Calendar: cal, Rules: inst.Rules, ExpiryMS: expiry})
	x.advance("2024-03-04 10:00")
	x.f.fill("o1", "rb", ledger.Sell, rule.OffsetOpen, "3", "3500")
	x.e.ObserveBar("rb", x.ms("2024-03-04 15:00"), map[string]any{"close": 3490.0, "settle": 3495.0})
	cash := x.f.b.Cash("CNY").Available
	// day 1: short 3 lots marked at 3495: (3500 - 3495) x 10 x 3 = 150
	wantEvents(t, "day 1", x.advance("2024-03-04 21:00"), "MarkToMarket@03-04 15:00 3495", "RollDay@03-04 21:00 20240305")
	wantDec(t, "day 1 variation", x.f.b.Cash("CNY").Available.Sub(cash), "150")

	// expiry day: final settlement price 3480. The day's mark and the expiry are both due at 15:00; whichever
	// comes first, the account receives (3495 - 3480) x 10 x 3 = 450 in total and the position is gone.
	x.e.ObserveBar("rb", x.ms("2024-03-05 15:00"), map[string]any{"close": 3470.0, "settle": 3480.0})
	cash = x.f.b.Cash("CNY").Available
	got := x.advance("2024-03-05 15:00")
	if len(got) == 0 || got[len(got)-1] != "Expiry@03-05 15:00 3480" {
		t.Fatalf("expiry events = %q, want the expiry at the settlement price 3480 last", got)
	}
	wantDec(t, "expiry cash", x.f.b.Cash("CNY").Available.Sub(cash), "450")
	p := x.f.b.Position("rb")
	if p.Short.Total() != 0 || !p.Closed {
		t.Fatalf("position after expiry: short=%d closed=%v", p.Short.Total(), p.Closed)
	}
	wantDec(t, "realised over the life", p.Realized, "600")
	// terminal: later days roll, the contract is silent
	x.e.ObserveBar("rb", x.ms("2024-03-06 15:00"), map[string]any{"close": 3400.0})
	wantEvents(t, "after expiry", x.advance("2024-03-06 21:00"), "RollDay@03-05 21:00 20240306", "RollDay@03-06 21:00 20240307")

	// no price at all at expiry: skipped with a reason, the position stays
	inst2 := bookInstrument(t, "hc", "cn_future", rule.Spec{Symbol: "hc2403", Asset: "future", Kind: rule.KindFuture, Product: "hc",
		Quote: "CNY", Settle: "CNY", Multiplier: 10, Tick: 1, Delivery: "cash"}, 2, func(is *ledger.InstrumentSpec) { is.Calendar, is.ExpiryMS = "SHFE", x.ms("2024-03-08 15:00") })
	if err := x.f.b.Register(inst2); err != nil {
		t.Fatal(err)
	}
	x.e.Track(ledger.SettleInstrument{ID: "hc", CalendarID: "SHFE", Calendar: cal, Rules: inst2.Rules, ExpiryMS: inst2.ExpiryMS})
	x.f.fill("o2", "hc", ledger.Buy, rule.OffsetOpen, "1", "3000")
	x.skips = nil
	x.advance("2024-03-08 15:00")
	if x.f.b.Position("hc").Long.Total() != 1 {
		t.Fatal("a contract without a final settlement price was cashed out")
	}
	found := false
	for _, s := range x.skips {
		found = found || s == "Expiry hc: no final settlement price"
	}
	if !found {
		t.Fatalf("skips = %q, want the expiry reported", x.skips)
	}
}


// AdvanceFunding settles the funding of one instrument ahead of the settlement clock (a fill dated inside a
// bar): only that instrument's funding events due by then are emitted, in time order and once; the other
// instrument's funding and the calendar events keep waiting for Advance.
func TestSettleEmitterAdvanceFundingOneInstrument(t *testing.T) {
	spec := func(symbol, base string) rule.Spec {
		return rule.Spec{Symbol: symbol, Asset: "crypto", Kind: rule.KindPerp, Base: base, Quote: "USDT", Settle: "USDT",
			Multiplier: 1, QtyStep: 0.001, Tick: 0.1}
	}
	cal := func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" }
	btc := bookInstrument(t, "btc", "crypto", spec("BTC/USDT:USDT", "BTC"), 8, cal)
	eth := bookInstrument(t, "eth", "crypto", spec("ETH/USDT:USDT", "ETH"), 8, cal)
	x := newEmitterFixture(t, "USDT", "UTC", btc, eth)
	x.f.deposit("USDT", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "btc", CalendarID: "24x7", Rules: btc.Rules})
	x.e.Track(ledger.SettleInstrument{ID: "eth", CalendarID: "24x7", Rules: eth.Rules})
	x.advance("2024-03-04 00:00")
	x.f.fill("o1", "btc", ledger.Buy, rule.OffsetOpen, "2", "50000")
	x.f.fill("o2", "eth", ledger.Buy, rule.OffsetOpen, "10", "3000")
	x.e.ObservePrice("btc", x.ms("2024-03-04 00:00"), 50000)
	x.e.ObservePrice("eth", x.ms("2024-03-04 00:00"), 3000)
	x.events, x.applied = nil, nil

	x.e.ObserveFunding("btc", x.ms("2024-03-04 16:00"), 0.0002, 0)
	x.e.ObserveFunding("eth", x.ms("2024-03-04 08:00"), 0.0001, 0)
	x.e.ObserveFunding("btc", x.ms("2024-03-04 08:00")+7, 0.0001, 0) // venue jitter after the nominal time
	x.e.ObserveFunding("btc", x.ms("2024-03-05 00:00"), 0.0004, 0)
	cash := x.f.b.Cash("USDT").Available

	// a fill of btc dated 12:00: its 08:00 settlement only
	if err := x.e.AdvanceFunding("btc", x.ms("2024-03-04 12:00"), x.Emit); err != nil {
		t.Fatal(err)
	}
	if len(x.events) != 1 || x.events[0].Instrument != "btc" || x.events[0].AtMS != x.ms("2024-03-04 08:00")+7 {
		t.Fatalf("events = %+v, want the btc settlement of 08:00", x.events)
	}
	// 2 x 50000 x 0.0001
	wantDec(t, "cash after btc 08:00", x.f.b.Cash("USDT").Available, cash.Sub(bd("10")).String())
	// nothing more is due for btc; a second call emits nothing
	if err := x.e.AdvanceFunding("btc", x.ms("2024-03-04 12:00"), x.Emit); err != nil || len(x.events) != 1 {
		t.Fatalf("second call: events=%d err=%v", len(x.events), err)
	}
	// the clock then emits what is left in time order: eth 08:00 (kept queued), btc 16:00
	x.events = nil
	wantEvents(t, "advance", x.advance("2024-03-04 16:00"), "Funding@03-04 08:00", "Funding@03-04 16:00")
	if x.events[0].Instrument != "eth" || x.events[1].Instrument != "btc" {
		t.Fatalf("instruments = %s, %s, want eth then btc", x.events[0].Instrument, x.events[1].Instrument)
	}
	// 10 x 3000 x 0.0001 + 2 x 50000 x 0.0002
	wantDec(t, "cash after advance", x.f.b.Cash("USDT").Available, cash.Sub(bd("33")).String())

	// a flat instrument is not charged: the position is closed before the settlement of 00:00 is reached
	x.f.fill("o3", "btc", ledger.Sell, rule.OffsetClose, "2", "50000")
	left := x.f.b.Cash("USDT").Available
	x.events = nil
	if err := x.e.AdvanceFunding("btc", x.ms("2024-03-05 00:00"), x.Emit); err != nil || len(x.events) != 0 {
		t.Fatalf("flat: events=%d err=%v", len(x.events), err)
	}
	wantDec(t, "cash flat", x.f.b.Cash("USDT").Available, left.String())
}
