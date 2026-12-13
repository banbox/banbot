package venue

import (
	"fmt"
	"math/rand"
	"strconv"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/rule"
)


// The incremental Value must equal ValueFull after every kind of change: fills (also refused ones, which roll
// back), funding, swap, split, expiry, mark moves and gaps, FX moves and gaps, valuation time, re-registration.

type vaWorld struct {
	t       *testing.T
	rng     *rand.Rand
	b       *ledger.Book
	marks   ledger.MarkTable
	fx      ledger.FXTable
	insts   []ledger.Instrument
	perps   []string
	forex   []string
	stocks  []string
	options []string
	bonds   []string
	n       int
	nowMS   int64
}


var vaCurrencies = []string{"EUR", "JPY", "GBP", "CHF", "CAD", "USDT", "BTC"}


func vaTreasury(t testing.TB, id string) ledger.Instrument {
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: utcMS(t, "2023-07-15 00:00"), MaturityMS: utcMS(t, "2030-01-15 00:00"),
		DayCount: "ACT/ACT", QtyUnit: ledger.BondQtyFace}
	return bookInstrument(t, id, "bond", rule.Spec{Symbol: id, Scope: "otc", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.001, QtyStep: 1, QtyUnit: "face", Accrued: rule.Yes}, 2, func(is *ledger.InstrumentSpec) { is.Bond, is.Calendar = terms, ledgerDay })
}


func newVAWorld(t *testing.T, seed int64, perps, forex, stocks int) *vaWorld {
	w := &vaWorld{t: t, rng: rand.New(rand.NewSource(seed)), marks: ledger.MarkTable{}, fx: ledger.FXTable{}, nowMS: utcMS(t, "2024-03-01 00:00")}
	b, err := ledger.NewBook(ledger.BookOptions{Base: "USD", NoDedup: true})
	if err != nil {
		t.Fatal(err)
	}
	b.TrackMarks()
	w.b = b
	add := func(inst ledger.Instrument) {
		w.insts = append(w.insts, inst)
		if err := b.Register(inst); err != nil {
			t.Fatal(err)
		}
		w.marks[inst.ID] = w.price(inst.ID)
	}
	for i := 0; i < perps; i++ {
		id := "P" + strconv.Itoa(i)
		if i%3 == 2 {
			add(bookInstrument(t, id, "crypto", rule.Spec{Symbol: "BTC/USD:BTC", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USD", Settle: "BTC", Inverse: true, Multiplier: 100, QtyStep: 1, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}, 8, nil))
		} else {
			add(bookInstrument(t, id, "crypto", rule.Spec{Symbol: "BTC/USDT:USDT", Scope: "binance", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1, Taker: 0.0005, Maker: 0.0002}, 8, nil))
		}
		w.perps = append(w.perps, id)
	}
	for i := 0; i < forex; i++ {
		id := "F" + strconv.Itoa(i)
		quote := vaCurrencies[i%5]
		add(bookInstrument(t, id, "forex", rule.Spec{Symbol: "EUR/" + quote, Scope: "oanda", Asset: "forex", Kind: rule.KindSpot, Base: "EUR", Quote: quote, QtyStep: 1000, Tick: 0.00001}, 2, nil))
		w.forex = append(w.forex, id)
	}
	for i := 0; i < stocks; i++ {
		id := "S" + strconv.Itoa(i)
		add(bookInstrument(t, id, "us_stock", rule.Spec{Symbol: id, Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD", Settle: "USD", Tick: 0.01, QtyStep: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = ledgerDay }))
		w.stocks = append(w.stocks, id)
	}
	under := "S0"
	if stocks > 0 {
		for _, right := range []string{"call", "put"} {
			opt := &ledger.EuropeanOption{UnderlyingID: under, Right: right, Strike: bd("100"), ExpiryMS: utcMS(t, "2024-03-15 20:00"), Exercise: ledger.ExerciseEuropean, Delivery: ledger.DeliveryCash}
			id := "O-" + right
			add(bookInstrument(t, id, "us_stock", rule.Spec{Symbol: id, Scope: "XNAS", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
				Multiplier: 100, Tick: 0.01, QtyStep: 1, Delivery: opt.Delivery, Exercise: opt.Exercise},
				2, func(is *ledger.InstrumentSpec) { is.Option, is.Calendar, is.ExpiryMS = opt, ledgerDay, opt.ExpiryMS }))
			w.options = append(w.options, id)
		}
	}
	for i := 0; i < 2; i++ {
		id := "B" + strconv.Itoa(i)
		add(vaTreasury(t, id))
		w.bonds = append(w.bonds, id)
	}
	for _, c := range append([]string{"USD"}, vaCurrencies...) {
		if _, err := b.Apply(ledger.BookEvent{ID: "dep-" + c, Kind: ledger.EventDeposit, Currency: c, Amount: bd("1000000000")}); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range vaCurrencies {
		w.fx[c+"/USD"] = w.rate(c)
	}
	return w
}


func (w *vaWorld) price(id string) dnum.Dec {
	base := 100.0
	switch id[0] {
	case 'P':
		base = 30000
	case 'F':
		base = 1.1
	case 'B':
		base = 99
	case 'O':
		base = 3
	}
	return dnum.NewFromFloat(base * (0.8 + 0.4*w.rng.Float64())).Round(5)
}


func (w *vaWorld) rate(c string) dnum.Dec {
	switch c {
	case "JPY":
		return dnum.NewFromFloat(0.0067 * (0.9 + 0.2*w.rng.Float64())).Round(8)
	case "BTC":
		return dnum.NewFromFloat(60000 * (0.9 + 0.2*w.rng.Float64())).Round(2)
	}
	return dnum.NewFromFloat(1.1 * (0.9 + 0.2*w.rng.Float64())).Round(6)
}


func (w *vaWorld) pick(list []string) string { return list[w.rng.Intn(len(list))] }


func (w *vaWorld) id(prefix string) string {
	w.n++
	return prefix + strconv.Itoa(w.n)
}


func (w *vaWorld) all() []string {
	var out []string
	for _, in := range w.insts {
		out = append(out, in.ID)
	}
	return out
}


func (w *vaWorld) step() string {
	r := w.rng.Intn(100)
	ids := w.all()
	switch {
	case r < 30: // a fill, possibly refused (rolled back)
		id := w.pick(ids)
		side := ledger.Buy
		if w.rng.Intn(2) == 0 {
			side = ledger.Sell
		}
		steps := int64(1 + w.rng.Intn(5))
		inst, _ := w.b.Instrument(id)
		if inst.QuantityStep.IsPositive() && inst.QuantityStep.LessThan(dnum.NewFromInt(1)) {
			steps *= 1000
		}
		_, err := w.b.ApplyTrade(ledger.Trade{ID: w.id("t"), OrderID: w.id("o"), Instrument: id, Side: side, Steps: steps, Price: w.marks[id], AtMS: w.nowMS})
		return fmt.Sprintf("trade %s %v %d err=%v", id, side, steps, err)
	case r < 55: // a mark moves (or disappears, or comes back)
		id := w.pick(ids)
		switch w.rng.Intn(10) {
		case 0:
			delete(w.marks, id)
		default:
			w.marks[id] = w.price(id)
		}
		w.b.MarkMoved(id)
		return "mark " + id
	case r < 62: // FX moves or has a gap: no notification
		c := w.pick(vaCurrencies)
		if w.rng.Intn(8) == 0 {
			delete(w.fx, c+"/USD")
		} else {
			w.fx[c+"/USD"] = w.rate(c)
		}
		return "fx " + c
	case r < 68 && len(w.perps) > 0:
		id := w.pick(w.perps)
		_, err := w.b.Apply(ledger.BookEvent{ID: w.id("fund"), Kind: ledger.EventFunding, Instrument: id, AtMS: w.nowMS, Rate: bd("0.0001"), Price: w.marks[id]})
		return fmt.Sprintf("funding %s %v", id, err)
	case r < 73 && len(w.forex) > 0:
		id := w.pick(w.forex)
		_, err := w.b.Apply(ledger.BookEvent{ID: w.id("swap"), Kind: ledger.EventSwap, Instrument: id, AtMS: w.nowMS, PerUnit: bd("-0.00001"), PerUnitShort: bd("0.000004")})
		return fmt.Sprintf("swap %s %v", id, err)
	case r < 77 && len(w.stocks) > 0:
		id := w.pick(w.stocks)
		_, err := w.b.Apply(ledger.BookEvent{ID: w.id("split"), Kind: ledger.EventSplit, Instrument: id, AtMS: w.nowMS, Ratio: bd("2"), Price: w.marks[id]})
		w.marks[id] = w.marks[id].Div(bd("2"))
		w.b.MarkMoved(id)
		return fmt.Sprintf("split %s %v", id, err)
	case r < 80 && len(w.options) > 0:
		id := w.pick(w.options)
		_, err := w.b.Apply(ledger.BookEvent{ID: w.id("exp"), Kind: ledger.EventExpiry, Instrument: id, AtMS: w.nowMS, Price: w.marks["S0"]})
		return fmt.Sprintf("expiry %s %v", id, err)
	case r < 86: // the valuation time of the bonds
		w.nowMS += int64(w.rng.Intn(3*24*3600)) * 1000
		w.b.SetValuationTime(w.nowMS)
		return "time"
	case r < 88:
		id := w.pick(ids)
		inst, _ := w.b.Instrument(id)
		held := w.b.Holds(id)
		err := w.b.Register(inst)
		return fmt.Sprintf("register %s held=%v %v", id, held, err)
	case r < 91:
		c := w.pick(vaCurrencies)
		_, err := w.b.Apply(ledger.BookEvent{ID: w.id("conv"), Kind: ledger.EventConvert, Currency: "USD", ToCurrency: c, Amount: bd("1000"), Rate: bd("0.9")})
		return fmt.Sprintf("convert %s %v", c, err)
	default: // a plain read: nothing changed
		return "read"
	}
}


func (w *vaWorld) check(what string) {
	w.t.Helper()
	got, gerr := w.b.Value(w.marks, w.fx)
	want, werr := w.b.ValueFull(w.marks, w.fx)
	if (gerr == nil) != (werr == nil) {
		w.t.Fatalf("%s: errors differ: tracked %v full %v", what, gerr, werr)
	}
	if gerr != nil {
		return
	}
	if diff := ledger.DiffValues(got, want); diff != "" {
		w.t.Fatalf("%s: tracked != full: %s", what, diff)
	}
}


func TestBookValueIncrementalMatchesFull(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			w := newVAWorld(t, seed, 12, 12, 12)
			w.check("initial")
			var unavailable, held int
			for n := 0; n < 4000; n++ {
				what := w.step()
				w.check(fmt.Sprintf("step %d %s", n, what))
				if v, _ := w.b.Value(w.marks, w.fx); !v.Available {
					unavailable++
				}
			}
			for _, id := range w.all() {
				if w.b.Holds(id) {
					held++
				}
			}
			if held < 5 || unavailable == 4000 || unavailable == 0 {
				t.Fatalf("workload not exercising: held=%d unavailable=%d", held, unavailable)
			}
		})
	}
}


// With every mark and rate present the value is available, and a mark move with a notification is seen.
func TestBookValueIncrementalSeesMarkAndPositionChanges(t *testing.T) {
	w := newVAWorld(t, 99, 4, 4, 4)
	for _, id := range w.all() {
		w.marks[id] = w.price(id)
	}
	for _, c := range vaCurrencies {
		w.fx[c+"/USD"] = w.rate(c)
	}
	if _, err := w.b.ApplyTrade(ledger.Trade{ID: "a", Instrument: "S1", Side: ledger.Buy, Steps: 10, Price: bd("50")}); err != nil {
		t.Fatal(err)
	}
	w.marks["S1"] = bd("50")
	w.b.MarkMoved("S1")
	v1, _ := w.b.Value(w.marks, w.fx)
	w.marks["S1"] = bd("60")
	w.b.MarkMoved("S1")
	v2, _ := w.b.Value(w.marks, w.fx)
	if !v1.Available || !v2.Available || !v2.Unrealized.Sub(v1.Unrealized).Equal(bd("100")) {
		t.Fatalf("unrealized %s -> %s", v1.Unrealized, v2.Unrealized)
	}
	w.check("end")
}


// Never partial: an unavailable value carries no amounts and lists what is missing, like the full one.
func TestBookValueIncrementalMissingInputs(t *testing.T) {
	w := newVAWorld(t, 5, 3, 3, 3)
	for _, id := range w.all() {
		w.marks[id] = w.price(id)
	}
	for _, c := range vaCurrencies {
		w.fx[c+"/USD"] = w.rate(c)
	}
	for _, id := range []string{"F0", "F1", "F2"} {
		if w.b.Holds(id) {
			continue
		}
		if _, err := w.b.ApplyTrade(ledger.Trade{ID: "t" + id, Instrument: id, Side: ledger.Buy, Steps: 1000, Price: w.marks[id]}); err != nil {
			t.Fatal(id, err)
		}
	}
	w.check("held")
	delete(w.marks, "F0")
	w.b.MarkMoved("F0")
	w.check("mark gap")
	if v, _ := w.b.Value(w.marks, w.fx); v.Available || len(v.MissingMarks) != 1 {
		t.Fatalf("%+v", v)
	}
	w.marks["F0"] = bd("1.1")
	w.b.MarkMoved("F0")
	delete(w.fx, "EUR/USD")
	w.check("rate gap")
	if v, _ := w.b.Value(w.marks, w.fx); v.Available || len(v.MissingRates) == 0 {
		t.Fatalf("%+v", v)
	}
	w.fx["EUR/USD"] = bd("1.1")
	w.check("restored")
	if v, _ := w.b.Value(w.marks, w.fx); !v.Available {
		t.Fatalf("%+v", v)
	}
}
