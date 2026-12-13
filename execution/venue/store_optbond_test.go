package venue

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/rule"
)


// A store account carrying bonds and options: the same events as the in-memory Book (the oracle), attributed to
// the strategy lots, persisted so that a restart at any point applies each exactly once.

type obWorld struct {
	t      *testing.T
	memory bool
	path   string
	key    ledger.AccountKey
	s      *store.Store
	reg    *account.AccountRegistry
	h      *account.AccountHandle
	insts  []ledger.Instrument
	cal    *calendar.Calendar
	ny     *time.Location
	seq    int64
}


func newOBWorld(t *testing.T, memory bool, insts ...ledger.Instrument) *obWorld {
	t.Helper()
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := calendar.NewFromTemplates(calendar.TemplateSpec{TZ: "America/New_York", From: 20240101, To: 20241231,
		Sessions: []calendar.Template{{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 16 * 60}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := &obWorld{t: t, memory: memory, key: ledger.AccountKey{VenueSessionIdentity: "paper", Account: "optbond", SettlementDomain: "USD"}, insts: insts, cal: cal, ny: ny}
	w.path = filepath.Join(t.TempDir(), "execution.db")
	w.Open()
	t.Cleanup(func() { w.close() })
	return w
}


func (w *obWorld) Open() {
	var err error
	if w.memory {
		w.s, err = store.NewMemoryStore(w.key)
	} else {
		w.s, err = store.OpenStore(w.path, w.key)
	}
	if err != nil {
		w.t.Fatal(err)
	}
	w.s.Env().BindMark("AAPL", func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		return ledger.VisibleQuote{Bid: bd("100"), Ask: bd("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 1000}, nil
	})
	w.s.Env().SetCalendars(func(id string) (*calendar.Calendar, bool) { return w.cal, id == "XNYS" })
	if err := w.s.BindInstruments(w.insts...); err != nil {
		w.t.Fatal(err)
	}
	w.reg = &account.AccountRegistry{}
	if w.h, err = w.reg.Acquire(w.key); err != nil {
		w.t.Fatal(err)
	}
}


func (w *obWorld) close() {
	if w.s != nil {
		w.reg.Close()
		w.s.Close()
		w.s = nil
	}
}


// restart reopens the SQLite store (a memory store has no second life).
func (w *obWorld) restart() {
	if w.memory {
		return
	}
	w.close()
	w.Open()
}


func (w *obWorld) fund() {
	w.t.Helper()
	ctx := context.Background()
	for _, e := range []ledger.CashEvent{
		{ID: "initial", Kind: ledger.Reconciliation, AccountDelta: bd("500000"), Postings: []ledger.CashPosting{{Amount: bd("500000")}}},
		{ID: "capital", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Strategy: "a", Amount: bd("200000")}, {Strategy: "b", Amount: bd("200000")}, {Amount: bd("-400000")}}},
	} {
		if _, err := w.s.ApplyCashEvent(ctx, e); err != nil {
			w.t.Fatal(err)
		}
	}
}


func (w *obWorld) ms(at string) int64 {
	w.t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", at, w.ny)
	if err != nil {
		w.t.Fatal(err)
	}
	return v.UnixMilli()
}


// order prepares one order of the instrument split over strategies (steps per strategy, entry or exit).
func (w *obWorld) order(inst ledger.Instrument, side ledger.OrderSide, kind ledger.IntentKind, at string, price string, parts map[string]int64) (ledger.OrderIntent, int64, error) {
	w.t.Helper()
	ctx := context.Background()
	w.seq++
	id := fmt.Sprintf("ob-%d", w.seq)
	atMS := w.ms(at)
	plan := ledger.Plan{ID: "p" + id, Sequence: w.seq, DecisionMS: atMS, ExpiresMS: atMS + 1_000_000_000, Instruments: []ledger.Instrument{inst}}
	order := ledger.OrderIntent{ID: id, PlanID: plan.ID, Instrument: inst, Side: side, ReduceOnly: kind == ledger.ExitIntent,
		Observation: ledger.ExecutionObservation{Price: bd(price), AtMS: atMS, ValidUntilMS: atMS + 1_000_000_000, Bar: atMS}}
	names := make([]string, 0, len(parts))
	for name := range parts {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		intent := ledger.EligibleIntent{ID: ledger.VirtualIntentID(id + "-" + name), Account: w.key, Strategy: ledger.StrategyID(name), Lot: ledger.VirtualLotID("lot-" + name), Instrument: inst.ID,
			Kind: kind, Side: side, QuantitySteps: parts[name], State: ledger.Eligible, Conditions: ledger.IntentConditions{CreatedBar: atMS}}
		plan.Intents = append(plan.Intents, intent)
		order.Allocations = append(order.Allocations, ledger.FillAllocation{ID: name, IntentID: intent.ID, Strategy: intent.Strategy, Lot: intent.Lot, Side: side, Kind: kind, Steps: parts[name]})
		order.Steps += parts[name]
	}
	if err := w.s.SavePlan(ctx, plan); err != nil {
		w.t.Fatal(err)
	}
	return order, atMS, w.s.PrepareOrder(ctx, order, atMS)
}


// trade fills one order completely at price with the fee.
func (w *obWorld) Trade(inst ledger.Instrument, side ledger.OrderSide, kind ledger.IntentKind, at string, price, fee string, parts map[string]int64) {
	w.t.Helper()
	order, atMS, err := w.order(inst, side, kind, at, price, parts)
	if err != nil {
		w.t.Fatal(err)
	}
	if err := executorFor(w.s, w.h, &fakeExecutionAdapter{}).Send(order.ID, atMS); err != nil {
		w.t.Fatal(err)
	}
	if _, err := w.s.ApplyFill(context.Background(), ledger.FillReport{EventID: "fill-" + order.ID, OrderID: order.ID, Steps: order.Steps, Price: bd(price), Fee: bd(fee), AtMS: atMS}); err != nil {
		w.t.Fatal(err)
	}
}


func (w *obWorld) event(ev ledger.BookEvent, wantApplied bool) {
	w.t.Helper()
	applied, err := w.s.ApplyBookEvent(context.Background(), ev)
	if err != nil {
		w.t.Fatalf("%s %s: %v", ev.Kind, ev.ID, err)
	}
	if applied != wantApplied {
		w.t.Fatalf("%s %s applied=%v, want %v", ev.Kind, ev.ID, applied, wantApplied)
	}
}


type obState struct {
	account, unassigned dnum.Dec
	strategy            map[ledger.StrategyID]dnum.Dec
	lots                map[string]string // "strategy/lot" -> steps accrued income
	book                dnum.Dec
}


func (w *obWorld) state() obState {
	w.t.Helper()
	snap, err := w.s.Snapshot(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	st := obState{account: snap.AccountSettledCash, unassigned: snap.UnassignedCash, strategy: map[ledger.StrategyID]dnum.Dec{}, lots: map[string]string{}}
	for k, v := range snap.StrategyCash() {
		st.strategy[k] = v
	}
	for _, l := range snap.Lots {
		st.lots[fmt.Sprintf("%s/%s", l.Strategy, l.ID)] = fmt.Sprintf("%d %s %s %s", l.SignedSteps, l.CostBasis, l.Accrued, l.RealizedPnL)
	}
	if err := w.s.BookView(context.Background(), func(b *ledger.Book) error {
		st.book = b.Cash("USD").Total()
		return nil
	}); err != nil {
		w.t.Fatal(err)
	}
	return st
}


func (w *obWorld) sameAs(want obState) {
	w.t.Helper()
	got := w.state()
	if !got.account.Equal(want.account) || !got.unassigned.Equal(want.unassigned) || !got.book.Equal(want.book) || fmt.Sprint(got.strategy) != fmt.Sprint(want.strategy) || fmt.Sprint(got.lots) != fmt.Sprint(want.lots) {
		w.t.Fatalf("state changed:\n got %+v\nwant %+v", got, want)
	}
	if !got.book.Equal(got.account) {
		w.t.Fatalf("the Book cash %s differs from the account cash %s", got.book, got.account)
	}
}


func obNote(t *testing.T, ny *time.Location, patch *rule.Patch) ledger.Instrument {
	at := func(s string) int64 {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, ny)
		if err != nil {
			t.Fatal(err)
		}
		return v.UnixMilli()
	}
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: at("2023-02-15 00:00"), MaturityMS: at("2024-08-15 00:00"), DayCount: "ACT/ACT",
		QtyUnit: ledger.BondQtyFace, Zone: "America/New_York"}
	return bookInstrument(t, "UST4-2024", "bond", rule.Spec{Symbol: "UST4-2024", Scope: "otc", Asset: "bond", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.001, QtyStep: 1, QtyUnit: "face", Accrued: rule.Yes, Override: patch}, 2, func(is *ledger.InstrumentSpec) { is.Bond, is.Calendar = terms, "XNYS" })
}


// stages runs a sequence of steps; after each one the store is restarted (SQLite) and compared with its state
// before, and every event applied so far is replayed: each must be absorbed (applied=false) without a change.
type obStage struct {
	name  string
	run   func()
	check func(st obState)
}


func (w *obWorld) stages(done *[]ledger.BookEvent, steps []obStage) {
	for _, step := range steps {
		step.run()
		st := w.state()
		if step.check != nil {
			step.check(st)
		}
		w.restart()
		w.sameAs(st)
		for _, ev := range *done {
			w.event(ev, false)
		}
		w.sameAs(st)
		w.restart()
		w.sameAs(st)
	}
}


func decEq(t *testing.T, what string, got dnum.Dec, want string) {
	t.Helper()
	if !got.Equal(bd(want)) {
		t.Fatalf("%s = %s, want %s", what, got, want)
	}
}


// The note of the back-test scenario (biz TestScenarioBondCarryCouponAndRedemption) on the store: bought for
// USD 100,000 face at 99.50 by two strategies (60/40), accrued 197.80 to the T+1 settlement date, the coupon
// declared at its record date and paid at the pay date, the redemption at par. The account cash equals the
// in-memory Book's to the cent, each strategy gets its share, and a restart anywhere changes nothing.
func TestStoreBondLifecycleMatchesBookAndSurvivesRestart(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		ny, _ := time.LoadLocation("America/New_York")
		note := obNote(t, ny, nil)
		w := newOBWorld(t, memory, note)
		oracle, err := ledger.NewBook(ledger.BookOptions{Base: "USD"})
		if err != nil {
			t.Fatal(err)
		}
		if err := oracle.Register(note); err != nil {
			t.Fatal(err)
		}
		var done []ledger.BookEvent
		coupon := ledger.BookEvent{ID: "cpn", Kind: ledger.EventCoupon, Instrument: note.ID, AtMS: w.ms("2024-08-08 00:00"), PayAtMS: w.ms("2024-08-15 00:00"), PerUnit: bd("0.02")}
		pay := ledger.BookEvent{ID: "cpn-pay", Kind: ledger.EventCouponPay, Instrument: note.ID, AtMS: w.ms("2024-08-15 00:00"), Ref: coupon.ID}
		redeem := ledger.BookEvent{ID: "redeem", Kind: ledger.EventRedeem, Instrument: note.ID, AtMS: w.ms("2024-08-15 00:00"), Price: bd("100")}
		apply := func(ev ledger.BookEvent) func() {
			return func() {
				w.event(ev, true)
				done = append(done, ev)
				if _, err := oracle.Apply(ev); err != nil {
					t.Fatal(err)
				}
			}
		}
		w.stages(&done, []obStage{
			{"fund", w.fund, nil},
			{"buy", func() {
				w.Trade(note, ledger.Buy, ledger.EntryIntent, "2024-03-01 10:00", "99.5", "5", map[string]int64{"a": 60000, "b": 40000})
				if _, err := oracle.Apply(ledger.BookEvent{ID: "d", Kind: ledger.EventDeposit, Currency: "USD", Amount: bd("500000")}); err != nil {
					t.Fatal(err)
				}
				if _, err := oracle.ApplyTrade(ledger.Trade{ID: "t", Instrument: note.ID, Side: ledger.Buy, Steps: 100000, Price: bd("99.5"), Accrued: bd("197.80"),
					Fee: &ledger.FeeBreakdown{Currency: "USD", Total: bd("5"), Commission: bd("5")}, AtMS: w.ms("2024-03-01 10:00")}); err != nil {
					t.Fatal(err)
				}
			}, func(st obState) {
				// clean 99,500 + accrued 197.80 + fee 5 (60/40: 3 + 2)
				decEq(t, "account cash", st.account, "400297.20")
				decEq(t, "strategy a", st.strategy["a"], "140178.32")
				decEq(t, "strategy b", st.strategy["b"], "160118.88")
				decEq(t, "unassigned", st.unassigned, "100000")
			}},
			{"coupon declared at the record date", apply(coupon), func(st obState) {
				decEq(t, "no cash before the pay date", st.account, "400297.20")
			}},
			{"coupon paid", apply(pay), func(st obState) {
				decEq(t, "account cash", st.account, "402297.20")
				decEq(t, "strategy a", st.strategy["a"], "141378.32")
				decEq(t, "strategy b", st.strategy["b"], "160918.88")
			}},
			{"redemption", apply(redeem), func(st obState) {
				decEq(t, "account cash", st.account, "502297.20")
				decEq(t, "strategy a", st.strategy["a"], "201378.32")
				decEq(t, "strategy b", st.strategy["b"], "200918.88")
				decEq(t, "unassigned", st.unassigned, "100000")
				if !st.account.Equal(oracle.Cash("USD").Total()) {
					t.Fatalf("Book oracle cash %s", oracle.Cash("USD").Total())
				}
			}},
		})
		// the matured note accepts no further activity
		if err := w.s.PrepareOrder(context.Background(), ledger.OrderIntent{ID: "late", PlanID: "p", Instrument: note, Side: ledger.Buy, Steps: 1000,
			Observation: ledger.ExecutionObservation{Price: bd("100"), AtMS: w.ms("2024-08-16 10:00"), ValidUntilMS: w.ms("2024-08-17 10:00")}}, w.ms("2024-08-16 10:00")); err == nil {
			t.Fatal("a redeemed note accepted an order")
		}
		if ok, err := w.s.PositionSettled(context.Background(), note); err != nil || !ok {
			t.Fatalf("PositionSettled: %v %v", ok, err)
		}
	})
}


func obUnderlying(t *testing.T) ledger.Instrument {
	return bookInstrument(t, "AAPL", "us_stock", rule.Spec{Symbol: "AAPL", Scope: "XNAS", Asset: "stock", Kind: rule.KindSpot, Quote: "USD", Settle: "USD",
		Tick: 0.01, QtyStep: 1}, 2, func(is *ledger.InstrumentSpec) { is.Calendar = "XNYS" })
}


func obOption(t *testing.T, w *obWorld, profile, right string, delivery string, patch *rule.Patch) ledger.Instrument {
	expiry := w.ms("2024-06-14 16:00")
	opt := &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: right, Strike: bd("100"), ExpiryMS: expiry, Exercise: ledger.ExerciseEuropean, Delivery: delivery}
	return bookInstrument(t, "AAPL-"+right, profile, rule.Spec{Symbol: "AAPL-" + right, Scope: "XNAS", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
		Multiplier: 100, Tick: 0.01, QtyStep: 1, Delivery: delivery, Exercise: ledger.ExerciseEuropean, ShortSell: rule.Yes, Override: patch}, 2,
		func(is *ledger.InstrumentSpec) { is.Option, is.Calendar, is.ExpiryMS = opt, "XNYS", expiry })
}


func obWorldWithOption(t *testing.T, memory bool, delivery string, patch *rule.Patch) (*obWorld, ledger.Instrument, ledger.Instrument) {
	// the option needs the world's clock for its expiry: build a throwaway world to read it
	probe := newOBWorld(t, true)
	probe.close()
	under := obUnderlying(t)
	option := obOption(t, probe, "us_stock", "call", delivery, patch)
	w := newOBWorld(t, memory, under, option)
	return w, under, option
}


func obOracle(t *testing.T, insts ...ledger.Instrument) *ledger.Book {
	b, err := ledger.NewBook(ledger.BookOptions{Base: "USD"})
	if err != nil {
		t.Fatal(err)
	}
	for _, inst := range insts {
		if err := b.Register(inst); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.Apply(ledger.BookEvent{ID: "d", Kind: ledger.EventDeposit, Currency: "USD", Amount: bd("500000")}); err != nil {
		t.Fatal(err)
	}
	return b
}


func obFee(total string) *ledger.FeeBreakdown {
	return &ledger.FeeBreakdown{Currency: "USD", Total: bd(total), Commission: bd(total)}
}


// A short option is admitted only with a margin: the venue's amount or the rule set's model, the underlying's
// price to apply it to, and the cash to cover it. Refusals are typed OrderRejections.
func TestStoreShortOptionAdmission(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		w, _, option := obWorldWithOption(t, memory, ledger.DeliveryCash, nil)
		w.fund()
		code := func(err error) string {
			var rej *ledger.OrderRejection
			if !errors.As(err, &rej) {
				t.Fatalf("not a typed rejection: %v", err)
			}
			return rej.Code
		}
		// 1 contract at 2.00 on S=100, K=100: margin 2 + max(20-0, 10) = 22 x 100 = 2,200 - premium 200
		if _, _, err := w.order(option, ledger.Sell, ledger.EntryIntent, "2024-06-10 10:00", "2", map[string]int64{"b": 1}); err != nil {
			t.Fatalf("a covered short call is admitted: %v", err)
		}
		if _, _, err := w.order(option, ledger.Sell, ledger.EntryIntent, "2024-06-10 10:01", "2", map[string]int64{"b": 1000}); code(err) != ledger.RejectInsufficientFunds {
			t.Fatalf("margin beyond the cash: %v", err)
		}
		// buying needs no margin
		if _, _, err := w.order(option, ledger.Buy, ledger.EntryIntent, "2024-06-10 10:02", "2", map[string]int64{"a": 1}); err != nil {
			t.Fatal(err)
		}
		// no underlying price
		w.s.Env().UnbindMark("AAPL")
		if _, _, err := w.order(option, ledger.Sell, ledger.EntryIntent, "2024-06-10 10:03", "2", map[string]int64{"b": 1}); code(err) != ledger.RejectUnderlyingUnavailable {
			t.Fatalf("underlying price unknown: %v", err)
		}
		// a profile without an option margin model
		cn := bookInstrument(t, "CN-C", "cn_stock", rule.Spec{Symbol: "CN-C", Scope: "XSHG", Asset: "stock", Kind: rule.KindOption, Quote: "USD", Settle: "USD",
			Multiplier: 10000, Tick: 0.0001, QtyStep: 1, ShortSell: rule.Yes, Override: mustPatch(t, `{sizing: {lot: 1, odd_lot: any}}`)}, 4, func(is *ledger.InstrumentSpec) {
			is.Calendar = "XNYS"
			is.Option = &ledger.EuropeanOption{UnderlyingID: "AAPL", Right: "call", Strike: bd("5"), ExpiryMS: w.ms("2024-06-14 16:00")}
		})
		if err := w.s.BindInstruments(cn); err != nil {
			t.Fatal(err)
		}
		if _, _, err := w.order(cn, ledger.Sell, ledger.EntryIntent, "2024-06-10 10:04", "0.2", map[string]int64{"b": 1}); code(err) != ledger.RejectNoMarginModel {
			t.Fatalf("no margin model: %v", err)
		}
	})
}


// Long and short lots of one call, closed or exercised at expiry: every lot realises its own basis, the account
// cash equals the in-memory Book's, and a restart at any point applies each event once.
func TestStoreOptionEventsMatchBookAndSurviveRestart(t *testing.T) {
	type tc struct {
		name     string
		delivery string
		patch    *rule.Patch
		event    func(w *obWorld, option ledger.Instrument) ledger.BookEvent
		a, b     string // strategy cash after
		account  string
		lots     map[string]string
		longOnly bool // b writes nothing: a short call cannot deliver shares it does not own
	}
	exercise := mustPatch(t, `{settlement: {exercise_policy: exercise}}`)
	cases := []tc{
		// physical, auto close at the last option price 11.00: a +2,200, b -1,100
		{"expiry close", ledger.DeliveryPhysical, nil, func(w *obWorld, o ledger.Instrument) ledger.BookEvent {
			return ledger.BookEvent{ID: "expclose", Kind: ledger.EventExpiryClose, Instrument: o.ID, AtMS: o.Option.ExpiryMS, Price: bd("11")}
		}, "201498.70", "199248.99", "500747.69", nil, false},
		// physical, exercised into the underlying at the fixing 110: a pays 20,000 for 200 shares, b is assigned
		// and delivers 100 shares for 10,000
		{"exercise and assignment", ledger.DeliveryPhysical, exercise, func(w *obWorld, o ledger.Instrument) ledger.BookEvent {
			return ledger.BookEvent{ID: "exercise", Kind: ledger.EventExercise, Instrument: o.ID, AtMS: o.Option.ExpiryMS, Price: bd("110")}
		}, "179298.70", "200000", "479298.70", map[string]string{"a/delivery:AAPL-call": "200"}, true},
		// cash delivery: intrinsic 10 x 100: a +2,000, b -1,000 (no margin stress bound declared)
		{"cash expiry", ledger.DeliveryCash, nil, func(w *obWorld, o ledger.Instrument) ledger.BookEvent {
			return ledger.BookEvent{ID: "expiry", Kind: ledger.EventExpiry, Instrument: o.ID, AtMS: o.Option.ExpiryMS, Price: bd("110")}
		}, "201298.70", "199348.99", "500647.69", nil, false},
	}
	for _, c := range cases {
		eachBackend(t, func(t *testing.T, memory bool) {
			t.Run(c.name, func(t *testing.T) {
				w, under, option := obWorldWithOption(t, memory, c.delivery, c.patch)
				oracle := obOracle(t, under, option)
				var done []ledger.BookEvent
				ev := c.event(w, option)
				w.stages(&done, []obStage{
					{"fund", w.fund, nil},
					{"a buys 2, b sells 1", func() {
						w.Trade(option, ledger.Buy, ledger.EntryIntent, "2024-06-10 10:00", "3.5", "1.3", map[string]int64{"a": 2})
						trades := []ledger.Trade{{ID: "t1", Instrument: option.ID, Side: ledger.Buy, Steps: 2, Price: bd("3.5"), Fee: obFee("1.3"), AtMS: w.ms("2024-06-10 10:00"), Venue: true}}
						if !c.longOnly {
							w.Trade(option, ledger.Sell, ledger.EntryIntent, "2024-06-10 10:05", "3.5", "1.01", map[string]int64{"b": 1})
							trades = append(trades, ledger.Trade{ID: "t2", Instrument: option.ID, Side: ledger.Sell, Steps: 1, Price: bd("3.5"), Fee: obFee("1.01"), AtMS: w.ms("2024-06-10 10:05"), Venue: true})
						}
						for _, tr := range trades {
							if _, err := oracle.ApplyTrade(tr); err != nil {
								t.Fatal(err)
							}
						}
					}, func(st obState) {
						// a: 200,000 - 700 - 1.30; b: 200,000 + 350 - 1.01; the account holds the net long 1
						decEq(t, "a", st.strategy["a"], "199298.70")
						if !c.longOnly {
							decEq(t, "b", st.strategy["b"], "200348.99")
							decEq(t, "account", st.account, "499647.69")
						}
					}},
					{c.name, func() {
						w.event(ev, true)
						done = append(done, ev)
						if _, err := oracle.Apply(ev); err != nil {
							t.Fatal(err)
						}
					}, func(st obState) {
						decEq(t, "a", st.strategy["a"], c.a)
						decEq(t, "b", st.strategy["b"], c.b)
						decEq(t, "account", st.account, c.account)
						decEq(t, "unassigned", st.unassigned, "100000")
						if !st.account.Equal(oracle.Cash("USD").Total()) {
							t.Fatalf("Book oracle cash %s, account %s", oracle.Cash("USD").Total(), st.account)
						}
						for lot, steps := range c.lots {
							if got := st.lots[lot]; len(got) < len(steps) || got[:len(steps)] != steps {
								t.Fatalf("lot %s = %q, want %s steps", lot, got, steps)
							}
						}
					}},
				})
				if ok, err := w.s.PositionSettled(context.Background(), option); err != nil || !ok {
					t.Fatalf("the settled option is reported settled: %v %v", ok, err)
				}
				if _, _, err := w.order(option, ledger.Buy, ledger.EntryIntent, "2024-06-14 16:30", "1", map[string]int64{"a": 1}); err == nil {
					t.Fatal("a settled option accepted an order")
				}
			})
		})
	}
}


// A venue that expired the option or redeemed the note while the engine was down: the venue's snapshot is the
// fact. ExplainVenueSettlement books the terminal event with the amount the cash proves, the account then
// reconciles, and the scheduled event arriving afterwards is dropped (ErrEventReused), never double counted.
func TestStoreExplainsVenueSideSettlement(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		ctx := context.Background()
		w, _, option := obWorldWithOption(t, memory, ledger.DeliveryCash, nil)
		w.fund()
		w.Trade(option, ledger.Buy, ledger.EntryIntent, "2024-06-10 10:00", "3.5", "1.3", map[string]int64{"a": 2})
		after := w.ms("2024-06-14 17:00")
		local := w.state()
		// unproven: the venue's cash is not a whole intrinsic value, nothing is booked
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("1999.99")), map[string]int64{}, after); err != nil || n != 0 {
			t.Fatalf("unproven amount: %d %v", n, err)
		}
		// the venue still holds it: not settled yet
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("2000")), map[string]int64{option.ID: 2}, after); err != nil || n != 0 {
			t.Fatalf("still held: %d %v", n, err)
		}
		w.sameAs(local)
		// before the expiry nothing is due
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("2000")), map[string]int64{}, w.ms("2024-06-14 15:00")); err != nil || n != 0 {
			t.Fatalf("not due: %d %v", n, err)
		}
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("2000")), map[string]int64{}, after); err != nil || n != 1 {
			t.Fatalf("intrinsic 10 x 100 x 2 contracts: %d %v", n, err)
		}
		got := w.state()
		decEq(t, "account", got.account, local.account.Add(bd("2000")).String())
		decEq(t, "a", got.strategy["a"], "201298.70")
		w.restart()
		w.sameAs(got)
		// the scheduled event of the same id with its own body is absorbed
		_, err := w.s.ApplyBookEvent(ctx, ledger.BookEvent{ID: "expiry:" + option.ID, Kind: ledger.EventExpiry, Instrument: option.ID, AtMS: option.Option.ExpiryMS, Price: bd("111")})
		if !errors.Is(err, ledger.ErrEventReused) {
			t.Fatalf("a scheduled event after the venue's fact: %v", err)
		}
		w.sameAs(got)
		if n, err := w.s.ExplainVenueSettlement(ctx, got.account, map[string]int64{}, after); err != nil || n != 0 {
			t.Fatalf("settled once: %d %v", n, err)
		}
	})
}


// A coupon and the redemption the venue paid while the engine was down are explained from its cash when the
// coupon date is after the last rolled day, they equal the Book's events, a restart keeps them, and a scheduled
// event of the same identity is absorbed. A cash amount that is not the coupons' is not explained.
func TestStoreExplainsVenueSideCouponAndRedemption(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		ctx := context.Background()
		ny, _ := time.LoadLocation("America/New_York")
		note := obNote(t, ny, nil)
		w := newOBWorld(t, memory, note)
		w.fund()
		w.Trade(note, ledger.Buy, ledger.EntryIntent, "2024-02-01 10:00", "99.5", "5", map[string]int64{"a": 60000, "b": 40000})
		// without a rolled day there is nothing to place a coupon after: nothing is explained
		if n, err := w.s.ExplainVenueSettlement(ctx, w.state().account.Add(bd("2000")), map[string]int64{note.ID: 100000}, w.ms("2024-02-16 10:00")); err != nil || n != 0 {
			t.Fatalf("no rolled day: %d %v", n, err)
		}
		w.event(ledger.BookEvent{ID: "roll", Kind: ledger.EventRollDay, Calendar: "XNYS", TradingDay: 20240201, AtMS: w.ms("2024-02-01 09:30")}, true)
		held := map[string]int64{note.ID: 100000}
		local := w.state()
		// the 2024-02-15 coupon: 100,000 x 0.02
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("1999")), held, w.ms("2024-02-16 10:00")); err != nil || n != 0 {
			t.Fatalf("unproven amount: %d %v", n, err)
		}
		w.sameAs(local)
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("2000")), held, w.ms("2024-02-14 10:00")); err != nil || n != 0 {
			t.Fatalf("not due: %d %v", n, err)
		}
		if n, err := w.s.ExplainVenueSettlement(ctx, local.account.Add(bd("2000")), held, w.ms("2024-02-16 10:00")); err != nil || n != 1 {
			t.Fatalf("coupon: %d %v", n, err)
		}
		got := w.state()
		decEq(t, "account after the coupon", got.account, local.account.Add(bd("2000")).String())
		w.restart()
		w.sameAs(got)
		if n, err := w.s.ExplainVenueSettlement(ctx, got.account, held, w.ms("2024-02-16 10:00")); err != nil || n != 0 {
			t.Fatalf("booked once: %d %v", n, err)
		}
		// the scheduled coupon of the same identity (here with its own body) is absorbed
		_, err := w.s.ApplyBookEvent(ctx, ledger.BookEvent{ID: "coupon:" + note.ID + ":" + fmt.Sprint(w.ms("2024-02-15 00:00")), Kind: ledger.EventCoupon, Instrument: note.ID,
			AtMS: w.ms("2024-02-15 00:00"), PayAtMS: w.ms("2024-02-22 00:00"), PerUnit: bd("0.02")})
		if !errors.Is(err, ledger.ErrEventReused) {
			t.Fatalf("scheduled coupon after the venue's: %v", err)
		}
		w.sameAs(got)
		// redeemed with the final coupon: the par value and 2,000
		if n, err := w.s.ExplainVenueSettlement(ctx, got.account.Add(bd("100000")), map[string]int64{}, w.ms("2024-08-16 10:00")); err != nil || n != 1 {
			t.Fatalf("redemption without the final coupon: %d %v", n, err)
		}
		w.restart()
		decEq(t, "account after the redemption", w.state().account, got.account.Add(bd("100000")).String())
	})
}
