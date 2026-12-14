package venue

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// restartRig is a dry-run account (ledger Store + simulated paper venue, events applied to both) with a
// 1000-share A-share holding, and a factory for settlement hosts over it. Building a second host is the restart
// of the process: nothing of the first host's memory survives, only what the ledger (or the venue) persisted.
type restartRig struct {
	t       *testing.T
	a       *ruleAccount
	inst    ledger.Instrument
	cal     *calendar.Calendar
	loc     *time.Location
	source  string // "store" or "venue": where a restarted host reads the persisted settlement state
	applied map[string]int
}

func newRestartRig(t *testing.T, memory bool, source string) *restartRig {
	t.Helper()
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	r := &restartRig{t: t, a: ruleService(t, memory, inst), inst: inst, cal: emitterStockCalendar(t), loc: loc, source: source, applied: map[string]int{}}
	if _, err := r.a.target("a", inst, 1000, "10"); err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *restartRig) at(s string) int64 {
	r.t.Helper()
	v, err := time.ParseInLocation("2006-01-02 15:04", s, r.loc)
	if err != nil {
		r.t.Fatal(err)
	}
	return v.UnixMilli()
}

// host starts a settlement host: a fresh process over the same ledger.
func (r *restartRig) host() *SettleHost {
	r.t.Helper()
	h := NewSettleHost([]BanexgInstrument{{Symbol: "600000", Instrument: r.inst}}, func(string) (*calendar.Calendar, bool) { return r.cal, true }, nil,
		func(ev ledger.BookEvent) error {
			applied, err := r.a.borrow.ApplyBookEvent(ev)
			if applied {
				r.applied[string(ev.Kind)]++
				r.applied[ev.ID]++
			}
			return err
		})
	switch r.source {
	case "store":
		h.SetSource(func() (store.SettleState, error) { return r.a.store.SettleState(context.Background()) })
	case "venue":
		h.SetSource(func() (store.SettleState, error) { return r.a.venue.SettleState(), nil })
	}
	return h
}

func (r *restartRig) bar(h *SettleHost, at string, close float64) {
	r.t.Helper()
	if err := h.ObserveBar(r.t.Context(), "600000", r.at(at), map[string]any{"close": close}); err != nil {
		r.t.Fatal(err)
	}
}

// feed is the data layer's push of the ex-date event: a dividend with a pay date, and a split later.
func (r *restartRig) feed(h *SettleHost) {
	h.ScheduleCorpActions("600000", func(string, float64) []ledger.CorpAction {
		return []ledger.CorpAction{{ExMS: r.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: r.at("2024-03-11 00:00")}}
	})
}

func (r *restartRig) receivable() float64 {
	r.t.Helper()
	snap, err := r.a.borrow.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	return fvSum(snap.Receivables)
}

func fvSum(rs []ledger.StrategyReceivable) float64 {
	var sum float64
	for _, r := range rs {
		sum += r.Amount.InexactFloat64()
	}
	return sum
}

func (r *restartRig) cash() float64 {
	r.t.Helper()
	snap, err := r.a.borrow.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	return snap.AccountSettledCash.InexactFloat64()
}

func (r *restartRig) wantDividend(stage string, receivable, cashGain float64, base float64) {
	r.t.Helper()
	if got := r.receivable(); got != receivable {
		r.t.Fatalf("%s: receivable = %v, want %v", stage, got, receivable)
	}
	if got := r.cash() - base; got != cashGain {
		r.t.Fatalf("%s: cash gain = %v, want %v", stage, got, cashGain)
	}
	if n := r.applied[string(ledger.EventDividend)]; n > 1 {
		r.t.Fatalf("%s: dividend declared %d times", stage, n)
	}
	if n := r.applied[string(ledger.EventDividendPay)]; n > 1 {
		r.t.Fatalf("%s: dividend paid %d times", stage, n)
	}
}

func eachRestartBackend(t *testing.T, run func(t *testing.T, memory bool, source string)) {
	for _, source := range []string{"store", "venue"} {
		t.Run("source="+source, func(t *testing.T) {
			eachBackend(t, func(t *testing.T, memory bool) { run(t, memory, source) })
		})
	}
}

// A restart before the ex-date: the data layer still pushes the ex-date event after it; the dividend is declared
// at the ex time and paid at the pay time, once.
func TestSettleHostRestartBeforeExDate(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-06 11:00", 10)
		h = r.host() // restart
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.wantDividend("after the ex-date", 500, 0, base)
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("after the pay date", 0, 500, base)
	})
}

// A restart between the ex-date and the pay date: the declared receivable is paid at its pay time although the
// restarted host was never told about the dividend (the data layer pushes the ex-date once).
func TestSettleHostRestartBetweenExAndPay(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.wantDividend("after the ex-date", 500, 0, base)
		h = r.host() // restart
		r.bar(h, "2024-03-08 14:00", 9.5)
		r.wantDividend("restarted before the pay date", 500, 0, base)
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("after the pay date", 0, 500, base)
		r.bar(h, "2024-03-12 11:00", 9.5)
		r.wantDividend("later", 0, 500, base)
	})
}

// The same restart when the data layer pushes the ex-date event again: still exactly one payment.
func TestSettleHostRestartBetweenExAndPayWithRepeatedFeed(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		h = r.host() // restart
		r.feed(h)
		r.bar(h, "2024-03-08 14:00", 9.5)
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("after the pay date", 0, 500, base)
	})
}

// A restart after the pay date: nothing is paid or declared again, also when the feed repeats the event.
func TestSettleHostRestartAfterPayDate(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("paid", 0, 500, base)
		h = r.host() // restart
		r.feed(h)
		r.bar(h, "2024-03-12 11:00", 9.5)
		r.bar(h, "2024-03-13 11:00", 9.5)
		r.wantDividend("after the restart", 0, 500, base)
	})
}

// A restart that spans trading days: the days the process missed are rolled one by one (T+N sell locks and
// unsettled cash age per rolled day), starting after the last day the ledger rolled.
func TestSettleHostRestartRollsTheMissedTradingDays(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		h := r.host()
		r.bar(h, "2024-03-04 11:00", 10)
		r.bar(h, "2024-03-05 11:00", 10)
		if got := r.applied[string(ledger.EventRollDay)]; got != 2 {
			t.Fatalf("rolls before the restart = %d, want 2", got)
		}
		h = r.host() // restart on Friday 2024-03-08
		r.bar(h, "2024-03-08 11:00", 10)
		for _, day := range []string{"20240305", "20240306", "20240307", "20240308"} {
			want := 1
			if got := r.applied["roll:XSHG:"+day]; got != want {
				t.Fatalf("roll of %s applied %d times, want %d", day, got, want)
			}
		}
		if got := r.applied["roll:XSHG:20240304"]; got != 1 {
			t.Fatalf("roll of 20240304 applied %d times", got)
		}
	})
}

// The settlement state of a host over a ledger that fails to answer is not guessed: the tick fails and is retried.
func TestSettleHostSourceFailureHoldsTheTick(t *testing.T) {
	r := newRestartRig(t, true, "")
	h := r.host()
	fail := errors.New("ledger unavailable")
	calls := 0
	h.SetSource(func() (store.SettleState, error) {
		calls++
		if calls == 1 {
			return store.SettleState{}, fail
		}
		return r.a.store.SettleState(context.Background())
	})
	if err := h.ObserveBar(t.Context(), "600000", r.at("2024-03-04 11:00"), map[string]any{"close": 10.0}); !errors.Is(err, fail) {
		t.Fatalf("first tick error = %v, want the source failure", err)
	}
	if got := r.applied[string(ledger.EventRollDay)]; got != 0 {
		t.Fatalf("events applied before the state is known: %d", got)
	}
	r.bar(h, "2024-03-04 11:00", 10)
	if got := r.applied[string(ledger.EventRollDay)]; got != 1 {
		t.Fatalf("roll after the retry = %d, want 1", got)
	}
}

type corpStub struct{ actions []ledger.CorpAction }

func (c corpStub) CorpActions(instrument string, afterMS, untilMS int64) ([]ledger.CorpAction, error) {
	var out []ledger.CorpAction
	for _, a := range c.actions {
		if a.ExMS > afterMS && a.ExMS <= untilMS {
			a.Instrument = instrument
			out = append(out, a)
		}
	}
	return out, nil
}

// catchupHost is host() over a corp_action store: the restarted host loads what fell due while it was stopped.
func (r *restartRig) catchupHost(actions ...ledger.CorpAction) *SettleHost {
	h := r.host()
	h.SetCorpSource(corpStub{actions: actions})
	return h
}

func (r *restartRig) shares() int64 {
	r.t.Helper()
	snap, err := r.a.borrow.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	for _, p := range snap.ActualPositions {
		if p.Instrument.ID == r.inst.ID {
			return p.SignedSteps
		}
	}
	return 0
}

// The ex-date fell entirely inside the downtime: nothing of it was pushed to the restarted host, which finds the
// action in the corp_action store, declares the dividend and pays it at the pay date, once. A later repeat of the
// push changes nothing.
func TestSettleHostRestartExDateInsideDowntime(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		div := ledger.CorpAction{ExMS: r.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: r.at("2024-03-11 00:00")}
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		// stopped over 2024-03-08 00:00; restarted after the ex-date and before the pay date
		h = r.catchupHost(div)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.wantDividend("after the restart", 500, 0, base)
		r.feed(h) // the data layer pushes the same ex-date later: absorbed
		r.bar(h, "2024-03-08 14:00", 9.5)
		r.wantDividend("after the repeated push", 500, 0, base)
		h = r.catchupHost(div) // a second restart before the pay date
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("after the pay date", 0, 500, base)
		r.bar(h, "2024-03-12 11:00", 9.5)
		r.wantDividend("later", 0, 500, base)
	})
}

// Both the ex-date and the pay date fell inside the downtime: the restarted host declares and pays in order.
func TestSettleHostRestartExAndPayInsideDowntime(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		div := ledger.CorpAction{ExMS: r.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: r.at("2024-03-11 00:00")}
		r.bar(r.host(), "2024-03-07 11:00", 10)
		h := r.catchupHost(div)
		r.bar(h, "2024-03-12 11:00", 9.5)
		r.wantDividend("after the restart", 0, 500, base)
		h = r.catchupHost(div)
		r.bar(h, "2024-03-13 11:00", 9.5)
		r.wantDividend("after another restart", 0, 500, base)
	})
}

// A split whose ex-date passed while the process was stopped restates the holding once; a repeat of the push or
// another restart leaves it.
func TestSettleHostRestartSplitInsideDowntime(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		split := ledger.CorpAction{ExMS: r.at("2024-03-08 00:00"), Type: ledger.CorpSplit, Ratio: 2}
		r.bar(r.host(), "2024-03-07 11:00", 10)
		if got := r.shares(); got != 1000 {
			t.Fatalf("shares before = %d", got)
		}
		h := r.catchupHost(split)
		r.bar(h, "2024-03-08 11:00", 5)
		if got := r.shares(); got != 2000 {
			t.Fatalf("shares after the catch-up = %d, want 2000", got)
		}
		h.ScheduleCorpActions("600000", func(string, float64) []ledger.CorpAction { return []ledger.CorpAction{split} })
		r.bar(h, "2024-03-08 14:00", 5)
		h = r.catchupHost(split) // the restart day's replay: same identity, other fill price
		r.bar(h, "2024-03-11 11:00", 5)
		if got := r.shares(); got != 2000 || r.applied[string(ledger.EventSplit)] != 1 {
			t.Fatalf("shares = %d, splits applied = %d, want 2000 and 1", got, r.applied[string(ledger.EventSplit)])
		}
	})
}
