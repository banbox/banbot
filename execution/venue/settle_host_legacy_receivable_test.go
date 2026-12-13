package venue

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// legacyHost is host() over a ledger written before Receivable.PayAtMS existed: every receivable it reads has no
// pay time.
func (r *restartRig) legacyHost(corp ledger.CorpEventSource) *SettleHost {
	r.t.Helper()
	h := r.host()
	read := func() (store.SettleState, error) {
		if r.source == "venue" {
			return r.a.venue.SettleState(), nil
		}
		return r.a.store.SettleState(context.Background())
	}
	h.SetSource(func() (store.SettleState, error) {
		state, err := read()
		for i := range state.Receivables {
			state.Receivables[i].PayAtMS = 0
		}
		return state, err
	})
	if corp != nil {
		h.SetCorpSource(corp)
	}
	return h
}


// A receivable without a pay time is resolved from the corporate-action store and paid at that date, once.
func TestSettleHostLegacyReceivableTakesThePayDateFromTheCorpStore(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.wantDividend("declared", 500, 0, base)
		// the process restarts over a ledger whose receivable has no pay time
		div := ledger.CorpAction{ExMS: r.at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: r.at("2024-03-11 00:00")}
		h = r.legacyHost(corpStub{actions: []ledger.CorpAction{div}})
		r.bar(h, "2024-03-08 14:00", 9.5)
		if w := h.Health().Warnings; len(w) != 0 {
			t.Fatalf("a resolved receivable warned: %+v", w)
		}
		r.wantDividend("before the pay date", 500, 0, base)
		r.bar(h, "2024-03-11 11:00", 9.5)
		r.wantDividend("at the pay date", 0, 500, base)
		r.bar(h, "2024-03-12 11:00", 9.5)
		r.wantDividend("later", 0, 500, base)
	})
}


// Without a pay date anywhere the receivable is NOT paid at a guessed time: it stays in the ledger and the host
// reports a typed warning with the receivable's identity, in the log and in Health().
func TestSettleHostLegacyReceivableWithoutPayDateWarns(t *testing.T) {
	eachRestartBackend(t, func(t *testing.T, memory bool, source string) {
		r := newRestartRig(t, memory, source)
		base := r.cash()
		h := r.host()
		r.bar(h, "2024-03-07 11:00", 10)
		r.feed(h)
		r.bar(h, "2024-03-08 11:00", 9.5)
		r.wantDividend("declared", 500, 0, base)
		other := ledger.CorpAction{ExMS: r.at("2024-03-04 00:00"), Type: ledger.CorpDividend, Cash: 0.1, PayMS: r.at("2024-03-05 00:00")}
		for name, corp := range map[string]ledger.CorpEventSource{"no store": nil, "no such dividend": corpStub{}, "other dividend": corpStub{actions: []ledger.CorpAction{other}}} {
			h = r.legacyHost(corp)
			r.bar(h, "2024-03-11 11:00", 9.5)
			r.bar(h, "2024-03-15 11:00", 9.5)
			r.wantDividend(name+": after the pay date", 500, 0, base)
			warnings := h.Health().Warnings
			if len(warnings) != 1 || warnings[0].Code != SettleWarnReceivableNoPayTime || warnings[0].Instrument != r.inst.ID ||
				warnings[0].Amount.InexactFloat64() != 500 || warnings[0].Event == "" || warnings[0].Reason == "" {
				t.Fatalf("%s: warnings %+v, want one typed receivable_no_pay_time", name, warnings)
			}
			var typed error = warnings[0]
			if !errors.As(typed, new(account.SettleWarning)) {
				t.Fatal("the warning is not a typed error")
			}
		}
		// a host over an intact ledger has nothing to warn about
		h = r.host()
		r.bar(h, "2024-03-16 11:00", 9.5)
		if w := h.Health().Warnings; len(w) != 0 {
			t.Fatalf("warnings with pay times: %+v", w)
		}
	})
}


// A failing corporate-action store holds the tick, like every failing source read, instead of dropping the receivable.
func TestSettleHostLegacyReceivableCorpFailureHoldsTheTick(t *testing.T) {
	r := newRestartRig(t, true, "store")
	h := r.host()
	r.bar(h, "2024-03-07 11:00", 10)
	r.feed(h)
	r.bar(h, "2024-03-08 11:00", 9.5)
	fail := errors.New("corp store unavailable")
	h = r.legacyHost(failingCorp{err: fail})
	if err := h.ObserveBar("600000", r.at("2024-03-11 11:00"), map[string]any{"close": 9.5}); !errors.Is(err, fail) {
		t.Fatalf("tick = %v, want the store failure", err)
	}
	if len(h.Health().Warnings) != 0 {
		t.Fatal("a failing store was reported as a missing pay date")
	}
}


type failingCorp struct{ err error }


func (c failingCorp) CorpActions(string, int64, int64) ([]ledger.CorpAction, error) { return nil, c.err }


// A bond coupon receivable takes its pay date from the declaring event only when the bond's own schedule lists it.
func TestSettleHostLegacyCouponReceivableUsesTheBondSchedule(t *testing.T) {
	terms := &ledger.BondTerms{Face: 1000, Coupon: 0.04, Freq: 2, IssueMS: utcMS(t, "2023-07-15 00:00"), MaturityMS: utcMS(t, "2026-01-15 00:00"), DayCount: "30/360"}
	coupons, err := terms.Coupons(0, terms.MaturityAtMS())
	if err != nil || len(coupons) < 2 {
		t.Fatalf("coupons %v %v", coupons, err)
	}
	h := &SettleHost{emitter: ledger.NewSettleEmitter()}
	h.emitter.Track(ledger.SettleInstrument{ID: "b1", Bond: terms})
	id := func(at int64) string { return "coupon:b1:" + strconv.FormatInt(at, 10) }
	if got, reason, err := h.resolvePayTime(ledger.Receivable{ID: id(coupons[1].AtMS), Instrument: "b1", Amount: dnum.NewFromInt(1)}); err != nil || got != coupons[1].AtMS {
		t.Fatalf("scheduled coupon = %d (%s, %v), want %d", got, reason, err, coupons[1].AtMS)
	}
	if got, reason, _ := h.resolvePayTime(ledger.Receivable{ID: id(coupons[1].AtMS + 1), Instrument: "b1"}); got != 0 || reason == "" {
		t.Fatalf("a date outside the schedule = %d (%q), want unresolved", got, reason)
	}
	if got, reason, _ := h.resolvePayTime(ledger.Receivable{ID: "mystery", Instrument: "b1"}); got != 0 || reason == "" {
		t.Fatalf("an unknown event = %d (%q), want unresolved", got, reason)
	}
}
