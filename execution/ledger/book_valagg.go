package ledger

import (
	"fmt"
	"os"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
)


// Incremental account valuation.
//
// ValueFull prices every held position on every call. A host that valued the account on each bar of a
// many-position portfolio paid that O(positions) per bar. A Book that TrackMarks keeps, per settlement currency,
// the running sums of what its positions contribute (market value, open profit, margins, accrued interest) and
// re-prices only the positions that changed since the last Value:
//
//   - a position changed by an event (every change goes through the undo list, see clearUndo);
//   - an instrument whose mark moved (the host tells: MarkMoved), and the short options on it as their
//     underlying;
//   - the bonds when the valuation time crosses a cache bucket (SetValuationTime);
//   - a re-registered instrument.
//
// FX is not part of the sums: Value converts each currency's sum once per call, so a rate change costs
// O(currencies) and needs no notification. The sums are exact decimals, so adding and removing a position's
// contribution gives the same value as summing from scratch; with VerifyValue set (or BANBOT_VERIFY_VALUE=1)
// every Value is compared with ValueFull and a difference panics. ValueFull is also the oracle of the tests.

// VerifyValue makes every tracked Value compare itself with ValueFull and panic on a difference.
var VerifyValue = os.Getenv("BANBOT_VERIFY_VALUE") != ""


// valEnt is the contribution of one held instrument, in its settlement currency.
type valEnt struct {
	cur                             string
	held, unreal, init, maint, accr dnum.Dec
	counted                         bool // contributes to its currency's sums (a valid mark was found)
	nonzero                         bool // counted in valSum.n
	unknown                         bool // short option with unknown margin
	bond                            bool
	missing                         string // instrument id reported as a missing mark; the entry then contributes nothing
	under                           string // underlying a short option depends on
}


type valSum struct {
	held, unreal, init, maint, accr dnum.Dec
	n                               int // entries with at least one nonzero amount: they need an FX rate
}


type valAgg struct {
	ents    map[string]*valEnt
	cur     map[string]*valSum
	dirty   map[string]struct{}
	miss    map[string]string // entry id -> reported missing id
	unknown map[string]struct{}
	bonds   map[string]struct{}
	deps    map[string]map[string]struct{} // underlying -> short options valued with it
}


func newValAgg() *valAgg {
	return &valAgg{ents: map[string]*valEnt{}, cur: map[string]*valSum{}, dirty: map[string]struct{}{}, miss: map[string]string{},
		unknown: map[string]struct{}{}, bonds: map[string]struct{}{}, deps: map[string]map[string]struct{}{}}
}


// TrackMarks turns on incremental valuation for Value. The caller promises that Value is always given the same
// marks, that it reports every change of a mark with MarkMoved before the next Value, and that nothing but the
// Book's own events changes the positions.
func (b *Book) TrackMarks() { b.track = true }


// MarkMoved reports that the mark of an instrument changed (or that of the underlying of an option).
func (b *Book) MarkMoved(id string) {
	a := b.agg
	if a == nil {
		return
	}
	if _, ok := a.ents[id]; ok {
		a.dirty[id] = struct{}{}
	}
	for dep := range a.deps[id] {
		a.dirty[dep] = struct{}{}
	}
}


// touchValue notes that the position of id changed.
func (b *Book) touchValue(id string) {
	if b.agg != nil {
		b.agg.dirty[id] = struct{}{}
	}
}


// touchUndone notes every position the finished event touched. Called while the undo list is still filled.
func (b *Book) touchUndone() {
	if b.agg == nil {
		return
	}
	for n := range b.undo.pos {
		b.agg.dirty[b.undo.pos[n].id] = struct{}{}
	}
}


func (a *valAgg) sumOf(cur string) *valSum {
	s := a.cur[cur]
	if s == nil {
		s = &valSum{}
		a.cur[cur] = s
	}
	return s
}


// withdraw removes the contribution of an entry from the sums and the side indexes.
func (a *valAgg) withdraw(id string, e *valEnt) {
	if e.counted {
		s := a.sumOf(e.cur)
		s.held, s.unreal, s.init, s.maint, s.accr = subNonZero(s.held, e.held), subNonZero(s.unreal, e.unreal),
			subNonZero(s.init, e.init), subNonZero(s.maint, e.maint), subNonZero(s.accr, e.accr)
		if e.nonzero {
			s.n--
		}
	}
	if e.missing != "" {
		delete(a.miss, id)
	}
	if e.unknown {
		delete(a.unknown, id)
	}
	if e.bond {
		delete(a.bonds, id)
	}
	if e.under != "" {
		if m := a.deps[e.under]; m != nil {
			delete(m, id)
			if len(m) == 0 {
				delete(a.deps, e.under)
			}
		}
	}
	*e = valEnt{}
}


func subNonZero(a, b dnum.Dec) dnum.Dec {
	if b.IsZero() {
		return a
	}
	return a.Sub(b)
}


// refresh re-prices the entries that changed.
func (b *Book) refreshValue(marks Marks) error {
	a := b.agg
	if a == nil {
		a = newValAgg()
		b.agg = a
		for id := range b.Pos {
			a.dirty[id] = struct{}{}
		}
	}
	var firstErr error
	for id := range a.dirty {
		if err := b.revalue(a, id, marks); err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue // stays dirty: the next Value reports it again, as ValueFull does
		}
		delete(a.dirty, id)
	}
	return firstErr
}


// revalue recomputes the entry of one instrument; it mirrors the loop body of ValueFull.
func (b *Book) revalue(a *valAgg, id string, marks Marks) error {
	e := a.ents[id]
	if e != nil {
		a.withdraw(id, e)
	}
	p := b.Pos[id]
	if p == nil || p.Long.Total() == 0 && p.Short.Total() == 0 {
		if e != nil {
			delete(a.ents, id)
		}
		return nil
	}
	if e == nil {
		e = &valEnt{}
		a.ents[id] = e
	}
	bi, ok := b.Insts[id]
	if !ok {
		return fmt.Errorf("%w: %s", ErrUnknownInstrument, id)
	}
	e.cur, e.bond = bi.SettlementCurrency, bi.Bond != nil
	if e.bond {
		a.bonds[id] = struct{}{}
	}
	var mark dnum.Dec
	ok = false
	if marks != nil {
		mark, ok = marks.Mark(id)
	}
	if !ok || !bi.ValidMark(mark) {
		e.missing = id
		a.miss[id] = id
		return nil
	}
	var under dnum.Dec
	if bi.IsOption() && bi.Option != nil && p.Short.Total() > 0 {
		e.under = bi.Option.UnderlyingID
		m := a.deps[e.under]
		if m == nil {
			m = map[string]struct{}{}
			a.deps[e.under] = m
		}
		m[id] = struct{}{}
		uok := false
		if marks != nil {
			under, uok = marks.Mark(e.under)
		}
		if !uok || !under.IsPositive() {
			e.missing = e.under
			a.miss[id] = e.under
			return nil
		}
	}
	pv := b.positionValue(id, bi, p, mark, under)
	if pv.marginUnknown {
		e.unknown = true
		a.unknown[id] = struct{}{}
	}
	if bi.Bond != nil && b.valuedAtMS > 0 {
		if acc, err := b.accruedValue(bi, p); err == nil {
			e.accr = acc
		}
	}
	e.held, e.unreal, e.init, e.maint = pv.held, pv.unrealized, pv.init, pv.maint
	e.counted = true
	e.nonzero = !e.held.IsZero() || !e.unreal.IsZero() || !e.init.IsZero() || !e.maint.IsZero() || !e.accr.IsZero()
	s := a.sumOf(e.cur)
	s.held, s.unreal, s.init, s.maint, s.accr = addNonZero(s.held, e.held), addNonZero(s.unreal, e.unreal),
		addNonZero(s.init, e.init), addNonZero(s.maint, e.maint), addNonZero(s.accr, e.accr)
	if e.nonzero {
		s.n++
	}
	return nil
}


// valueTracked is Value for a Book that TrackMarks.
func (b *Book) valueTracked(marks Marks, fx FXRates) (AccountValue, error) {
	v := AccountValue{Base: b.base, Available: true}
	wasLoaded := b.Dirty.loadedAll
	if err := b.LoadAll(); err != nil {
		b.agg = nil
		return v, err
	}
	if b.Backend != nil && !wasLoaded {
		b.agg = nil // records loaded by loadAll bypass the undo list
	}
	var missing map[string]bool // allocated on the first missing rate
	// rate returns the rate of a currency into the base and false (after noting it) when it is missing.
	rate := func(currency string) (dnum.Dec, bool) {
		var r dnum.Dec
		ok := false
		if fx != nil {
			r, ok = fx.Rate(currency, b.base)
		}
		if !ok || !r.IsPositive() {
			if pair := currency + "/" + b.base; !missing[pair] {
				if missing == nil {
					missing = map[string]bool{}
				}
				missing[pair] = true
				v.MissingRates = append(v.MissingRates, pair)
			}
			return dnum.Zero, false
		}
		return r, true
	}
	convert := func(amount dnum.Dec, currency string) dnum.Dec {
		if amount.IsZero() || currency == b.base {
			return amount
		}
		if r, ok := rate(currency); ok {
			return amount.Mul(r)
		}
		return dnum.Zero
	}
	for currency, c := range b.CashByCurrency {
		v.Cash = addNonZero(v.Cash, convert(c.Total(), currency))
		v.Receivable = addNonZero(v.Receivable, convert(c.Receivable, currency))
	}
	if err := b.refreshValue(marks); err != nil {
		return v, err
	}
	a := b.agg
	for _, rep := range a.miss {
		v.MissingMarks = append(v.MissingMarks, rep)
	}
	for currency, s := range a.cur {
		if s.n == 0 {
			continue
		}
		if currency == b.base {
			v.Accrued = addNonZero(v.Accrued, s.accr)
			v.PositionValue = addNonZero(v.PositionValue, s.held)
			v.Unrealized = addNonZero(v.Unrealized, s.unreal)
			v.InitMargin = addNonZero(v.InitMargin, s.init)
			v.MaintMargin = addNonZero(v.MaintMargin, s.maint)
			continue
		}
		r, ok := rate(currency)
		if !ok {
			continue
		}
		v.Accrued = addNonZero(v.Accrued, mulNonZero(s.accr, r))
		v.PositionValue = addNonZero(v.PositionValue, mulNonZero(s.held, r))
		v.Unrealized = addNonZero(v.Unrealized, mulNonZero(s.unreal, r))
		v.InitMargin = addNonZero(v.InitMargin, mulNonZero(s.init, r))
		v.MaintMargin = addNonZero(v.MaintMargin, mulNonZero(s.maint, r))
	}
	if len(v.MissingRates) > 0 || len(v.MissingMarks) > 0 {
		sort.Strings(v.MissingRates)
		sort.Strings(v.MissingMarks)
		v = AccountValue{Base: b.base, MissingRates: v.MissingRates, MissingMarks: v.MissingMarks}
	} else {
		if len(a.unknown) > 0 {
			for id := range a.unknown {
				v.MarginUnknown = append(v.MarginUnknown, id)
			}
			sort.Strings(v.MarginUnknown)
		}
		v.Equity = addNonZero(addNonZero(addNonZero(v.Cash, v.Receivable), v.PositionValue), v.Accrued)
	}
	if VerifyValue {
		b.verifyValue(v, marks, fx)
	}
	return v, nil
}


func mulNonZero(a, r dnum.Dec) dnum.Dec {
	if a.IsZero() {
		return a
	}
	return a.Mul(r)
}


func (b *Book) verifyValue(got AccountValue, marks Marks, fx FXRates) {
	want, err := b.ValueFull(marks, fx)
	if err != nil {
		panic(fmt.Sprintf("execution: tracked value ok but full value failed: %v", err))
	}
	if diff := DiffValues(got, want); diff != "" {
		panic("execution: tracked account value differs from the full one: " + diff)
	}
}


// DiffValues describes how two account values differ (amounts compared by value, lists in order), "" when equal.
func DiffValues(a, b AccountValue) string {
	if a.Base != b.Base || a.Available != b.Available {
		return fmt.Sprintf("base/available %q/%v vs %q/%v", a.Base, a.Available, b.Base, b.Available)
	}
	for _, f := range []struct {
		name string
		x, y dnum.Dec
	}{{"Equity", a.Equity, b.Equity}, {"Cash", a.Cash, b.Cash}, {"Receivable", a.Receivable, b.Receivable},
		{"PositionValue", a.PositionValue, b.PositionValue}, {"Accrued", a.Accrued, b.Accrued}, {"Unrealized", a.Unrealized, b.Unrealized},
		{"InitMargin", a.InitMargin, b.InitMargin}, {"MaintMargin", a.MaintMargin, b.MaintMargin}} {
		if !f.x.Equal(f.y) {
			return fmt.Sprintf("%s %s vs %s", f.name, f.x, f.y)
		}
	}
	for _, l := range []struct {
		name string
		x, y []string
	}{{"MarginUnknown", a.MarginUnknown, b.MarginUnknown}, {"MissingRates", a.MissingRates, b.MissingRates}, {"MissingMarks", a.MissingMarks, b.MissingMarks}} {
		if fmt.Sprint(l.x) != fmt.Sprint(l.y) {
			return fmt.Sprintf("%s %v vs %v", l.name, l.x, l.y)
		}
	}
	return ""
}
