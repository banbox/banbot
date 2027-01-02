package catalog

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync/atomic"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

// Values of RuleHistoryPolicy.BeforeFirst (config bt_rules_before_first).
const (
	// RulesBeforeFirstRelaxed keeps the rounding of the earliest known version (tick, lot, quantity step) but drops
	// its minimum quantity and minimum notional (or lowers them to the floors of the policy).
	RulesBeforeFirstRelaxed = "relaxed"
	// RulesBeforeFirstEarliest applies the earliest known version unchanged.
	RulesBeforeFirstEarliest = "earliest"
)

// RuleHistoryPolicy says what applies at times before the earliest stored version of an instrument, the period
// the master has no facts for (the master learns an instrument's facts when it first syncs it).
type RuleHistoryPolicy struct {
	BeforeFirst string // RulesBeforeFirstRelaxed (default) or RulesBeforeFirstEarliest
	// FloorNotional and FloorQty are the minimum order value (quote currency) and quantity the relaxed policy keeps
	// before the first version. They never raise a version's own minimum; 0 = no minimum.
	FloorNotional float64
	FloorQty      float64
}

func (p RuleHistoryPolicy) relaxed() bool { return p.BeforeFirst != RulesBeforeFirstEarliest }

// Validate reports an unknown policy name or a negative floor.
func (p RuleHistoryPolicy) Validate() error {
	switch p.BeforeFirst {
	case "", RulesBeforeFirstRelaxed, RulesBeforeFirstEarliest:
	default:
		return fmt.Errorf("rule history: unknown before-first policy %q (relaxed or earliest)", p.BeforeFirst)
	}
	if !(p.FloorNotional >= 0) || !(p.FloorQty >= 0) || math.IsInf(p.FloorNotional, 0) || math.IsInf(p.FloorQty, 0) {
		return fmt.Errorf("rule history: floors must be finite and >= 0")
	}
	return nil
}

// relaxRules lowers the minimum quantity and notional of a version to the floors of the policy.
func (p RuleHistoryPolicy) relaxRules(ins *orm.Instrument) *orm.Instrument {
	cp := ins.Clone()
	cp.MinQty = lowerMin(cp.MinQty, p.FloorQty)
	cp.Rules.MinNotional = lowerMin(cp.Rules.MinNotional, p.FloorNotional)
	return cp
}

// lowerMin is the minimum that remains of cur under a floor: the floor itself when it is below cur, else cur
// (a floor never adds a minimum the version does not have); floor 0 removes the minimum.
func lowerMin(cur, floor float64) float64 {
	if floor > 0 && cur > 0 {
		return math.Min(cur, floor)
	}
	return 0
}

// ruleVersion is one version of an instrument's rule facts and the interval it applies to.
type ruleVersion struct {
	fromMS int64           // effective time in ms; math.MinInt64 for the entry that covers the time before the first version
	ins    *orm.Instrument // the stored version (relaxed where the policy says so)
	rs     atomic.Pointer[rule.RuleSet]
	// before marks the entry of the policy (the time before the first stored version).
	before bool
}

type ruleTimeline struct {
	vers []*ruleVersion // ascending by fromMS, the first one has fromMS == math.MinInt64
}

func (t *ruleTimeline) At(ms int64) *ruleVersion {
	i := sort.Search(len(t.vers), func(i int) bool { return t.vers[i].fromMS > ms })
	return t.vers[max(i-1, 0)]
}

type ruleHistory struct {
	policy RuleHistoryPolicy
	byID   map[int32]*ruleTimeline
}

// recompiled returns the history with the same stored versions and none of their compiled rule sets (they depend on
// the resolver and profile function the catalog had when they were compiled).
func (h *ruleHistory) recompiled() *ruleHistory {
	out := &ruleHistory{policy: h.policy, byID: make(map[int32]*ruleTimeline, len(h.byID))}
	for sid, tl := range h.byID {
		nt := &ruleTimeline{vers: make([]*ruleVersion, len(tl.vers))}
		for i, v := range tl.vers {
			nt.vers[i] = &ruleVersion{fromMS: v.fromMS, ins: v.ins, before: v.before}
		}
		out.byID[sid] = nt
	}
	return out
}

// RuleHistoryReport summarises LoadRuleHistory.
type RuleHistoryReport struct {
	Instruments int   // instruments of the catalog that have stored versions
	Versions    int   // stored versions read for them
	Dated       int   // instruments with more than one version (their rules change over time)
	FirstVerMS  int64 // the earliest version time among them, 0 = none
	LatestVerMS int64 // the latest first-version time: before it, some instrument is on the before-first policy
}

// LoadRuleHistory reads the stored versions of the catalog's instruments and makes RuleSetAt time-aware. A
// backtest calls it once after the market sync; without it (live trading, tools) RuleSetAt is RuleSet. The versions
// are resolved lazily, on the first lookup that falls into them, with the profiles and market patches of the catalog
// at that moment (SetRuleProfiles keeps the versions and recompiles them).
func (s *Catalog) LoadRuleHistory(ctx context.Context, policy RuleHistoryPolicy) (*RuleHistoryReport, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "rule history needs an instrument catalog")
	}
	if err := policy.Validate(); err != nil {
		return nil, errs.New(core.ErrBadConfig, err)
	}
	q, conn, err := s.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	rows, dbErr := On(On(q).WithSeriesCatalog(s)).listInstrumentVersions(ctx, "", 0)
	if dbErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, dbErr)
	}
	return s.setRuleHistory(rows, policy), nil
}

// SetRuleVersions is LoadRuleHistory for versions the caller already holds (any sids of the catalog, each with its
// effective time in Ver): tools and tests that have no storage.
func (s *Catalog) SetRuleVersions(versions []*orm.Instrument, policy RuleHistoryPolicy) (*RuleHistoryReport, error) {
	if s == nil {
		return nil, fmt.Errorf("rule history needs an instrument catalog")
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	rows := make([]instrumentVersion, 0, len(versions))
	for _, v := range versions {
		if v != nil {
			rows = append(rows, instrumentVersion{Instrument: v})
		}
	}
	return s.setRuleHistory(rows, policy), nil
}

// setRuleHistory builds the timelines of the instruments the catalog holds from stored versions ordered by (sid, ts).
func (s *Catalog) setRuleHistory(rows []instrumentVersion, policy RuleHistoryPolicy) *RuleHistoryReport {
	report := &RuleHistoryReport{}
	hist := &ruleHistory{policy: policy, byID: make(map[int32]*ruleTimeline)}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].ID != rows[j].ID {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Ver < rows[j].Ver
	})
	for i := 0; i < len(rows); {
		j := i
		for j < len(rows) && rows[j].ID == rows[i].ID {
			j++
		}
		sid := rows[i].ID
		group := rows[i:j]
		i = j
		if s.BySID(sid) == nil {
			continue
		}
		tl := &ruleTimeline{}
		for _, row := range group {
			if row.deleted || row.Factless() {
				// a tombstone, or a row of identity only (carried over from the former catalog): no rule facts
				continue
			}
			tl.vers = append(tl.vers, &ruleVersion{fromMS: row.Ver / 1000, ins: row.Instrument})
		}
		if len(tl.vers) == 0 {
			continue
		}
		first := tl.vers[0]
		pre := &ruleVersion{fromMS: math.MinInt64, ins: first.ins, before: true}
		if policy.relaxed() {
			pre.ins = policy.relaxRules(first.ins)
		}
		head := []*ruleVersion{pre}
		if policy.relaxed() && first.ins.Status != "" {
			// the status is that of the day the version was stored, not a fact of the time before it: a symbol that is
			// delisted today traded then. Only from a known delist time on does the status hold.
			pre.ins = pre.ins.Clone()
			pre.ins.Status = ""
			if at := first.ins.DelistMs; at > 0 && at < first.fromMS {
				head = append(head, &ruleVersion{fromMS: at, ins: first.ins, before: true})
			}
		}
		count := len(tl.vers)
		tl.vers = append(head, tl.vers...)
		hist.byID[sid] = tl
		report.Instruments++
		report.Versions += count
		if count > 1 {
			report.Dated++
		}
		if report.FirstVerMS == 0 || first.fromMS < report.FirstVerMS {
			report.FirstVerMS = first.fromMS
		}
		report.LatestVerMS = max(report.LatestVerMS, first.fromMS)
	}
	s.ruleHist.Store(hist)
	return report
}

// HasRuleHistory reports whether LoadRuleHistory made RuleSetAt time-aware.
func (s *Catalog) HasRuleHistory() bool { return s != nil && s.ruleHist.Load() != nil }

// RuleSetAt returns the rules of an instrument in force at atMS (a backtest's bar time): the last stored version
// effective at or before it, or the before-first entry of the policy when there is none. Without loaded history,
// for an instrument without stored versions and for atMS <= 0 it is RuleSet(sid). After the first lookup into a
// version it is a binary search and a pointer load, no storage access.
func (s *Catalog) RuleSetAt(sid int32, atMS int64) (*rule.RuleSet, error) {
	if s == nil {
		return nil, fmt.Errorf("instrument catalog is required")
	}
	hist := s.ruleHist.Load()
	if hist == nil || atMS <= 0 {
		return s.RuleSet(sid)
	}
	tl := hist.byID[sid]
	if tl == nil {
		return s.RuleSet(sid)
	}
	v := tl.At(atMS)
	if rs := v.rs.Load(); rs != nil {
		return rs, nil
	}
	rs, err := s.compileRuleSet(v.ins)
	if err != nil {
		// a stored version that does not compile must not stop a run: the current rules stand in for it
		return s.RuleSet(sid)
	}
	v.rs.CompareAndSwap(nil, rs)
	return v.rs.Load(), nil
}

// RuleSetsOf returns every rule set an instrument has over the loaded history, oldest first, the before-first
// entry included; the current rule set alone without history.
func (s *Catalog) RuleSetsOf(sid int32) ([]*rule.RuleSet, error) {
	hist := s.ruleHist.Load()
	var tl *ruleTimeline
	if hist != nil {
		tl = hist.byID[sid]
	}
	if tl == nil {
		rs, err := s.RuleSet(sid)
		if err != nil {
			return nil, err
		}
		return []*rule.RuleSet{rs}, nil
	}
	out := make([]*rule.RuleSet, 0, len(tl.vers))
	for _, v := range tl.vers {
		rs := v.rs.Load()
		if rs == nil {
			var err error
			if rs, err = s.compileRuleSet(v.ins); err != nil {
				return nil, err
			}
			v.rs.CompareAndSwap(nil, rs)
			rs = v.rs.Load()
		}
		out = append(out, rs)
	}
	return out, nil
}
