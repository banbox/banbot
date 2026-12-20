package orders

import (
	"sync"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// ParticipationWarnRate is the share of a bar's turnover above which a fill is counted as a high participation
// (CAPACITY_VOLUME_PARTICIPATION in the backtest report).
const ParticipationWarnRate = 0.05

// PathStats are the facts of one backtest that need the matching bar and cannot be rebuilt from the finished
// orders: how many fills relied on an assumed price path inside a bar and how large the fills were against the
// turnover of the bar that filled them.
type PathStats struct {
	Entries                int       // entry fills
	Exits                  int       // exit fills
	ExitsInEntryBar        int       // exits that filled inside the bar that also holds the entry fill (the path inside the bar decides the order)
	ProtectExits           int       // exits by a stop-loss / take-profit / trailing trigger
	ProtectExitsInEntryBar int       // the same, inside the entry bar
	DecisionStamps         int       // orders decided on an auxiliary timeframe and matched on the decision timeframe
	Participation          []float64 // notional / bar turnover of every fill that had a turnover
	CapCuts                int       // fills cut by bt_volume_cap_pct
	AffectedOrders         int       // distinct orders whose fill needed an in-bar path assumption (exit inside the entry bar, stop-loss and take-profit both reachable, entry races)
	// Entry races inside one bar (counted into AffectedOrders): the order in which several entry triggers fire inside
	// a bar, and which of them the account can still fund, is decided by the assumed path.
	MultiTriggerEntries int // trigger (stop / limit) entries that filled in a bar next to another trigger entry of the same instrument
	OCOBothReachable    int // OCO entry groups whose sides were both reachable in the bar (the winner is the path's choice)
	FundsRejectBars     int // bars in which an entry was refused for insufficient funds
	FundsRejectEntries  int // trigger entries that filled in a bar where another entry was refused for insufficient funds
	// Adverse windows (bt_intrabar_adverse_tf): entry bars ruled on stored sub-bars, and entry bars that fell back to
	// the whole bar for lack of usable stored sub-bars.
	AdverseWindows      int
	AdverseFallbackBars int
}

type barKey struct {
	sid    int64
	timeMS int64
}

type pathTracker struct {
	mu       sync.Mutex
	affected map[string]struct{}
	// trigger entries that filled, per instrument bar and per bar time; bars with an insufficient-funds refusal
	trig       map[barKey]map[string]struct{}
	trigByTime map[int64]map[string]struct{}
	fundsBars  map[int64]struct{}
	// trigger entries about to fill (noteTriggerEntry) until noteFill confirms the fill: an entry the ledger refuses is
	// no finished order and must not count
	candidates    map[string]barKey
	ocoCandidates map[string]struct{}
	PathStats
}

func (t *pathTracker) snapshot() PathStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.PathStats
	out.Participation = append([]float64(nil), t.Participation...)
	set := make(map[string]struct{}, len(t.affected))
	for k := range t.affected {
		set[k] = struct{}{}
	}
	for _, keys := range t.trig {
		if len(keys) >= 2 {
			out.MultiTriggerEntries += len(keys)
			for k := range keys {
				set[k] = struct{}{}
			}
		}
	}
	out.FundsRejectBars = len(t.fundsBars)
	for ms := range t.fundsBars {
		for k := range t.trigByTime[ms] {
			out.FundsRejectEntries++
			set[k] = struct{}{}
		}
	}
	out.AffectedOrders = len(set)
	return out
}

// noteTriggerEntry records a trigger (stop / limit) entry about to fill on bar; it counts once noteFill sees the fill.
func (t *pathTracker) noteTriggerEntry(od *ormo.InOutOrder, bar *orm.SeriesOHLCV) {
	if t == nil || od == nil || bar == nil {
		return
	}
	t.mu.Lock()
	if t.candidates == nil {
		t.candidates = make(map[string]barKey)
	}
	t.candidates[od.Key()] = barKey{od.Sid, bar.Time}
	t.mu.Unlock()
}

// commitTriggerEntry moves a filled trigger entry into the per-bar tables (caller holds mu).
func (t *pathTracker) commitTriggerEntry(od *ormo.InOutOrder) {
	key := od.Key()
	if _, ok := t.ocoCandidates[key]; ok {
		delete(t.ocoCandidates, key)
		t.OCOBothReachable++
		t.markAffected(od)
	}
	k, ok := t.candidates[key]
	if !ok {
		return
	}
	delete(t.candidates, key)
	if t.trig == nil {
		t.trig = make(map[barKey]map[string]struct{})
		t.trigByTime = make(map[int64]map[string]struct{})
	}
	if t.trig[k] == nil {
		t.trig[k] = make(map[string]struct{})
	}
	t.trig[k][key] = struct{}{}
	if t.trigByTime[k.timeMS] == nil {
		t.trigByTime[k.timeMS] = make(map[string]struct{})
	}
	t.trigByTime[k.timeMS][key] = struct{}{}
}

// noteFundsReject records an entry refused for insufficient funds while the bar at barMS was matched.
func (t *pathTracker) noteFundsReject(barMS int64) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.fundsBars == nil {
		t.fundsBars = make(map[int64]struct{})
	}
	t.fundsBars[barMS] = struct{}{}
	t.mu.Unlock()
}

// noteOCOBothReachable records an OCO entry group whose several sides were reachable in the bar; the winner is the
// order the assumed path reaches first.
func (t *pathTracker) noteOCOBothReachable(winner *ormo.InOutOrder) {
	if t == nil || winner == nil {
		return
	}
	t.mu.Lock()
	if t.ocoCandidates == nil {
		t.ocoCandidates = make(map[string]struct{})
	}
	t.ocoCandidates[winner.Key()] = struct{}{}
	t.mu.Unlock()
}

// barTurnover is the quote turnover of bar, 0 when the data carries none.
func barTurnover(bar *orm.SeriesOHLCV) float64 {
	if bar == nil {
		return 0
	}
	if bar.Quote > 0 {
		return bar.Quote
	}
	return bar.Volume * bar.Close
}

// noteFill records a fill of qty at price on bar. protect marks an exit by a protection trigger.
func (t *pathTracker) noteFill(od *ormo.InOutOrder, bar *orm.SeriesOHLCV, price, qty float64, enter, protect bool) {
	if t == nil || od == nil || bar == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	inEntryBar := !enter && od.Enter != nil && od.RealEnterMS() >= bar.Time
	if enter {
		t.Entries++
		t.commitTriggerEntry(od)
	} else {
		t.Exits++
		if inEntryBar {
			t.ExitsInEntryBar++
			t.markAffected(od)
		}
		if protect {
			t.ProtectExits++
			if inEntryBar {
				t.ProtectExitsInEntryBar++
			}
		}
	}
	if turnover := barTurnover(bar); turnover > 0 && price > 0 && qty > 0 {
		t.Participation = append(t.Participation, price*qty/turnover)
	}
}

// PathStats returns the path facts collected so far.
func (o *SimBroker) PathStats() PathStats {
	if o == nil {
		return PathStats{}
	}
	s := o.paths.snapshot()
	s.DecisionStamps = int(o.decisionStamps.Load())
	s.AdverseWindows, s.AdverseFallbackBars = o.AdverseWindowStats()
	return s
}

func (t *pathTracker) noteCapCut() {
	t.mu.Lock()
	t.CapCuts++
	t.mu.Unlock()
}

// markAffected records od as an order that relied on an assumed price path inside one bar (caller holds mu).
func (t *pathTracker) markAffected(od *ormo.InOutOrder) {
	if t.affected == nil {
		t.affected = make(map[string]struct{})
	}
	t.affected[od.Key()] = struct{}{}
}

// noteBothReachable records an order whose stop-loss and take-profit were both reachable in one bar.
func (t *pathTracker) noteBothReachable(od *ormo.InOutOrder) {
	t.mu.Lock()
	t.markAffected(od)
	t.mu.Unlock()
}
