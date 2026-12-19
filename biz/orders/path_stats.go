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
	PendingEntries         int       // limit / stop entry orders placed (what bt_reserve_pending_margin would hold margin for)
	AffectedOrders         int       // distinct orders whose fill needed an in-bar path assumption (exit inside the entry bar, stop-loss and take-profit both reachable)
}

type pathTracker struct {
	mu       sync.Mutex
	affected map[string]struct{}
	PathStats
}

func (t *pathTracker) snapshot() PathStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := t.PathStats
	out.Participation = append([]float64(nil), t.Participation...)
	out.AffectedOrders = len(t.affected)
	return out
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

func (t *pathTracker) notePendingEntry() {
	t.mu.Lock()
	t.PendingEntries++
	t.mu.Unlock()
}
