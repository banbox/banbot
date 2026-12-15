package orders

import (
	"time"

	"go.uber.org/zap"
)

// Retention of settled lots.
//
// The journal is rewritten whole on every real save and every lot of the account's history sits in it, so a long
// run pays for its whole trade history on each fill. A lot that is settled (HubProjectedLot.settled: flat, no
// pending definition, copied to the order archive or an announced unfilled entry) is therefore dropped from the
// journal once it has stayed settled and untouched for settledLotRetention on the committer's clock. What
// depends on it afterwards:
//
//   - the order history (dashboards, reports) is served from the trades database, which already holds the closed
//     order under its archive key; a lot that never filled has no history by definition;
//   - the open-order table drops the lot's view with it, like every other mode where a closed order leaves the
//     table; strategy callbacks for the lot were delivered before (a lot with an undelivered callback, an
//     unfinished command or a plan is never dropped);
//   - a restart rebuilds views from the journal's lots, so closed lots older than the retention are not
//     restored, and the entry-end announcement, which was recorded as delivered before the lot settled, cannot
//     repeat;
//   - an event that still arrives for a dropped lot (a late cancel of a sibling order) is ignored, recognised by
//     the tombstone in Journal.Retired, instead of seating a fresh lot with partial totals that would be
//     announced as an ended entry. A tombstone is kept for retiredLotMemory and then forgotten.
const (
	settledLotRetention = time.Hour
	retiredLotMemory    = 30 * 24 * time.Hour
	tombstoneSweepEvery = 10 * time.Minute
)

// anyStagedInfo reports whether any strategy SetInfo write is waiting for a view rebuild.
func (m *TSOrderMgr) anyStagedInfo() bool {
	m.infoMu.Lock()
	defer m.infoMu.Unlock()
	return len(m.infoStage) > 0
}

// hasStagedInfo reports strategy SetInfo writes of the order that the next view rebuild must journal.
func (m *TSOrderMgr) hasStagedInfo(orderID int64) bool {
	m.infoMu.Lock()
	defer m.infoMu.Unlock()
	return len(m.infoStage[orderID]) > 0
}

// retireSettledLotsLocked drops the settled lots whose retention has passed, remembers them in Journal.Retired
// The caller holds m.Mu in a LockClean section on a page
// that was replayed completely; every change it makes is marked.
func (m *TSOrderMgr) retireSettledLotsLocked(now int64) {
	var open map[int64]bool // orders with an undelivered callback or an unfinished command, built on first use
	var retired []string
	for key, lot := range m.Journal.Lots {
		if !lot.viewSettled || lot.settledAtMS == 0 || now-lot.settledAtMS < settledLotRetention.Milliseconds() {
			continue
		}
		if open == nil {
			open = m.unsettledOrdersLocked()
		}
		if open[lot.Record.Metadata.OrderID] || m.Journal.Plans[key] != nil || m.hasStagedInfo(lot.Record.Metadata.OrderID) {
			continue
		}
		retired = append(retired, key)
	}
	if len(retired) > 0 {
		m.retireLotsLocked(retired, now)
	}
}

// forgetRetiredLocked drops the tombstones past their memory. It sweeps at most once per tombstoneSweepEvery.
func (m *TSOrderMgr) forgetRetiredLocked(now int64) {
	if now < m.tombstoneSweepAt {
		return
	}
	m.tombstoneSweepAt = now + tombstoneSweepEvery.Milliseconds()
	for key, at := range m.Journal.Retired {
		if now-at >= retiredLotMemory.Milliseconds() {
			delete(m.Journal.Retired, key)
			m.markDirtyLocked()
		}
	}
	m.forgetRetiredCommandsLocked(now)
}

// unsettledOrdersLocked lists the order IDs that something outside the lot still refers to: a callback not yet
// delivered (also the entry drops), a command not finished.
func (m *TSOrderMgr) unsettledOrdersLocked() map[int64]bool {
	open := map[int64]bool{}
	for _, d := range m.Journal.PendingDeliveries {
		if d.Order != nil {
			open[d.Order.ID] = true
		}
	}
	for _, d := range m.Journal.EntryDrops {
		if d.Order != nil {
			open[d.Order.ID] = true
		}
	}
	for _, c := range m.Journal.Commands {
		if !c.Done && !c.Rejected {
			open[c.OrderID] = true
		}
	}
	return open
}

func (m *TSOrderMgr) retireLotsLocked(keys []string, now int64) {
	if m.Journal.Retired == nil {
		m.Journal.Retired = map[string]int64{}
	}
	ods, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
	gone := make(map[string]bool, len(keys))
	lock.Lock()
	for _, key := range keys {
		delete(ods, m.Journal.Lots[key].Record.Metadata.OrderID)
	}
	lock.Unlock()
	m.infoMu.Lock()
	for _, key := range keys {
		delete(m.infoStage, m.Journal.Lots[key].Record.Metadata.OrderID)
	}
	m.infoMu.Unlock()
	for _, key := range keys {
		delete(m.Journal.Lots, key)
		delete(m.Backoff, key)
		m.Journal.Retired[key] = now
		gone[key] = true
	}
	// the per-order records that only retired lots refer to go with them
	for orderID, kinds := range m.Journal.OrderKinds {
		for key := range kinds {
			if gone[key] {
				delete(kinds, key)
			}
		}
		if len(kinds) == 0 {
			delete(m.Journal.OrderKinds, orderID)
			delete(m.Journal.FillTotals, orderID)
		}
	}
	m.markDirtyLocked()
	m.Deps.Logger().Debug("hub journal: settled lots retired", zap.Int("lots", len(keys)), zap.Int("kept", len(m.Journal.Lots)))
}

// settleSweep carries the page-end settle's view of settled lots: which views may stand, and when retention is
// checked. It is created per page under m.Mu.
type settleSweep struct {
	m          *TSOrderMgr
	now        int64 // the committer's clock, read at first use
	anySettled bool
	staged     bool // strategy SetInfo writes wait for their lot's next view
}

func (m *TSOrderMgr) newSettleSweep() *settleSweep {
	return &settleSweep{m: m, staged: m.anyStagedInfo()}
}

func (w *settleSweep) clock() int64 {
	if w.now == 0 {
		w.now = w.m.committer().now().UnixMilli()
	}
	return w.now
}

// viewStands reports a settled lot whose latest view is still valid: nothing touched it since it was built.
func (w *settleSweep) viewStands(key string, lot *HubProjectedLot) bool {
	if !lot.viewSettled || !lot.settled() || w.m.Journal.Plans[key] != nil || (w.staged && w.m.hasStagedInfo(lot.Record.Metadata.OrderID)) {
		return false
	}
	w.anySettled = true
	return true
}

// viewBuilt records whether the view just built is of a settled lot, and since when.
func (w *settleSweep) viewBuilt(key string, lot *HubProjectedLot) {
	if settled := lot.settled() && w.m.Journal.Plans[key] == nil; settled != lot.viewSettled {
		lot.viewSettled, lot.settledAtMS = settled, w.clock()
		w.anySettled = w.anySettled || settled
	}
}

// retire applies the retention rules at the end of a complete page (live committers only).
func (w *settleSweep) retire(pageComplete bool) {
	m := w.m
	if !pageComplete || m.committer().capabilities().KeepSettledLots {
		return
	}
	if w.anySettled {
		m.retireSettledLotsLocked(w.clock())
	}
	m.retireCommandsLocked(w.clock())
	if len(m.Journal.Retired) > 0 || len(m.Journal.RetiredCommands) > 0 {
		m.forgetRetiredLocked(w.clock())
	}
}
