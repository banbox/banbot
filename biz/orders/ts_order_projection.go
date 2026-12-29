package orders

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"github.com/banbox/banbot/strat/engine"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

type HubProjectedLot struct {
	// Archived is set once the closed order was copied to the trades database.
	Archived bool `json:",omitempty"`
	// Provisional marks a lot the manager created itself right after submitting an entry (no replayed owner event
	// yet). A page fetched before the submission may still be applied after it, and shows no pending definition for
	// the lot; that is not an ended entry. The first replayed event of the lot clears the mark.
	Provisional                            bool `json:",omitempty"`
	Terminal                               bool
	Record                                 exacct.TimeSeriesProjectionRecord
	LotTotals                              // Entered, Exited, Fees, ExitFees
	EntryCost, ExitCost, Realized, Funding dnum.Dec
	// EntryExact and ExitExact sum face value / fill price of an inverse lot's fills without the settlement
	// rounding of EntryCost and ExitCost, so that the view's average price is the fills' (see viewAverage).
	EntryExact, ExitExact dnum.Dec `json:",omitzero"`
	EntryMS, ExitMS       int64
	// EntryOrderID and ExitOrderID are the exchange's ids of the last order that filled each leg of the lot.
	EntryOrderID, ExitOrderID string `json:",omitempty"`
	// AutoExitTag is why the LAST reduction of the lot happened when the Hub
	// owner's software/native protection (stop-loss, take-profit, ladder rung,
	// trailing) executed it. It is captured from the owner's pending definition
	// when that exit fill is first replayed, because the owner may drop the
	// definition once the lot is flat. AutoExitTags is the per-reduction
	// sequence. Explicit strategy exits carry their tag in Record.Metadata.
	AutoExitTag  string   `json:",omitempty"`
	AutoExitTags []string `json:",omitempty"`
	// StratInfo holds the Info keys a strategy wrote with SetInfo (JSON form; a
	// nil value hides an entry-request key). The view is rebuilt from the journal
	// every poll, so they are re-applied to each rebuilt view.
	StratInfo map[string]any `json:",omitempty"`
	// MaxPftRate/MaxDrawDown are the running extremes of the view's profit.
	MaxPftRate, MaxDrawDown float64 `json:",omitempty"`
	// ExitSig/ExitFull: the last explicit reduction command (tag/size) and whether
	// it covered the whole position held when it was accepted.
	ExitSig  string `json:",omitempty"`
	ExitFull bool   `json:",omitempty"`
	// EndTag/EndReason/EndCancel/EndMS describe why an entry that never filled
	// ended (hub_order_entry_end.go): the SimBroker exit tag, the owner's
	// reason code or message, whether the strategy itself cancelled it, and when.
	// EndNotified is set in the same journal save that queues the OdChgExitFill
	// delivery, so the callback is produced exactly once.
	EndTag, EndReason string `json:",omitempty"`
	EndCancel         bool   `json:",omitempty"`
	EndMS             int64  `json:",omitempty"`
	EndNotified       bool   `json:",omitempty"`

	// Memory only (never journaled). viewSettled: the lot's latest view was built while the lot was settled (see
	// settled) and nothing has touched the lot since, so the page-end settle does not rebuild it. settledAtMS:
	// when that view was built, on the committer's clock; it starts the retention of the lot (retireSettledLotsLocked).
	viewSettled bool
	settledAtMS int64
}

// settled reports a lot that is over for good: flat at the owner with no pending definition, and either
// copied to the order history (a lot that filled) or an entry that ended without a fill and was announced (there
// is nothing to copy). Its view and journal record are then only kept for the callbacks and lookups that may still
// refer to it, and an event that touches it again reopens it (seatLotLocked).
func (l *HubProjectedLot) settled() bool {
	return l.Terminal && (l.Archived || l.Entered == 0 && l.Exited == 0 && l.EndNotified)
}

// protectionExitTagLocked names the protection that executed the exit fill being
// replayed. Signal: PendingOrder.LastProtection, set by the owner when it commits
// a protection reduction and cleared when an explicit exit is installed. The
// pending definition is the page's latest one, so it is exact for one reduction
// per poll page, which holds because a ladder's next rung is only installed after
// the previous one was observed. Empty means: not a protection exit, or the
// definition is gone and nothing could be determined.
func (m *TSOrderMgr) protectionExitTagLocked(k string, lot *HubProjectedLot) string {
	p, ok := m.Pending[k]
	if !ok {
		return ""
	}
	kind := p.Order.LastProtection
	if kind == "" && p.Order.Exit != nil {
		kind = p.Order.LastNativeProtection
	}
	var payload TimeSeriesEntryPayload
	if kind == "" || json.Unmarshal(lot.Record.Metadata.Payload, &payload) != nil {
		return ""
	}
	req := payload.Request
	switch kind {
	case ledger.StopLossProtection:
		if req.StopLossTag != "" {
			return req.StopLossTag
		}
		return core.ExitTagStopLoss
	case ledger.TrailingProtection:
		return core.ExitTagTrailingStop
	case ledger.TakeProfitProtection:
		// The ladder keeps its active rung until the owner's execution of it was
		// observed, so at replay time Index is the rung that just fired.
		if plan := m.Journal.Plans[k]; plan != nil && plan.Ladder != nil && plan.Ladder.Index >= 0 && plan.Ladder.Index < len(plan.Ladder.Rungs) {
			if tag := plan.Ladder.Rungs[plan.Ladder.Index].Tag; tag != "" {
				return tag
			}
		}
		if req.TakeProfitTag != "" {
			return req.TakeProfitTag
		}
		return core.ExitTagTakeProfit
	}
	return ""
}

func (m *TSOrderMgr) projectionName() string { return "hub-ts/" + m.Journal.Session }

func hubLotKey(strategy ledger.StrategyID, lot ledger.VirtualLotID) string {
	return string(strategy) + "\x00" + string(lot)
}

// Delivery ownership.
//
// Folding the projection into the journal and running strategy callbacks
// (deliverPending, deliverDrops) happen under one ownership, held by one
// goroutine at a time and identified by that goroutine:
//
//   - another goroutine (the ticker in run, a bar feed, an API call) waits until
//     the owner releases it and then does its own work, so every public call
//     returns only after the facts committed before it were folded and their
//     callbacks ran;
//   - the owner itself may come back in through a callback it is running
//     (requests flushed by deliver, or a strategy calling the manager directly).
//     That acquisition nests: it never waits, and the section flags tell it what
//     the outer frames are already doing (polling: the running poll folds the
//     rest; draining: the running drain picks up newly queued drops).
//
// Callbacks therefore never run concurrently and never out of journal order.
// m.mu is not held while waiting for the ownership or while a callback runs. A
// callback must not block on another goroutine that calls the manager.
type hubDeliveryOwner struct {
	gid   uint64        // owning goroutine, 0 when free
	depth int           // acquisitions held by gid
	free  chan struct{} // closed when gid releases the ownership
	// Sections the owner is inside; written and read only by the owner, under mu.
	polling, draining bool
}

// hubGoroutineID returns the id of the calling goroutine. Go exposes it only in
// the header of a stack trace ("goroutine 12 [running]:").
func hubGoroutineID() uint64 {
	var buf [64]byte
	b := bytes.TrimPrefix(buf[:runtime.Stack(buf[:], false)], []byte("goroutine "))
	if i := bytes.IndexByte(b, ' '); i > 0 {
		if id, err := strconv.ParseUint(string(b[:i]), 10, 64); err == nil && id != 0 {
			return id
		}
	}
	panic("biz: goroutine id unavailable")
}

// acquireDelivery takes the delivery ownership for the calling goroutine,
// waiting while another goroutine holds it. It fails only when the manager is
// shut down while waiting. Every success is paired with releaseDelivery.
func (m *TSOrderMgr) acquireDelivery() error {
	me := hubGoroutineID()
	m.Mu.LockClean() // the ownership is memory only
	for m.delivery.gid != 0 && m.delivery.gid != me {
		free := m.delivery.free
		m.Mu.Unlock()
		select {
		case <-free:
		case <-m.Ctx.Done():
			return m.Ctx.Err()
		}
		m.Mu.LockClean()
	}
	if m.delivery.gid == 0 {
		m.delivery.gid, m.delivery.free = me, make(chan struct{})
	}
	m.delivery.depth++
	m.Mu.Unlock()
	return nil
}

// tryAcquireDelivery takes the delivery ownership only when no other goroutine holds it.
func (m *TSOrderMgr) tryAcquireDelivery() bool {
	me := hubGoroutineID()
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	if m.delivery.gid != 0 && m.delivery.gid != me {
		return false
	}
	if m.delivery.gid == 0 {
		m.delivery.gid, m.delivery.free = me, make(chan struct{})
	}
	m.delivery.depth++
	return true
}

func (m *TSOrderMgr) releaseDelivery() {
	m.Mu.LockClean()
	if m.delivery.depth--; m.delivery.depth == 0 {
		m.delivery.gid = 0
		close(m.delivery.free)
	}
	m.Mu.Unlock()
}

// poll folds committed facts in order. Snapshot hydration never supplies a
// historical callback's fill totals, prices, fees, or status. The journal is
// fsynced before ACK; callbacks carry stable IDs for crash-time deduplication.
func (m *TSOrderMgr) Poll(restore bool) error {
	if err := m.acquireDelivery(); err != nil {
		return err
	}
	return m.pollOwned(restore)
}

// pollIfFree folds committed facts unless another goroutine is delivering: that poll (or the next one) folds
// what the caller committed. An entry returns its committed order without waiting for another goroutine's
// callback, which may be blocked for as long as a strategy keeps it.
func (m *TSOrderMgr) pollIfFree() error {
	if !m.tryAcquireDelivery() {
		return nil
	}
	return m.pollOwned(false)
}

func (m *TSOrderMgr) pollOwned(restore bool) error {
	defer m.releaseDelivery()
	m.Mu.LockClean()
	if m.delivery.polling {
		// Only the owner gets here: a callback of the running poll called back
		// into the manager. The running poll folds what the callback committed.
		m.Mu.Unlock()
		return nil
	}
	m.delivery.polling = true
	m.Mu.Unlock()
	defer func() { m.Mu.LockClean(); m.delivery.polling = false; m.Mu.Unlock() }()
	if !restore {
		m.deliverDrops()
	}
	if err := m.deliverPending(); err != nil {
		return err
	}
	var dashboard *dashboardpkg.Stream
	var dashboardChanges []dashboardProjectionChange
	flushDashboardChanges := func() {
		for _, delivery := range dashboardChanges {
			dashboard.Publish(delivery.change, delivery.sourceID)
		}
		dashboardChanges = dashboardChanges[:0]
	}
	// The Hub cursor may already be durable when an acknowledgement fails.
	// Flush observed changes on that path too, since retry skips that cursor.
	defer flushDashboardChanges()
	for {
		pg, err := m.fetchPage()
		if err != nil {
			return err
		}
		page, name := pg.page, pg.name
		dashboard = m.Deps.Trading.DashboardStreamFor(m.Deps.DefaultAccount)
		for _, event := range page.Events {
			m.Mu.Lock()
			if event.Checkpoint <= m.Journal.Cursor {
				m.Mu.Unlock()
				continue
			}
			deliveries, err := m.foldEventLocked(event, pg.records, restore)
			if err != nil {
				m.Mu.Unlock()
				return err
			}
			m.Journal.Cursor = event.Checkpoint
			m.stamp.publish(m.Journal.Serial, m.Journal.Cursor)
			if !restore {
				m.Journal.PendingDeliveries = deliveries
			}
			err = m.saveLocked()
			m.Mu.Unlock()
			if err != nil {
				return err
			}
			if dashboard != nil && !restore {
				if len(event.Ledger) > 0 {
					dashboardChanges = append(dashboardChanges, dashboardProjectionChange{
						change: dashboardpkg.Change{Balance: true}, sourceID: event.ID,
					})
				}
				dashboardChanges = appendDashboardDeliveries(dashboardChanges, deliveries)
			}
			if err = m.deliverPending(); err != nil {
				return err
			}
			if !m.committer().capabilities().PageAdvance {
				if err = m.Config.Client.AdvanceProjection(m.Ctx, m.Config.Account, name, event.Checkpoint); err != nil {
					return err
				}
			}
		}
		endDeliveries, cursor, err := m.settleAndSavePage(page, pg.records, restore)
		if err != nil {
			return err
		}
		if dashboard != nil && !restore {
			dashboardChanges = appendDashboardDeliveries(dashboardChanges, endDeliveries)
			flushDashboardChanges()
		}
		if len(endDeliveries) > 0 {
			if err := m.deliverPending(); err != nil {
				return err
			}
		}
		if cursor > page.Cursor {
			if err := m.Config.Client.AdvanceProjection(m.Ctx, m.Config.Account, name, cursor); err != nil {
				return err
			}
		}
		if len(page.Events) == 0 || cursor >= page.Snapshot.Checkpoint {
			if !restore {
				return m.reportEditFailures()
			}
			return nil
		}
	}
}

// hubPage is one fetched projection page with the account's records indexed by lot.
type hubPage struct {
	name    string
	page    exacct.TimeSeriesProjectionPage
	records map[string]exacct.TimeSeriesProjectionRecord
}

// fetchPage reads the next page of committed events from the owner and validates its sequence.
func (m *TSOrderMgr) fetchPage() (*hubPage, error) {
	m.Mu.LockClean() // reads the journal; its only write is m.Pending, which is memory
	keys := make([]exacct.TimeSeriesLotKey, 0, len(m.Journal.Lots))
	for _, l := range m.Journal.Lots {
		if !l.Terminal {
			keys = append(keys, l.Record.TimeSeriesLotKey)
		}
	}
	name := m.projectionName()
	var takeovers []ledger.StrategyID
	if _, id := m.hubTakeoverScope(); id != "" {
		takeovers = []ledger.StrategyID{id}
	}
	m.Mu.Unlock()
	var page exacct.TimeSeriesProjectionPage
	err := m.retryHub("projection", false, func() (e error) {
		page, e = m.Config.Client.TimeSeriesProjection(m.Ctx, m.Config.Account, exacct.TimeSeriesProjectionRequest{Name: name, Limit: 512, Lots: keys, Takeovers: takeovers})
		return
	})
	if err != nil {
		return nil, err
	}
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	if page.Cursor > m.Journal.Cursor {
		return nil, errors.New("biz: Hub projection cursor ahead of durable robot state")
	}
	m.Pending = map[string]ledger.PendingDefinition{}
	for _, p := range page.Pending {
		m.Pending[hubLotKey(p.Order.Strategy, p.Order.Lot)] = p
	}
	records := map[string]exacct.TimeSeriesProjectionRecord{}
	for _, r := range page.Records {
		if b, ok := m.Config.Bridge.Strategies[r.Metadata.StrategyName]; ok && b.ID == r.Strategy {
			records[hubLotKey(r.Strategy, r.Lot)] = r
		}
	}
	previous := page.Cursor
	for _, event := range page.Events {
		if event.ID == "" || event.Checkpoint <= previous || event.Checkpoint > page.Snapshot.Checkpoint {
			return nil, errors.New("biz: invalid Hub projection event sequence")
		}
		previous = event.Checkpoint
	}
	if len(page.Events) == 0 && m.Journal.Cursor < page.Snapshot.Checkpoint {
		return nil, errors.New("biz: Hub projection event gap")
	}
	return &hubPage{name: name, page: page, records: records}, nil
}

// foldEventLocked applies one committed event to the journal's lots (page events -> fold lots -> allocate fees ->
// build views) and returns the callbacks it produces, in order. The caller holds m.mu and saves the journal.
func (m *TSOrderMgr) foldEventLocked(event exacct.CommittedEvent, records map[string]exacct.TimeSeriesProjectionRecord, restore bool) ([]hubOrderDelivery, error) {
	var err error
	var accepted exacct.StrategyAcceptedEvent
	if event.Kind == "StrategyAccepted" {
		if err = json.Unmarshal(event.Payload, &accepted); err != nil {
			return nil, err
		}
	}
	affected, err := timeSeriesEventLots(event)
	if err != nil {
		return nil, err
	}
	var fillOrderID, venueOrder string
	if event.Kind == "OrderState" {
		var changed exacct.OrderStateEvent
		if err = json.Unmarshal(event.Payload, &changed); err != nil {
			return nil, err
		}
		kinds := map[string]ledger.IntentKind{}
		for _, a := range changed.Allocations {
			kinds[hubLotKey(a.Strategy, a.Lot)] = a.Kind
		}
		m.Journal.OrderKinds[changed.OrderID] = kinds
		if !m.Config.Replay { // simulated order ids are not the exchange's
			venueOrder = changed.ExchangeID
		}
	}
	if event.Kind == "ExchangeFill" {
		var fill ledger.FillReport
		if err = json.Unmarshal(event.Payload, &fill); err != nil {
			return nil, err
		}
		fillOrderID = fill.OrderID
	}
	costs, err := m.eventCostsLocked(event, records)
	if err != nil {
		return nil, err
	}
	orderedKeys := make([]exacct.TimeSeriesLotKey, 0, len(affected))
	for key := range affected {
		orderedKeys = append(orderedKeys, key)
	}
	sort.Slice(orderedKeys, func(i, j int) bool {
		if orderedKeys[i].Strategy != orderedKeys[j].Strategy {
			return orderedKeys[i].Strategy < orderedKeys[j].Strategy
		}
		return orderedKeys[i].Lot < orderedKeys[j].Lot
	})
	var deliveries []hubOrderDelivery
	for _, key := range orderedKeys {
		if _, retired := m.Journal.Retired[hubLotKey(key.Strategy, key.Lot)]; retired {
			continue // a settled lot dropped from the journal: nothing is left to fold into (ts_order_retention.go)
		}
		record, ok := records[hubLotKey(key.Strategy, key.Lot)]
		if !ok {
			continue
		}
		out, err := m.foldLotLocked(event, key, record, accepted, fillOrderID, venueOrder, costs, restore)
		if err != nil {
			return nil, err
		}
		deliveries = append(deliveries, out...)
	}
	return deliveries, nil
}

// seatLotLocked finds or creates the journal lot an event touches and installs the metadata the event carries.
func (m *TSOrderMgr) seatLotLocked(event exacct.CommittedEvent, key exacct.TimeSeriesLotKey, record exacct.TimeSeriesProjectionRecord, accepted exacct.StrategyAcceptedEvent) (string, *HubProjectedLot) {
	k := hubLotKey(key.Strategy, key.Lot)
	if accepted.Metadata != nil && accepted.Strategy == key.Strategy && accepted.Lot == key.Lot {
		record.Metadata = *accepted.Metadata
	}
	lot := m.Journal.Lots[k]
	if lot != nil {
		lot.viewSettled = false // an event touches the lot: its view is rebuilt on this page
	}
	if lot != nil && lot.Archived && m.committer().capabilities().SettledLotsFrozen {
		lot.Archived = false // a later event touches a settled lot: rebuild its view on this page
	}
	if lot == nil {
		lot = &HubProjectedLot{Record: record}
		m.Journal.Lots[k] = lot
	} else if lot.Provisional {
		lot.Provisional = false
		lot.Record = record
	} else if event.Kind == "StrategyAccepted" {
		lot.Record = record
	}
	if event.Kind == "StrategyAccepted" && accepted.Strategy == key.Strategy && accepted.Lot == key.Lot {
		m.captureEntryEndLocked(lot, accepted)
	}
	return k, lot
}

// foldLotLocked applies one committed event to one lot of the journal and returns the callbacks it produces.
func (m *TSOrderMgr) foldLotLocked(event exacct.CommittedEvent, key exacct.TimeSeriesLotKey, record exacct.TimeSeriesProjectionRecord, accepted exacct.StrategyAcceptedEvent, fillOrderID, venueOrder string, costs map[int64]dnum.Dec, restore bool) ([]hubOrderDelivery, error) {
	var out []hubOrderDelivery
	k, lot := m.seatLotLocked(event, key, record, accepted)
	if venueOrder != "" {
		var changed exacct.OrderStateEvent
		if json.Unmarshal(event.Payload, &changed) == nil {
			lot.noteVenueOrder(changed.Allocations, key, venueOrder)
		}
	}
	for _, entry := range event.Ledger {
		if entry.Strategy != key.Strategy || entry.Lot != key.Lot {
			continue
		}
		leg := lot.fold(entry, lot.Record.Metadata.Short, m.Journal.OrderKinds[fillOrderID][k])
		lot.Realized = lot.Realized.Add(entry.RealizedPnL)
		if entry.Kind == "Funding" {
			lot.Funding = lot.Funding.Add(entry.CashDelta)
		}
		if leg.Steps == 0 {
			continue
		}
		isEnter := leg.Entry
		notional := costs[entry.ID]
		exact := m.eventExact[entry.ID]
		if isEnter {
			lot.EntryCost = lot.EntryCost.Add(notional)
			lot.EntryExact = lot.EntryExact.Add(exact)
			lot.EntryMS = entry.AtMS
		} else {
			lot.ExitCost = lot.ExitCost.Add(notional)
			lot.ExitExact = lot.ExitExact.Add(exact)
			lot.ExitMS = entry.AtMS
			if event.Kind == exacct.ExternalReductionKind {
				lot.AutoExitTag = core.ExitTagThird // closed outside the robot
				lot.AutoExitTags = append(lot.AutoExitTags, lot.AutoExitTag)
				lot.noteExternalExit(event.Payload)
			}
			if event.Kind == "ExchangeFill" || event.Kind == "InternalFill" {
				// Last reduction wins; an explicit exit resets it to "".
				lot.AutoExitTag = m.protectionExitTagLocked(k, lot)
				if lot.AutoExitTag != "" {
					lot.AutoExitTags = append(lot.AutoExitTags, lot.AutoExitTag)
				}
			}
		}
		visible, e := m.viewLocked(lot, false)
		if e != nil {
			return nil, e
		}
		visible.Info["shared_event_id"] = event.ID
		visible.Info["shared_event_fee"] = entry.Fee.String()
		visible.Info["shared_cumulative_fee"] = lot.Fees.String()
		kind := strat.OdChgEnterFill
		if !isEnter {
			kind = strat.OdChgExitFill
		}
		out = append(out, hubOrderDelivery{visible, kind, fmt.Sprintf("%s/%d", event.ID, entry.ID), true, isEnter})
	}
	if event.Kind == "StrategyAccepted" && accepted.Rejected != "" && accepted.Kind == ledger.ExitIntent && accepted.Strategy == key.Strategy && accepted.Lot == key.Lot {
		// The venue refused the lot's exit: the position stays open, the strategy hears of it once as a
		// typed rejection (no exit callback: nothing was exited).
		if !restore && m.Deps.Strategies != nil {
			if visible, e := m.viewLocked(lot, false); e == nil {
				m.Deps.Strategies.NotifyOrderRejected(m.Deps.DefaultAccount, visible, accepted.Rejected, false)
			}
		}
	} else if event.Kind == "StrategyAccepted" && !hubFollowupID(accepted.CommandID) && !hubEditID(accepted.CommandID) {
		visible, e := m.viewLocked(lot, false)
		if e != nil {
			return nil, e
		}
		kind := strat.OdChgEnter
		if accepted.Kind == ledger.ExitIntent {
			kind = strat.OdChgExit
		}
		visible.Info["shared_event_id"] = event.ID
		out = append(out, hubOrderDelivery{Order: visible, Kind: kind, ID: event.ID})
	}
	// An unfilled entry that ended is reported once, by its OdChgExitFill at
	// the end of the page (as SimBroker does); its order-state events
	// would only show a dead order.
	if event.Kind == "OrderState" && !m.EntryEndedLocked(k, lot, 0) && m.reportsOrderState(event) {
		visible, e := m.viewLocked(lot, false)
		if e != nil {
			return nil, e
		}
		visible.Info["shared_event_id"] = event.ID
		out = append(out, hubOrderDelivery{Order: visible, Kind: strat.OdChgOrderChanged, ID: event.ID + "/" + string(key.Lot)})
	}
	return out, nil
}

// settleAndSavePage is the end of a projection page: the settle, then the save. The settle of a page without news
// changes nothing, so it takes the lock without marking the journal and marks each mutation it makes itself
// (settlePageLocked and what it calls, audited one by one). A page that ended entries has callbacks to deliver, so
// its save is a persist point; otherwise the save is skipped when nothing was marked. It returns the journal's
// cursor, read under the lock, for the acknowledgement to the owner.
func (m *TSOrderMgr) settleAndSavePage(page exacct.TimeSeriesProjectionPage, records map[string]exacct.TimeSeriesProjectionRecord, restore bool) ([]hubOrderDelivery, int64, error) {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	endDeliveries, err := m.settlePageLocked(page, records, restore)
	if err != nil {
		return nil, 0, err
	}
	if len(endDeliveries) > 0 {
		err = m.saveLocked() // deliveries follow: a persist point
	} else {
		err = m.saveIfChangedLocked()
	}
	return endDeliveries, m.Journal.Cursor, err
}

// settlePageLocked runs once the page's events were folded: it installs the owner's latest definitions, reconciles
// ladders/OCO groups, rebuilds every lot's latest view and reports the entries that ended. The caller holds m.mu.
func (m *TSOrderMgr) settlePageLocked(page exacct.TimeSeriesProjectionPage, records map[string]exacct.TimeSeriesProjectionRecord, restore bool) ([]hubOrderDelivery, error) {
	// Latest metadata/protection definitions are presentation only, installed
	// after event replay so later exits cannot leak into earlier entry callbacks.
	for k, r := range records {
		if l := m.Journal.Lots[k]; l != nil && m.Journal.Cursor >= page.Snapshot.Checkpoint && !reflect.DeepEqual(l.Record, r) {
			l.Record = r
			l.viewSettled = false
			m.markDirtyLocked()
		}
	}
	if m.Journal.Cursor >= page.Snapshot.Checkpoint {
		if e := m.adoptTakeoversLocked(page, records); e != nil {
			return nil, e
		}
	}
	held := map[string]int64{}
	for _, l := range page.Snapshot.Lots {
		held[hubLotKey(l.Strategy, l.ID)] = l.SignedSteps
	}
	if m.Journal.Cursor >= page.Snapshot.Checkpoint {
		// Ladder rungs / OCO siblings: owner facts are fully replayed here.
		if e := m.orchestrateLocked(page.Snapshot); e != nil {
			return nil, e
		}
	}
	m.trackUnknownLocked(page.Snapshot)
	complete := m.Journal.Cursor >= page.Snapshot.Checkpoint
	var endDeliveries []hubOrderDelivery
	frozen := m.committer().capabilities().SettledLotsFrozen
	sweep := m.newSettleSweep()
	for key, lot := range m.Journal.Lots {
		if frozen && lot.Archived && lot.Terminal {
			continue
		}
		_, active := m.Pending[key]
		if terminal := !active && held[key] == 0; lot.Terminal != terminal {
			lot.Terminal = terminal
			lot.viewSettled = false
			m.markDirtyLocked()
		}
		if sweep.viewStands(key, lot) {
			continue // settled and untouched since its view was built: that view stands
		}
		newEnd := complete && m.MarkEntryEndLocked(key, lot, held[key]) // marks the journal when it returns true
		od, e := m.viewLocked(lot, true)
		if e != nil {
			return nil, e
		}
		// A lot is history once it is flat, its entry can no longer fill and
		// the page was fully replayed (earlier pages lack the final fills). The
		// owner may keep the pending definition of such a lot, so Terminal is
		// not the trigger.
		if !lot.Archived && od.Status == ormo.InOutStatusFullExit && held[key] == 0 && m.Journal.Cursor >= page.Snapshot.Checkpoint {
			entry := m.Pending[key].Order
			entryOpen := active && !entry.Canceled && entry.Entry.State != ledger.Expired && entry.Entry.State != ledger.Canceled && entry.Entry.QuantitySteps > entry.Entry.FilledSteps
			if !entryOpen {
				// a replay keeps no order history: nothing remains to be offered
				if archived := !m.committer().archives() || m.archiver.archive(m.Deps, od, timeSeriesArchiveKey(m.Config.Account, lot.Record.Strategy, lot.Record.Lot)); archived {
					lot.Archived = true
					m.markDirtyLocked()
				}
			}
		}
		ods, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
		lock.Lock()
		ods[od.ID] = od
		lock.Unlock()
		sweep.viewBuilt(key, lot)
		// Journals written before entry-end callbacks existed hold ended lots
		// that were announced differently: they are marked, not announced.
		if newEnd && !restore && m.Journal.EndNotifyInit {
			endDeliveries = append(endDeliveries, hubOrderDelivery{Order: od, Kind: strat.OdChgExitFill, ID: hubEndDeliveryID(lot), Fill: lot.EndCancel})
			if exacct.IsRejectionCode(lot.EndReason) {
				// the owner ended the entry for a typed reason (risk, venue refusal...): one EvtOrderRejected
				od.Info["reject_code"] = lot.EndReason
				m.reportEntryRejected(od, lot.EndReason)
			}
		}
	}
	if complete && !m.Journal.EndNotifyInit {
		m.Journal.EndNotifyInit = true
		m.markDirtyLocked()
	}
	sweep.retire(complete && !restore)
	if len(endDeliveries) > 0 {
		sort.Slice(endDeliveries, func(i, j int) bool { return endDeliveries[i].ID < endDeliveries[j].ID })
		// (the page's save is a persist point whenever deliveries are returned: settleAndSavePage)
		m.Journal.PendingDeliveries = append(m.Journal.PendingDeliveries, endDeliveries...)
	}
	m.publishJobsLocked()
	if page.Reconciled {
		m.Deps.Orders.SetSyncStamp(m.Deps.DefaultAccount, max(int64(1), m.Deps.Clock.TimeMS()))
	}
	return endDeliveries, nil
}

type hubFillTotal struct {
	Steps int64
	Cost  dnum.Dec
	Exact dnum.Dec `json:",omitzero"` // as HubProjectedLot.EntryExact, inverse only
}

// exactScale is the decimal scale of the unrounded inverse notionals.
const exactScale = 24

// exactNotional is steps x face / price of an inverse contract at exactScale; zero for other instruments.
func exactNotional(i ledger.Instrument, steps int64, price dnum.Dec) dnum.Dec {
	if !i.IsInverse() || !price.IsPositive() {
		return dnum.Zero
	}
	return dnum.NewFromInt(steps).Mul(i.QuantityStep).Mul(i.ContractSize).DivRound(price, exactScale)
}

// viewAverage is the average price of steps of a lot worth cost at the money scale. An inverse lot averages its
// unrounded notionals, unless they miss part of the lot (a lot adopted or journaled without them).
func viewAverage(i ledger.Instrument, steps int64, cost, exact dnum.Dec) dnum.Dec {
	if exact.IsPositive() && !exact.Sub(cost).Abs().GreaterThan(dnum.New(1000, -i.MoneyScale)) {
		return i.AveragePrice(steps, exact)
	}
	return i.AveragePrice(steps, cost)
}

// Reconstruct the same exact notional allocation used by the account ledger.
// Cumulative reports are differences of frozen venue highwaters, not a new
// execution at the lifetime average price.
func (m *TSOrderMgr) eventCostsLocked(event exacct.CommittedEvent, records map[string]exacct.TimeSeriesProjectionRecord) (map[int64]dnum.Dec, error) {
	costs := map[int64]dnum.Dec{}
	m.eventExact = nil
	instrument := m.eventInstrument(event, records)
	if instrument.ID == "" {
		return costs, nil
	}
	switch event.Kind {
	case "InternalFill":
		return m.internalFillCosts(event, instrument, costs)
	case "TerminalSettlement", "OptionExpiry":
		return m.settlementCosts(event, instrument, costs)
	case "ExchangeFill":
		return m.exchangeFillCosts(event, instrument, costs)
	case exacct.ExternalReductionKind:
		return m.externalReductionCosts(event, costs)
	}
	return costs, nil
}

// externalReductionCosts gives each lot posting of an alignment the value the owner booked for it.
func (m *TSOrderMgr) externalReductionCosts(event exacct.CommittedEvent, costs map[int64]dnum.Dec) (map[int64]dnum.Dec, error) {
	var reduction exacct.ExternalReduction
	if err := json.Unmarshal(event.Payload, &reduction); err != nil {
		return nil, err
	}
	for _, e := range event.Ledger {
		for _, lot := range reduction.Lots {
			if e.Strategy == lot.Strategy && e.Lot == lot.Lot {
				costs[e.ID] = lot.Notional
			}
		}
	}
	return costs, nil
}

// eventInstrument resolves the instrument of the first lot-carrying ledger entry that has a projection record.
func (m *TSOrderMgr) eventInstrument(event exacct.CommittedEvent, records map[string]exacct.TimeSeriesProjectionRecord) ledger.Instrument {
	for _, e := range event.Ledger {
		if e.Strategy == "" || e.Lot == "" {
			continue
		}
		if r, ok := records[hubLotKey(e.Strategy, e.Lot)]; ok {
			return m.Config.Bridge.Instruments[r.Metadata.Symbol]
		}
	}
	return ledger.Instrument{}
}

func absQty(n int64) int64 {
	if n < 0 {
		return -n
	}
	return n
}

// setExact records the unrounded notional of one ledger entry of the event being folded.
func (m *TSOrderMgr) setExact(id int64, value dnum.Dec) {
	if value.IsZero() {
		return
	}
	if m.eventExact == nil {
		m.eventExact = map[int64]dnum.Dec{}
	}
	m.eventExact[id] = value
}

func (m *TSOrderMgr) internalFillCosts(event exacct.CommittedEvent, instrument ledger.Instrument, costs map[int64]dnum.Dec) (map[int64]dnum.Dec, error) {
	var match ledger.InternalMatch
	if err := json.Unmarshal(event.Payload, &match); err != nil {
		return nil, err
	}
	units, _ := match.Quote.Bid.Add(match.Quote.Ask).Div(dnum.NewFromInt(2)).QuoRem(instrument.PriceTick, 0)
	price := units.Mul(instrument.PriceTick)
	for _, e := range event.Ledger {
		if e.Strategy == "" || e.Lot == "" {
			continue
		}
		costs[e.ID] = instrument.Notional(absQty(e.QuantityDelta), price)
		m.setExact(e.ID, exactNotional(instrument, absQty(e.QuantityDelta), price))
	}
	return costs, nil
}

func (m *TSOrderMgr) settlementCosts(event exacct.CommittedEvent, instrument ledger.Instrument, costs map[int64]dnum.Dec) (map[int64]dnum.Dec, error) {
	var price dnum.Dec
	if event.Kind == "TerminalSettlement" {
		var e exacct.TerminalSettlement
		if err := json.Unmarshal(event.Payload, &e); err != nil {
			return nil, err
		}
		price = e.CashValue
	} else {
		var e exacct.OptionExpiry
		if err := json.Unmarshal(event.Payload, &e); err != nil {
			return nil, err
		}
		price = instrument.OptionPayoff(e.Fixing)
	}
	for _, e := range event.Ledger {
		if e.Strategy != "" && e.Lot != "" {
			costs[e.ID] = instrument.Notional(absQty(e.QuantityDelta), price)
			m.setExact(e.ID, exactNotional(instrument, absQty(e.QuantityDelta), price))
		}
	}
	return costs, nil
}

func (m *TSOrderMgr) exchangeFillCosts(event exacct.CommittedEvent, instrument ledger.Instrument, costs map[int64]dnum.Dec) (map[int64]dnum.Dec, error) {
	var fill ledger.FillReport
	if err := json.Unmarshal(event.Payload, &fill); err != nil {
		return nil, err
	}
	old := m.Journal.FillTotals[fill.OrderID]
	cost := fill.Cost
	if cost.IsZero() {
		cost = instrument.Notional(fill.Steps, fill.Price)
	}
	exact := exactNotional(instrument, fill.Steps, fill.Price)
	if fill.Cumulative {
		m.Journal.FillTotals[fill.OrderID] = hubFillTotal{fill.Steps, cost, exact}
		cost = cost.Sub(old.Cost)
		if exact.IsPositive() {
			exact = exact.Sub(old.Exact)
		}
	} else {
		m.Journal.FillTotals[fill.OrderID] = hubFillTotal{old.Steps + fill.Steps, old.Cost.Add(cost), old.Exact.Add(exact)}
	}
	var steps int64
	for _, e := range event.Ledger {
		if e.Strategy != "" && e.Lot != "" {
			steps += absQty(e.QuantityDelta)
		}
	}
	if steps == 0 {
		return costs, nil
	}
	allocateFillCost(event, instrument, cost, steps, costs)
	if exact.IsPositive() {
		for _, e := range event.Ledger {
			if n := absQty(e.QuantityDelta); e.Strategy != "" && e.Lot != "" && n > 0 {
				m.setExact(e.ID, exact.Mul(dnum.NewFromInt(n)).DivRound(dnum.NewFromInt(steps), exactScale))
			}
		}
	}
	return costs, nil
}

// allocateFillCost splits cost over the lot entries by quantity at the money scale; the rounding residual is
// handed out one unit at a time in ledger order and the remainder lands on the last entry.
func allocateFillCost(event exacct.CommittedEvent, instrument ledger.Instrument, cost dnum.Dec, steps int64, costs map[int64]dnum.Dec) {
	residual := cost
	last := int64(0)
	for _, e := range event.Ledger {
		if e.Strategy == "" || e.Lot == "" {
			continue
		}
		n := absQty(e.QuantityDelta)
		if n == 0 {
			continue
		}
		part, _ := cost.Mul(dnum.NewFromInt(n)).QuoRem(dnum.NewFromInt(steps), instrument.MoneyScale)
		costs[e.ID] = part
		residual = residual.Sub(part)
		last = e.ID
	}
	unit := dnum.New(1, -instrument.MoneyScale)
	for _, e := range event.Ledger {
		if e.Strategy == "" || e.Lot == "" || e.QuantityDelta == 0 {
			continue
		}
		if residual.GreaterThanOrEqual(unit) {
			costs[e.ID] = costs[e.ID].Add(unit)
			residual = residual.Sub(unit)
		}
		if e.ID == last {
			costs[e.ID] = costs[e.ID].Add(residual)
		}
	}
}

type hubOrderDelivery struct {
	Order         *ormo.InOutOrder
	Kind          int
	ID            string
	Fill, IsEnter bool
}

type dashboardProjectionChange struct {
	change   dashboardpkg.Change
	sourceID string
}

func appendDashboardDeliveries(changes []dashboardProjectionChange, deliveries []hubOrderDelivery) []dashboardProjectionChange {
	for _, delivery := range deliveries {
		if delivery.Order.ID > 0 {
			changes = append(changes, dashboardProjectionChange{
				change: dashboardpkg.Change{OrderID: delivery.Order.ID, Kind: delivery.Kind}, sourceID: delivery.ID,
			})
		}
	}
	return changes
}

func (m *TSOrderMgr) deliver(d hubOrderDelivery) {
	d.Order = d.Order.Clone()
	d.Order.BindState(m.Deps.Orders)
	d.Order.SetInfoHook(m.infoHook(d.Order.ID))
	for _, key := range []string{ormo.OdInfoStopLoss, ormo.OdInfoTakeProfit} {
		if value, ok := d.Order.Info[key]; ok {
			if typed, ok := value.(*ormo.TriggerState); ok {
				d.Order.Info[key] = typed.Clone()
			} else {
				body, err := json.Marshal(value)
				if err == nil {
					var trigger ormo.TriggerState
					if json.Unmarshal(body, &trigger) == nil {
						d.Order.Info[key] = &trigger
					}
				}
			}
		}
	}

	m.Mu.LockClean() // reads the job table only
	job := m.jobOfOrderLocked(d.Order)
	m.Mu.Unlock()
	fn := func() {
		if d.Fill && m.callback != nil {
			m.callback(d.Order, d.IsEnter)
		}
		m.Deps.Strategies.FireOdChange(m.Deps.DefaultAccount, d.Order, d.Kind)
		if job != nil {
			m.refreshJobForCallback(job, d.Order)
			applyHedgeOff(job, d.Order, d.Kind)
			if job.Strat.OnOrderChange != nil {
				job.Strat.OnOrderChange(job, d.Order, d.Kind)
			}
		}
	}
	if job != nil {
		engine.Of(job).WithOrderEvent(d.ID, fn)
		// Requests queued by the callback carry event-derived command IDs and
		// are submitted before the delivery is acknowledged, so a crash
		// replays callback and flush with identical IDs. m.mu is not held.
		flushCallbackOrders(m.Deps, job, m.ProcessOrders)
	} else {
		fn()
	}
}

// viewEntryAmount is the order size a view shows: the size the entry was submitted with, shrunk to what the
// owner still holds when part of the unfilled entry was cancelled, and the filled size once the remainder can
// never fill.
func viewEntryAmount(payload *TimeSeriesEntryPayload, requested float64, p ledger.PendingDefinition, lot *HubProjectedLot, instrument ledger.Instrument, latest bool) float64 {
	amount := requested
	if payload.QuantitySteps > 0 {
		amount = dnum.NewFromInt(payload.QuantitySteps).Mul(instrument.QuantityStep).InexactFloat64()
	}
	// a cancellation of part of the unfilled entry shrinks the owner's entry below the size it was submitted with
	if latest && payload.QuantitySteps > 0 && p.Order.Entry.QuantitySteps > 0 && p.Order.Entry.QuantitySteps < payload.QuantitySteps {
		amount = dnum.NewFromInt(p.Order.Entry.QuantitySteps).Mul(instrument.QuantityStep).InexactFloat64()
	}
	if payload.QuantitySteps == 0 && p.Order.Entry.QuantitySteps > 0 {
		amount = dnum.NewFromInt(p.Order.Entry.QuantitySteps).Mul(instrument.QuantityStep).InexactFloat64()
	}
	// An entry whose remainder was cancelled/expired will never fill further:
	// what was entered is the order's size (the payload keeps the original size).
	if latest && lot.Entered > 0 && (p.Order.Canceled || p.Order.Entry.State == ledger.Canceled || p.Order.Entry.State == ledger.Expired || p.Order.Entry.State == ledger.Filled) {
		amount = dnum.NewFromInt(lot.Entered).Mul(instrument.QuantityStep).InexactFloat64()
	}
	if amount == 0 {
		amount = dnum.NewFromInt(lot.Entered).Mul(instrument.QuantityStep).InexactFloat64()
	}
	return amount
}

// viewExit builds the exit leg of a view from the lot's exit fills and the owner's exit definition.
func viewExit(od *ormo.InOutOrder, lot *HubProjectedLot, p ledger.PendingDefinition, instrument ledger.Instrument, quantity dnum.Dec, latest bool) {
	r := lot.Record.Metadata
	od.ExitAt = lot.ExitMS
	od.Exit = &ormo.ExOrder{Symbol: r.Symbol, Amount: quantity.InexactFloat64(), Filled: dnum.NewFromInt(lot.Exited).Mul(instrument.QuantityStep).InexactFloat64(), UpdateAt: lot.ExitMS, Fee: lot.ExitFees.InexactFloat64(), FeeQuote: lot.ExitFees.InexactFloat64(), OrderType: banexg.OdTypeMarket, Side: banexg.OdSideSell}
	if r.Short {
		od.Exit.Side = banexg.OdSideBuy
	}
	if r.ExitQuantitySteps > 0 {
		od.Exit.Amount = dnum.NewFromInt(r.ExitQuantitySteps).Mul(instrument.QuantityStep).InexactFloat64()
	}
	if r.ExitConditions != nil {
		od.Exit.Price = r.ExitConditions.Limit.InexactFloat64()
		if od.Exit.Price > 0 {
			od.Exit.OrderType = banexg.OdTypeLimit
		}
		if r.ExitConditions.PostOnly {
			od.Exit.OrderType = core.OdTypeLimitMaker
		}
	}

	if lot.Exited > 0 {
		od.Exit.Average = viewAverage(instrument, lot.Exited, lot.ExitCost, lot.ExitExact).InexactFloat64()
		status, exitStatus, _ := exitProgress(lot.Entered, lot.Exited)
		od.Status = status
		if exitStatus == ormo.OdStatusClosed {
			od.Exit.Status = exitStatus
		}
	}
	if latest && p.Order.Exit != nil {
		od.Exit.Price = p.Order.Exit.Conditions.Limit.InexactFloat64()
		if od.Exit.Price > 0 {
			od.Exit.OrderType = banexg.OdTypeLimit
			if p.Order.Exit.Conditions.PostOnly {
				od.Exit.OrderType = core.OdTypeLimitMaker
			}
		}
	}
}

// viewExitTags labels a protection-closed lot with the reason of its last reduction.
func viewExitTags(od *ormo.InOutOrder, lot *HubProjectedLot) {
	r := lot.Record.Metadata
	// Partial reductions stay untagged (a tag marks the order closed for
	// CanClose); their sequence is kept in Info. Explicit exit tags win.
	tags := append([]string(nil), lot.AutoExitTags...)
	if od.ExitTag != "" && r.ExitQuantitySteps > 0 && !lot.ExitFull {
		// The explicit command reduced only part of the position. In backtest the
		// reduced part is split off and the rest stays untagged, so the remainder
		// remains open to custom exits (CanClose). A protection that ends the lot
		// later labels it; otherwise the last explicit tag stays.
		if od.Status == ormo.InOutStatusFullExit && lot.AutoExitTag != "" {
			od.ExitTag = lot.AutoExitTag
		} else if od.Status != ormo.InOutStatusFullExit {
			tags = append(tags, od.ExitTag)
			od.ExitTag = ""
		}
	}
	if len(tags) > 0 {
		od.Info["exit_tags"] = tags
	}
	if od.ExitTag == "" && od.Status == ormo.InOutStatusFullExit {
		od.ExitTag = lot.AutoExitTag
	}
}

func (m *TSOrderMgr) viewLocked(lot *HubProjectedLot, latest bool) (*ormo.InOutOrder, error) {
	r := lot.Record.Metadata
	var payload TimeSeriesEntryPayload
	if err := json.Unmarshal(r.Payload, &payload); err != nil {
		return nil, err
	}
	req := payload.Request
	instrument, ok := m.Config.Bridge.Instruments[r.Symbol]
	if !ok {
		return nil, errors.New("biz: projected Hub instrument is undeclared")
	}
	p := m.Pending[hubLotKey(lot.Record.Strategy, lot.Record.Lot)]
	m.captureExitScopeLocked(lot)
	amount := viewEntryAmount(&payload, req.Amount, p, lot, instrument, latest)
	quantity := dnum.NewFromInt(lot.Entered).Mul(instrument.QuantityStep)
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: r.OrderID, TaskID: m.Deps.Orders.GetTaskID(m.Deps.DefaultAccount), Symbol: r.Symbol, Sid: int64(payload.SID), Timeframe: r.TimeFrame, Short: r.Short, Strategy: r.StrategyName, EnterTag: r.EnterTag, ExitTag: r.ExitTag, Leverage: req.Leverage, Profit: lot.Realized.Add(lot.Funding).Sub(lot.Fees).InexactFloat64()}, Enter: &ormo.ExOrder{Enter: true, Symbol: r.Symbol, Amount: amount, Filled: quantity.InexactFloat64(), Price: req.Limit, Fee: lot.Fees.Sub(lot.ExitFees).InexactFloat64(), FeeQuote: lot.Fees.Sub(lot.ExitFees).InexactFloat64(), CreateAt: r.CreatedMS, UpdateAt: lot.EntryMS}, Info: map[string]any{}}
	for k, v := range payload.SourceInfo {
		od.Info[k] = v
	}
	if instrument.IsInverse() {
		// the order's own cost and profit formulas need the valuation terms (ormo.InOutOrder.Notional)
		od.SetLedger(&ormo.OrderLedger{Currency: instrument.SettlementCurrency, Multiplier: instrument.ContractSize.InexactFloat64(), Inverse: true})
	}
	m.drainStratInfoLocked(lot, r.OrderID, payload.SourceInfo)
	overlayStratInfo(od, lot)
	od.SetInfoHook(m.infoHook(r.OrderID))
	od.Info["shared_lot"], od.Info["shared_checkpoint"] = string(lot.Record.Lot), m.Journal.Cursor
	od.InitPrice, od.EnterAt, od.Stop = r.InitPrice.InexactFloat64(), r.CreatedMS, req.Stop
	// the settlement currency of Profit and the fees: reports convert by it and compare drawdowns on it
	od.SetLedger(&ormo.OrderLedger{Currency: instrument.SettlementCurrency, Multiplier: instrument.ContractSize.InexactFloat64(),
		Inverse: instrument.Valuation == ledger.ValuationInversePerpetual || instrument.Valuation == ledger.ValuationInverseFuture})
	if req.OrderType < 0 || req.OrderType >= len(core.OrderTypeEnums) {
		return nil, errors.New("biz: invalid projected Hub order style")
	}
	od.Enter.OrderType = core.OrderTypeEnums[req.OrderType]
	od.Enter.Side = banexg.OdSideBuy
	if r.Short {
		od.Enter.Side = banexg.OdSideSell
	}
	if status, enterStatus, ok := enterProgress(quantity.InexactFloat64(), amount); ok && quantity.IsPositive() {
		od.Status, od.Enter.Status = status, enterStatus
		od.Enter.Average = viewAverage(instrument, lot.Entered, lot.EntryCost, lot.EntryExact).InexactFloat64()
	}
	if lot.Exited > 0 || r.ExitQuantitySteps > 0 || latest && p.Order.Exit != nil {
		viewExit(od, lot, p, instrument, quantity, latest)
	}
	if latest && (p.Order.Canceled || lot.Terminal) && lot.Entered == 0 {
		od.Status = ormo.InOutStatusDelete
	}
	var owner *ledger.PendingOrder
	if latest {
		owner = &p.Order
	}
	var ladder *TpLadder
	if plan := m.Journal.Plans[hubLotKey(lot.Record.Strategy, lot.Record.Lot)]; plan != nil {
		ladder = plan.Ladder
	}
	for key, trigger := range protectionInfo(&req, ladder, owner) {
		od.Info[key] = trigger
	}
	od.Info[ormo.OdInfoCallbackPct], od.Info[ormo.OdInfoActivePrice] = req.CallbackPct, req.ActivationPrice
	viewExitTags(od, lot)
	if !m.Config.Replay {
		viewVenueFacts(od, lot, instrument.SettlementCurrency)
	}
	if latest {
		m.applyEntryEndLocked(lot, od)
	}
	m.applyProfitsLocked(lot, od, instrument)
	od.BindState(m.Deps.Orders)
	return od, nil
}

// PublishJobs hands the open orders to the bound jobs (see reconcileRolls).
func (m *TSOrderMgr) PublishJobs() {
	m.Mu.LockClean() // reads the job table and the order store; writes the jobs' projected orders, not the journal
	defer m.Mu.Unlock()
	m.publishJobsLocked()
}

// PublishFreshJobs folds every fact the journal has committed into the order store, then hands the open orders to
// the jobs: afterwards a job's view holds every fill the account has acknowledged. A roll reads the jobs' orders
// once, at the roll bar, so it asks for this first (see rolls.RollPositions).
func (m *TSOrderMgr) PublishFreshJobs() {
	_ = m.Poll(false)
	m.PublishJobs()
}

func (m *TSOrderMgr) publishJobsLocked() {
	ods, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
	lock.Lock()
	copy := make([]*ormo.InOutOrder, 0, len(ods))
	for _, od := range ods {
		copy = append(copy, od)
	}
	lock.Unlock()
	sort.Slice(copy, func(i, j int) bool { return copy[i].ID < copy[j].ID })
	for _, job := range m.Jobs {
		var long, short []*ormo.InOutOrder
		for _, od := range copy {
			if od.Strategy == job.Strat.Name && hubOwnsOrder(job, od) && od.Timeframe == job.TimeFrame && od.Status < ormo.InOutStatusFullExit {
				if od.Short {
					short = append(short, od)
				} else {
					long = append(long, od)
				}
			}
		}
		engine.Of(job).SetProjectedOrders(long, short)
	}
}

func initTSOrderMgr(deps *biz.RuntimeDeps, callback FnOdCb) {
	if existing := deps.Trading.OrderManager(deps.DefaultAccount); existing != nil {
		if k, ok := existing.(account.KindedMgr); !ok || k.AccountKind() != account.AccountHub {
			panic("biz: local manager must stop before Hub cutover")
		}
		return
	}
	manager, err := NewTSOrderMgr(deps, deps.HubOrderBridge, callback)
	if err != nil {
		panic(err)
	}
	deps.Trading.SetOrderManager(deps.DefaultAccount, manager)
	deps.Orders.SetSoftwareEditListener(manager.EditOrder)
	if deps.Strategies != nil {
		// contract rolls and ex-date events of the data layer (hub_roll.go)
		deps.Strategies.AddAdjEventSub(manager.ObserveAdjEvent)
	}
}

func (m *TSOrderMgr) deliverPending() error {
	m.Mu.LockClean()
	pending := append([]hubOrderDelivery(nil), m.Journal.PendingDeliveries...)
	m.Mu.Unlock()
	for _, d := range pending {
		m.deliver(d)
	}
	if len(pending) == 0 {
		return nil
	}
	m.Mu.Lock()
	defer m.Mu.Unlock()
	m.Journal.PendingDeliveries = nil
	return m.saveLocked()
}

// Restart hydration is deliberately callback-free. New committed events and a
// durable callback outbox are consumed only after the runtime binds its jobs.
func (m *TSOrderMgr) restoreViewsLocked() error {
	orders, lock := m.Deps.Orders.GetOpenODs(m.Deps.DefaultAccount)
	for _, lot := range m.Journal.Lots {
		od, err := m.viewLocked(lot, true)
		if err != nil {
			return err
		}
		lock.Lock()
		orders[od.ID] = od
		lock.Unlock()
	}
	m.publishJobsLocked()
	return nil
}

// timeSeriesEventLots lists the lots a committed event touches.
func timeSeriesEventLots(event exacct.CommittedEvent) (map[exacct.TimeSeriesLotKey]bool, error) {
	keys := map[exacct.TimeSeriesLotKey]bool{}
	add := func(strategy ledger.StrategyID, lot ledger.VirtualLotID) {
		// Capital and account cash postings can name a strategy without a lot.
		// They change the account snapshot, not an individual order callback.
		if strategy != "" && lot != "" {
			keys[exacct.TimeSeriesLotKey{Strategy: strategy, Lot: lot}] = true
		}
	}
	for _, entry := range event.Ledger {
		add(entry.Strategy, entry.Lot)
	}
	switch event.Kind {
	case "StrategyAccepted":
		var accepted exacct.StrategyAcceptedEvent
		if err := json.Unmarshal(event.Payload, &accepted); err != nil {
			return nil, err
		}
		add(accepted.Strategy, accepted.Lot)
	case "OrderState":
		var changed exacct.OrderStateEvent
		if err := json.Unmarshal(event.Payload, &changed); err != nil {
			return nil, err
		}
		for _, allocation := range changed.Allocations {
			add(allocation.Strategy, allocation.Lot)
		}
	}
	return keys, nil
}

// reportsOrderState applies the committer's AckedOrderChangesOnly rule to an OrderState event.
func (m *TSOrderMgr) reportsOrderState(event exacct.CommittedEvent) bool {
	if !m.committer().capabilities().AckedOrderChangesOnly {
		return true
	}
	var changed exacct.OrderStateEvent
	if err := json.Unmarshal(event.Payload, &changed); err != nil {
		return true
	}
	switch changed.State {
	case ledger.OrderAcknowledged, ledger.OrderPartial, ledger.OrderCanceled, ledger.OrderRejected:
		return true
	}
	return false
}

// noteVenueOrder records the exchange id of the order that serves the lot's entry or exit.
func (lot *HubProjectedLot) noteVenueOrder(allocations []ledger.FillAllocation, key exacct.TimeSeriesLotKey, id string) {
	for _, a := range allocations {
		if a.Strategy != key.Strategy || a.Lot != key.Lot {
			continue
		}
		if a.Kind == ledger.ExitIntent {
			lot.ExitOrderID = id
		} else {
			lot.EntryOrderID = id
		}
	}
}

// noteExternalExit dates an exit closed on the exchange by its fills and names their orders; without them the
// alignment's own time stands.
func (lot *HubProjectedLot) noteExternalExit(payload []byte) {
	var reduction exacct.ExternalReduction
	if json.Unmarshal(payload, &reduction) != nil {
		return
	}
	if reduction.FillAtMS > 0 {
		lot.ExitMS = reduction.FillAtMS
	}
	if len(reduction.VenueOrderIDs) > 0 {
		lot.ExitOrderID = strings.Join(reduction.VenueOrderIDs, ",")
	}
}

// viewVenueFacts adds what only a real account has: the exchange ids of the legs and the currency of their fees.
func viewVenueFacts(od *ormo.InOutOrder, lot *HubProjectedLot, currency string) {
	for _, leg := range []struct {
		od *ormo.ExOrder
		id string
	}{{od.Enter, lot.EntryOrderID}, {od.Exit, lot.ExitOrderID}} {
		if leg.od == nil {
			continue
		}
		leg.od.OrderID = leg.id
		if leg.od.Fee != 0 {
			leg.od.FeeType = currency
		}
	}
}
