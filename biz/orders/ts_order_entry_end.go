package orders

import (
	"errors"

	dashboardpkg "github.com/banbox/banbot/biz/dashboard"
	"github.com/banbox/banbot/execution/account"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/strat/refusal"

	"encoding/json"
	"fmt"
	"strings"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
)

// Reason codes of entries dropped by the manager (Info status_msg / reject_code).
const (
	hubDropSize   = "size_rejected"
	hubDropLadder = "ladder_unsupported"
)

// hubDropTag maps a refusal code to the SimBroker tag of the analogous case:
// a request whose size cannot be traded is the zero-amount case (fatal_err); any
// other refusal by the owner is the insufficient-funds/risk case (force_exit).
func hubDropTag(code string) string {
	if code == hubDropSize || code == hubDropLadder || code == "venue_minimum" {
		return core.ExitTagFatalErr
	}
	return core.ExitTagForceExit
}

// captureEntryEndLocked records why an unfilled lot ended when the event that
// ended it is replayed (the owner's pending definition alone cannot tell
// cancel, OCO and isolation apart, and may be dropped afterwards).
func (m *TSOrderMgr) captureEntryEndLocked(lot *HubProjectedLot, accepted exacct.StrategyAcceptedEvent) {
	if lot.Entered != 0 || lot.Exited != 0 || lot.EndNotified {
		return
	}
	switch {
	case accepted.Rejected != "":
		// Terminated by the owner: OCO sibling lost, or the plan was refused.
		lot.EndTag, lot.EndReason, lot.EndCancel, lot.EndMS = core.ExitTagForceExit, accepted.Rejected, false, accepted.AtMS
		if strings.HasPrefix(accepted.CommandID, "oco-") {
			lot.EndTag = ExitTagOCOCancel
		}
	case accepted.Kind == ledger.ExitIntent && !hubFollowupID(accepted.CommandID) && !hubEditID(accepted.CommandID):
		// The strategy's own exit request reached a still unfilled entry.
		tag := ""
		for _, c := range m.Journal.Commands {
			if c.Exit != nil && c.Exit.ID == accepted.CommandID {
				tag = c.Exit.ExitTag
				break
			}
		}
		if tag == "" && accepted.Metadata != nil {
			tag = accepted.Metadata.ExitTag
		}
		if tag == "" {
			tag = core.ExitTagForceExit
		}
		lot.EndTag, lot.EndReason, lot.EndCancel, lot.EndMS = tag, "", true, accepted.AtMS
	case accepted.Kind == ledger.EntryIntent && strings.HasSuffix(accepted.CommandID, hubFollowupOCO):
		lot.EndTag, lot.EndReason, lot.EndCancel, lot.EndMS = ExitTagOCOCancel, "", false, accepted.AtMS
	}
}

// entryEndedLocked reports whether the lot's entry is over without any fill,
// judged on the latest owner definition (k is the lot key).
func (m *TSOrderMgr) EntryEndedLocked(k string, lot *HubProjectedLot, held int64) bool {
	if lot.Provisional || lot.Entered != 0 || lot.Exited != 0 || held != 0 {
		return false
	}
	p, active := m.Pending[k]
	if !active {
		return true
	}
	o := p.Order
	return o.Entry.FilledSteps == 0 && (o.Canceled || o.Entry.State == ledger.Canceled)
}

// markEntryEndLocked resolves the cause the first time the lot is seen ended
// and sets EndNotified; it returns true exactly once per lot.
func (m *TSOrderMgr) MarkEntryEndLocked(k string, lot *HubProjectedLot, held int64) bool {
	if lot.EndNotified || !m.EntryEndedLocked(k, lot, held) {
		return false
	}
	p, active := m.Pending[k]
	if lot.EndTag == "" {
		var payload TimeSeriesEntryPayload
		_ = json.Unmarshal(lot.Record.Metadata.Payload, &payload)
		switch plan := m.Journal.Plans[k]; {
		case active && p.Order.Entry.State == ledger.Expired:
			lot.EndTag, lot.EndReason = core.ExitTagEntExp, "reach StopEnterBars"
		case plan != nil && plan.OCOGroup != "" && plan.OCOCancelled:
			lot.EndTag = ExitTagOCOCancel
		case payload.Request.StopBars > 0:
			lot.EndTag, lot.EndReason = core.ExitTagEntExp, "reach StopEnterBars"
		default:
			lot.EndTag, lot.EndReason = core.ExitTagForceExit, "entry ended"
		}
	}
	if lot.EndTag == core.ExitTagEntExp && lot.EndReason == "" {
		lot.EndReason = "reach StopEnterBars"
	}
	if lot.EndMS == 0 && m.Deps.Clock != nil {
		lot.EndMS = m.Deps.Clock.TimeMS()
	}
	lot.EndNotified = true
	m.markDirtyLocked()
	return true
}

// applyEntryEndLocked labels the Delete view of an ended lot like the backtest
// order (exit tag, an unfilled exit leg, status message).
func (m *TSOrderMgr) applyEntryEndLocked(lot *HubProjectedLot, od *ormo.InOutOrder) {
	if od.Status != ormo.InOutStatusDelete || lot.EndTag == "" {
		return
	}
	od.ExitTag = lot.EndTag
	if lot.EndMS > 0 {
		od.ExitAt = lot.EndMS
	}
	if od.Exit == nil {
		od.Exit = &ormo.ExOrder{Symbol: od.Symbol, Price: od.InitPrice, OrderType: banexg.OdTypeMarket, Side: banexg.OdSideSell, Status: ormo.OdStatusClosed, UpdateAt: lot.EndMS}
		if od.Short {
			od.Exit.Side = banexg.OdSideBuy
		}
	}
	if lot.EndReason != "" {
		od.Info[ormo.KeyStatusMsg] = lot.EndReason
	}
}

// dropOrderLocked builds the Delete-status order shown to the strategy for an
// entry request the manager dropped: the request's identity and requested size.
func (m *TSOrderMgr) dropOrderLocked(strategy, symbol, tf string, sid int32, req *strat.EnterReq, orderID, atMS int64, initPrice float64, code, msg string) *ormo.InOutOrder {
	if atMS == 0 && m.Deps.Clock != nil {
		atMS = m.Deps.Clock.TimeMS()
	}
	tag := hubDropTag(code)
	enter := &ormo.ExOrder{Enter: true, Symbol: symbol, Amount: req.Amount, Price: req.Limit, Side: banexg.OdSideBuy, CreateAt: atMS, UpdateAt: atMS}
	if req.OrderType >= 0 && req.OrderType < len(core.OrderTypeEnums) {
		enter.OrderType = core.OrderTypeEnums[req.OrderType]
	}
	exit := &ormo.ExOrder{Symbol: symbol, Price: initPrice, OrderType: banexg.OdTypeMarket, Side: banexg.OdSideSell, Status: ormo.OdStatusClosed, CreateAt: atMS, UpdateAt: atMS}
	if req.Short {
		enter.Side, exit.Side = banexg.OdSideSell, banexg.OdSideBuy
	}
	od := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: orderID, TaskID: m.Deps.Orders.GetTaskID(m.Deps.DefaultAccount), Symbol: symbol, Sid: int64(sid), Timeframe: tf,
			Short: req.Short, Strategy: strategy, EnterTag: req.Tag, ExitTag: tag, Leverage: req.Leverage, InitPrice: initPrice,
			EnterAt: atMS, ExitAt: atMS, Stop: req.Stop, Status: ormo.InOutStatusDelete},
		Enter: enter, Exit: exit, Info: map[string]any{},
	}
	for k, v := range req.Infos {
		od.Info[k] = v
	}
	if req.LegalCost > 0 {
		od.Info[ormo.OdInfoLegalCost] = req.LegalCost
	}
	od.Info[ormo.KeyStatusMsg] = msg
	od.Info["reject_code"] = code
	return od
}

func (m *TSOrderMgr) queueDropLocked(id string, od *ormo.InOutOrder) {
	for _, d := range m.Journal.EntryDrops {
		if d.ID == id {
			return
		}
	}
	m.Journal.EntryDrops = append(m.Journal.EntryDrops, hubOrderDelivery{Order: od, Kind: strat.OdChgExitFill, ID: id})
	if command, ok := strings.CutPrefix(id, "drop/"); ok && od != nil && od.IOrder != nil && od.ID != 0 {
		// the outbox is emptied as soon as the callbacks ran; OrderIDByCommand still needs the answer
		if len(m.dropped) > 200 {
			clear(m.dropped)
		}
		if m.dropped == nil {
			m.dropped = map[string]int64{}
		}
		m.dropped[command] = od.ID
	}
	if od != nil && od.IOrder != nil {
		// the same typed refusal event and counter as the simulated ledger (the code is the owner's)
		m.reportEntryRejected(od, od.GetInfoString("reject_code"))
	}
}

// reportEntryRejected tells the strategy that an entry was refused. A manual entry has no strategy waiting for it
// and may be refused after its command was answered as submitted (the venue refuses after the owner accepted), so
// its refusal also goes out on the notification channels.
func (m *TSOrderMgr) reportEntryRejected(od *ormo.InOutOrder, code string) {
	if m.Deps.Strategies != nil {
		m.Deps.Strategies.NotifyOrderRejected(m.Deps.DefaultAccount, od, code, true)
	}
	if od.EnterTag == core.EnterTagUserOpen {
		if m.Deps.Trading != nil {
			m.Deps.Trading.DashboardStreamFor(m.Deps.DefaultAccount).Publish(dashboardpkg.Change{OrderID: od.ID,
				Rejected: &dashboardpkg.Rejection{Symbol: od.Symbol, Strategy: od.Strategy, Code: code}}, "rejected")
		}
		notify.SendMap(m.Ctx, m.Deps.Notifications, map[string]any{"type": notify.MsgTypeException, "status": "manual_entry_rejected",
			"account": m.Deps.DefaultAccount,
			"text":    fmt.Sprintf("manual entry rejected, no position was opened: %s (%s, order %d): %s", od.Symbol, od.Strategy, od.ID, code)})
	}
}

// queueRequestDropLocked records the drop of an entry request that never became
// a frozen command and persists it. The id is the request's stable command ID
// when it has one, so a replayed request queues one callback.
func (m *TSOrderMgr) queueRequestDropLocked(strategy, symbol, tf string, sid int32, req *strat.EnterReq, orderID int64, code, msg string) error {
	id := req.CommandID
	if id == "" {
		id, _ = hubRandomID()
	}
	m.queueDropLocked("drop/"+id, m.dropOrderLocked(strategy, symbol, tf, sid, req, orderID, 0, 0, code, msg))
	return m.saveLocked()
}

// queueCommandDropLocked records the drop of a frozen entry command the owner
// refused (the caller persists the journal right after).
func (m *TSOrderMgr) queueCommandDropLocked(command *HubFrozenCommand, code string) {
	if command == nil || command.Pending == nil || command.Pending.Action != exacct.PendingCreate || command.Pending.Metadata == nil {
		return
	}
	// max_open_orders / max_simul_open refusals are silent in SimBroker (no
	// order, no callback); the owner's account-wide limit is the same gate.
	if code == account.RejectAdmissionLimit {
		// silent for the strategy, but listed on the dashboard
		m.noteAdmissionRefusal(command, code)
		return
	}
	md := command.Pending.Metadata
	var payload TimeSeriesEntryPayload
	if err := json.Unmarshal(md.Payload, &payload); err != nil {
		m.Deps.Logger().Warn("hub dropped entry callback skipped: payload unreadable", zap.Int64("order_id", md.OrderID), zap.Error(err))
		return
	}
	msg := "entry rejected: " + code
	m.queueDropLocked("drop/"+command.Pending.ID, m.dropOrderLocked(md.StrategyName, md.Symbol, md.TimeFrame, payload.SID, &payload.Request, md.OrderID, md.CreatedMS, md.InitPrice.InexactFloat64(), code, msg))
}

// noteAdmissionRefusal records an entry the owner refused without a callback to the strategy.
func (m *TSOrderMgr) noteAdmissionRefusal(command *HubFrozenCommand, code string) {
	state := m.Deps.Strategies
	if state == nil || !state.RecordsRefusals() {
		return
	}
	md := command.Pending.Metadata
	var payload TimeSeriesEntryPayload
	if json.Unmarshal(md.Payload, &payload) != nil || payload.Request.Tag == core.EnterTagUserOpen {
		return
	}
	state.NoteRefusal(refusal.Refusal{TimeMS: m.refusalTimeMS(), Account: m.Deps.DefaultAccount, Pair: md.Symbol,
		Strategy: md.StrategyName, TimeFrame: md.TimeFrame, Short: payload.Request.Short, Tag: payload.Request.Tag, Code: code})
}

func (m *TSOrderMgr) refusalTimeMS() int64 {
	if m.Deps.Clock == nil {
		return 0
	}
	return m.Deps.Clock.TimeMS()
}

// noteEntryFailure records an entry that failed before anything was sent. A gate or owner refusal is already
// recorded where it was decided.
func (m *TSOrderMgr) noteEntryFailure(exs *orm.Instrument, tf string, req *strat.EnterReq, err error) {
	state := m.Deps.Strategies
	if state == nil || !state.RecordsRefusals() || errors.Is(err, errTSEntryRejected) {
		return
	}
	code := refusal.EntryFailed
	if hubRouteRefusal(err) != nil {
		code = refusal.InstrumentNotTraded
	}
	m.noteDroppedEntry(state, exs, tf, req, code, err.Error())
}

func (m *TSOrderMgr) noteDroppedEntry(state *engine.State, exs *orm.Instrument, tf string, req *strat.EnterReq, code, msg string) {
	if req.Tag == core.EnterTagUserOpen {
		return
	}
	r := refusal.Refusal{TimeMS: m.refusalTimeMS(), Account: m.Deps.DefaultAccount, Strategy: req.StratName, TimeFrame: tf,
		Short: req.Short, Tag: req.Tag, Code: code, Msg: refusal.Bounded(msg, 200)}
	if exs != nil {
		r.Pair = exs.Symbol
	}
	state.NoteRefusal(r)
}

// deliverDrops delivers queued dropped-entry callbacks outside m.mu, oldest
// first, removing each only after its delivery. It runs under the delivery
// ownership (hub_order_projection.go): a caller on another goroutine waits for
// the running poll or drain and then drains what is left, so its own drop was
// delivered when it returns. Drains never nest: a drop raised from inside a
// drop callback is appended and picked up by the running drain.
func (m *TSOrderMgr) deliverDrops() {
	if m.acquireDelivery() != nil {
		return
	}
	m.deliverDropsOwned()
}

// deliverDropsIfFree is deliverDrops for a caller that must not wait for another goroutine's delivery: what it
// leaves queued is delivered by the running or the next drain.
func (m *TSOrderMgr) deliverDropsIfFree() {
	if m.tryAcquireDelivery() {
		m.deliverDropsOwned()
	}
}

func (m *TSOrderMgr) deliverDropsOwned() {
	defer m.releaseDelivery()
	m.Mu.LockClean()
	if m.delivery.draining {
		m.Mu.Unlock()
		return
	}
	m.delivery.draining = true
	m.Mu.Unlock()
	defer func() { m.Mu.LockClean(); m.delivery.draining = false; m.Mu.Unlock() }()
	for {
		m.Mu.LockClean()
		if len(m.Journal.EntryDrops) == 0 {
			m.Mu.Unlock()
			return
		}
		d := m.Journal.EntryDrops[0]
		m.Mu.Unlock()
		m.deliver(d)
		m.Mu.Lock()
		if len(m.Journal.EntryDrops) > 0 && m.Journal.EntryDrops[0].ID == d.ID {
			m.Journal.EntryDrops = m.Journal.EntryDrops[1:]
		}
		err := m.saveLocked()
		m.Mu.Unlock()
		if err != nil {
			m.Deps.Logger().Error("hub could not persist the dropped-entry outbox", zap.Error(err))
			return
		}
	}
}

func hubEndDeliveryID(lot *HubProjectedLot) string {
	return fmt.Sprintf("end/%s/%s", lot.Record.Strategy, lot.Record.Lot)
}

// OrderIDByCommand is the id of the order the entry command commandID created, including one that was dropped at
// once; false while the request is still queued, or when it was refused before it got an order id.
func (m *TSOrderMgr) OrderIDByCommand(commandID string) (int64, bool) {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	for key, command := range m.Journal.Commands {
		if command.OrderID > 0 && strings.HasSuffix(key, "/entry/"+commandID) {
			return command.OrderID, true
		}
	}
	id, ok := m.dropped[commandID]
	return id, ok
}
