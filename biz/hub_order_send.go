package biz

import (
	"errors"
	"sort"
	"time"

	"github.com/banbox/banbot/execution"
	"go.uber.org/zap"
)

// Asynchronous submission.
//
// A strategy callback (OpenOrder, CloseOrders, an edit) never waits for the venue: the manager freezes the command
// into its journal (identity, sequence, hash, one atomic save) and returns; ONE sender goroutine applies the frozen
// commands to the owner in sequence order, without holding m.mu, and the projection (poll) shows the result. Until
// the owner has accepted a command the order the strategy holds is marked Info["submit_state"] = "pending"; while
// the venue's answer to an order is unknown it is "unknown" (reconciled by client order id by the owner; the order
// is never resent). A venue refusal arrives later as a typed rejection event (hub_order_projection.go).
//
// The sender is the only goroutine that sends after start; constructors and tests that call sendLocked do so
// before the sender exists or while it is stopped.

// Submission states of an order view.
const (
	SubmitStatePending = "pending" // frozen in the journal, not yet accepted by the owner
	SubmitStateUnknown = "unknown" // sent, the venue's answer is unknown: reconciled by client order id
)

// hubSendRetryMax is the longest wait before a command the owner could not take is offered again.
const hubSendRetryMax = 30 * time.Second

// wakeSender asks the sender to look for unsent frozen commands.
func (m *HubOrderMgr) wakeSender() {
	select {
	case m.sendWake <- struct{}{}:
	default:
	}
}

// submitLocked sends a frozen command: through the sender once it runs (the strategy never waits for the venue),
// directly during start-up.
func (m *HubOrderMgr) submitLocked(command *hubFrozenCommand) error {
	if !m.sendReady || m.config.SyncSend {
		return m.sendLocked(command)
	}
	m.dispatchLocked(command)
	return nil
}

// dispatchLocked hands a frozen command to the sender (m.mu held). It never touches the network.
func (m *HubOrderMgr) dispatchLocked(command *hubFrozenCommand) {
	if command != nil && !command.Done {
		m.wakeSender()
	}
}

// pendingCommandsLocked lists the frozen commands the owner has not taken yet, in sequence order.
func (m *HubOrderMgr) pendingCommandsLocked() []*hubFrozenCommand {
	var pending []*hubFrozenCommand
	for _, command := range m.journal.Commands {
		if !command.Done && !command.Imported && !command.inflight {
			pending = append(pending, command)
		}
	}
	sort.SliceStable(pending, func(i, j int) bool { return hubCommandSequence(pending[i]) < hubCommandSequence(pending[j]) })
	return pending
}

// sendLoop is the sender goroutine.
func (m *HubOrderMgr) sendLoop() {
	defer close(m.sendDone)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-m.sendWake:
		case <-ticker.C:
		}
		m.sendPending()
	}
}

// sendPending offers every due frozen command to the owner once, in sequence order. A command the owner could not
// take stops the pass (the owner needs strictly increasing sequences) and is offered again after a growing wait.
func (m *HubOrderMgr) sendPending() {
	for m.ctx.Err() == nil {
		m.mu.Lock()
		if m.lastError != nil || !m.sendReady {
			m.mu.Unlock()
			return
		}
		var next *hubFrozenCommand
		for _, command := range m.pendingCommandsLocked() {
			next = command
			break
		}
		if next == nil || time.Now().Before(next.retryAt) {
			m.mu.Unlock()
			return
		}
		next.inflight = true
		m.mu.Unlock()

		results, err := m.callHub(next)

		m.mu.Lock()
		next.inflight = false
		err = m.finishSendLocked(next, results, err)
		switch {
		case err == nil, errors.Is(err, errSharedEntryRejected):
			next.sendFails, next.retryAt = 0, time.Time{}
			if next.Rejected && next.Pending != nil && next.Pending.Action == execution.PendingCreate && next.prevAdmission != nil {
				// the owner refused the entry before committing anything: it must not use up this bar's
				// open-order capacity
				m.journal.Admission = *next.prevAdmission
				if saveErr := m.saveLocked(); saveErr != nil {
					m.deps.Logger().Error("hub: saving the admission state failed", zap.Error(saveErr))
				}
			}
			next.prevAdmission = nil
		case errors.Is(err, errHubEditUnconfirmed):
			next.sendFails++
			next.retryAt = time.Now().Add(min(time.Duration(next.sendFails)*time.Second, hubSendRetryMax))
		default:
			next.sendFails++
			wait := min(hubRetryBase<<min(next.sendFails, 6), hubSendRetryMax)
			next.retryAt = time.Now().Add(wait)
			m.deps.Logger().Warn("hub: a frozen command could not be applied; it is offered again", zap.Int64("order_id", next.OrderID),
				zap.Bool("exit", next.Exit != nil), zap.Duration("wait", wait), zap.Error(err))
		}
		m.mu.Unlock()
		m.deliverDrops()
		if err := m.poll(false); err != nil && m.ctx.Err() == nil && !hubRetryable(err) {
			m.deps.Logger().Warn("hub: projection after a send failed", zap.Error(err))
		}
		if err != nil && !errors.Is(err, errSharedEntryRejected) {
			return
		}
	}
}

// FlushSends waits until the sender has offered every frozen command that is not waiting for a retry, or the
// timeout passes. Tests and shutdown use it; strategies never need to.
func (m *HubOrderMgr) FlushSends(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		m.mu.Lock()
		idle := true
		for _, command := range m.journal.Commands {
			if !command.Done && !command.Imported {
				idle = false
				break
			}
		}
		m.mu.Unlock()
		if idle {
			return true
		}
		if time.Now().After(deadline) || m.ctx.Err() != nil {
			return false
		}
		m.wakeSender()
		time.Sleep(5 * time.Millisecond)
	}
}

// SubmitState is the submission state of an order the strategy holds: SubmitStatePending while its entry or exit
// command is frozen but the owner has not accepted it, SubmitStateUnknown while the venue's answer to one of its
// orders is unknown (reconciled by client order id, never resent), "" otherwise. Order objects are shared with
// strategy code and are never mutated by the sender, so the state is read here, under the manager's lock.
func (m *HubOrderMgr) SubmitState(orderID int64) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.submitStateLocked(orderID)
}

func (m *HubOrderMgr) submitStateLocked(orderID int64) string {
	if m.unknownLots[orderID] {
		return SubmitStateUnknown
	}
	for _, command := range m.journal.Commands {
		if command.Done || command.Imported {
			continue
		}
		if command.OrderID == orderID && command.Pending != nil && command.Pending.Action == execution.PendingCreate ||
			command.Exit != nil && command.Exit.OrderID == orderID {
			return SubmitStatePending
		}
	}
	return ""
}

// trackUnknownLocked keeps the unknown-outcome state of the orders the owner holds (m.mu held): the order views of
// the lots on an instrument with an unknown order are marked "unknown", and an order that stays unknown past the
// deadline (order_guard.unknown_deadline_secs) is reported once to the strategy as a typed failure
// (execution.RejectVenueUnknownDeadline). The order itself is never resent: the owner keeps reconciling it by client
// order id, and the account stays closed to ordinary submission while it is unknown.
func (m *HubOrderMgr) trackUnknownLocked(snapshot execution.AccountSnapshot) {
	now := time.Now().UnixMilli()
	deadline := UnknownDeadlineOf(m.deps.Config.View()).Milliseconds()
	current := map[string]bool{}
	byInstrument := map[string]string{} // instrument id -> unknown order id
	for _, order := range snapshot.Orders {
		if order.State != execution.OrderUnknown {
			continue
		}
		id := order.Intent.ID
		current[id] = true
		if _, seen := m.unknownSince[id]; !seen {
			m.unknownSince[id] = now
		}
		byInstrument[order.Intent.Instrument.ID] = id
	}
	unknown := map[int64]bool{}
	for _, lot := range m.journal.Lots {
		r := lot.Record.Metadata
		instrument, ok := m.config.Bridge.Instruments[r.Symbol]
		if !ok {
			continue
		}
		id, hit := byInstrument[instrument.ID]
		if !hit {
			continue
		}
		unknown[r.OrderID] = true
		if now-m.unknownSince[id] < deadline || m.unknownNotified[id] || m.deps.Strategies == nil {
			continue
		}
		if od, err := m.viewLocked(lot, false); err == nil {
			m.unknownNotified[id] = true
			m.deps.Logger().Error("hub: the outcome of an order is still unknown past the deadline; it stays reconciled by client order id and is not resent",
				zap.String("order", id), zap.Int64("order_id", od.ID), zap.String("symbol", od.Symbol))
			m.deps.Strategies.NotifyOrderRejected(m.deps.DefaultAccount, od, execution.RejectVenueUnknownDeadline, od.Enter != nil && od.Enter.Filled == 0)
		}
	}
	for id := range m.unknownSince {
		if !current[id] {
			delete(m.unknownSince, id)
			delete(m.unknownNotified, id)
		}
	}
	m.unknownLots = unknown
}
