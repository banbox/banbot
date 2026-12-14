package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"errors"
	"sort"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"go.uber.org/zap"
)

// Submission states of an order view.
const (
	SubmitStatePending = "pending" // frozen in the journal, not yet accepted by the owner
	SubmitStateUnknown = "unknown" // sent, the venue's answer is unknown: reconciled by client order id
)

// hubSendRetryMax is the longest wait before a command the owner could not take is offered again.
const hubSendRetryMax = 30 * time.Second

// wakeSender asks the sender to look for unsent frozen commands.
func (m *TSOrderMgr) wakeSender() {
	select {
	case m.sendWake <- struct{}{}:
	default:
	}
}

// submitLocked sends a frozen command: through the sender once it runs (the strategy never waits for the venue),
// directly during start-up.
func (m *TSOrderMgr) submitLocked(command *HubFrozenCommand) error {
	if !m.sendReady || m.Config.SyncSend {
		return m.sendLocked(command)
	}
	m.dispatchLocked(command)
	return nil
}

// dispatchLocked hands a frozen command to the sender (m.mu held). It never touches the network.
func (m *TSOrderMgr) dispatchLocked(command *HubFrozenCommand) {
	if command != nil && !command.Done {
		m.wakeSender()
	}
}

// pendingCommandsLocked lists the frozen commands the owner has not taken yet, in sequence order.
func (m *TSOrderMgr) pendingCommandsLocked() []*HubFrozenCommand {
	var pending []*HubFrozenCommand
	for _, command := range m.Journal.Commands {
		if !command.Done && !command.inflight {
			pending = append(pending, command)
		}
	}
	sort.SliceStable(pending, func(i, j int) bool { return hubCommandSequence(pending[i]) < hubCommandSequence(pending[j]) })
	return pending
}

// sendLoop is the sender goroutine.
func (m *TSOrderMgr) sendLoop() {
	defer close(m.sendDone)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-m.Ctx.Done():
			return
		case <-m.sendWake:
		case <-ticker.C:
		}
		m.sendPending()
	}
}

// sendPending offers every due frozen command to the owner once, in sequence order. A command the owner could not
// take stops the pass (the owner needs strictly increasing sequences) and is offered again after a growing wait.
func (m *TSOrderMgr) sendPending() {
	if m.Config.SyncSend {
		// the strategy call already waited for the owner's answer; a second sender would offer a refused command
		// again behind its back (an extra owner refusal), so a synchronous harness has no sender
		return
	}
	for m.Ctx.Err() == nil {
		m.Mu.LockClean() // choosing the next command reads the journal; the idle tick must not mark it changed
		if m.lastError != nil || !m.sendReady {
			m.Mu.Unlock()
			return
		}
		var next *HubFrozenCommand
		for _, command := range m.pendingCommandsLocked() {
			next = command
			break
		}
		if next == nil || m.committer().now().Before(next.retryAt) {
			m.Mu.Unlock()
			return
		}
		next.inflight = true
		m.Mu.Unlock()

		results, err := m.callHub(next)

		m.Mu.Lock()
		next.inflight = false
		err = m.finishSendLocked(next, results, err)
		switch {
		case err == nil, errors.Is(err, errTSEntryRejected):
			next.sendFails, next.retryAt = 0, time.Time{}
			if next.Rejected && next.Pending != nil && next.Pending.Action == exacct.PendingCreate && next.prevAdmission != nil {
				// the owner refused the entry before committing anything: it must not use up this bar's
				// open-order capacity
				m.Journal.Admission = *next.prevAdmission
				if saveErr := m.saveLocked(); saveErr != nil {
					m.Deps.Logger().Error("hub: saving the admission state failed", zap.Error(saveErr))
				}
			}
			next.prevAdmission = nil
		case errors.Is(err, errHubEditUnconfirmed):
			next.sendFails++
			next.retryAt = m.committer().now().Add(min(time.Duration(next.sendFails)*time.Second, hubSendRetryMax))
		default:
			next.sendFails++
			wait := min(HubRetryBase<<min(next.sendFails, 6), hubSendRetryMax)
			next.retryAt = m.committer().now().Add(wait)
			m.Deps.Logger().Warn("hub: a frozen command could not be applied; it is offered again", zap.Int64("order_id", next.OrderID),
				zap.Bool("exit", next.Exit != nil), zap.Duration("wait", wait), zap.Error(err))
		}
		m.Mu.Unlock()
		m.deliverDrops()
		if err := m.Poll(false); err != nil && m.Ctx.Err() == nil && !hubRetryable(err) {
			m.Deps.Logger().Warn("hub: projection after a send failed", zap.Error(err))
		}
		if err != nil && !errors.Is(err, errTSEntryRejected) {
			return
		}
	}
}

// FlushSends waits until the sender has offered every frozen command that is not waiting for a retry, or the
// timeout passes. Tests and shutdown use it; strategies never need to.
func (m *TSOrderMgr) FlushSends(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		m.Mu.LockClean()
		idle := true
		for _, command := range m.Journal.Commands {
			if !command.Done {
				idle = false
				break
			}
		}
		m.Mu.Unlock()
		if idle {
			return true
		}
		if time.Now().After(deadline) || m.Ctx.Err() != nil {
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
func (m *TSOrderMgr) SubmitState(orderID int64) string {
	m.Mu.LockClean()
	defer m.Mu.Unlock()
	return m.submitStateLocked(orderID)
}

func (m *TSOrderMgr) submitStateLocked(orderID int64) string {
	if m.unknownLots[orderID] {
		return SubmitStateUnknown
	}
	for _, command := range m.Journal.Commands {
		if command.Done {
			continue
		}
		if command.OrderID == orderID && command.Pending != nil && command.Pending.Action == exacct.PendingCreate ||
			command.Exit != nil && command.Exit.OrderID == orderID {
			return SubmitStatePending
		}
	}
	return ""
}

// trackUnknownLocked keeps the unknown-outcome state of the orders the owner holds (m.mu held): the order views of
// the lots on an instrument with an unknown order are marked "unknown", and an order that stays unknown past the
// deadline (order_guard.unknown_deadline_secs) is reported once to the strategy as a typed failure
// (exacct.RejectVenueUnknownDeadline). The order itself is never resent: the owner keeps reconciling it by client
// order id, and the account stays closed to ordinary submission while it is unknown.
func (m *TSOrderMgr) trackUnknownLocked(snapshot ledger.AccountSnapshot) {
	now := m.committer().now().UnixMilli()
	deadline := UnknownDeadlineOf(m.Deps.Config.View()).Milliseconds()
	current := map[string]bool{}
	byInstrument := map[string]string{} // instrument id -> unknown order id
	for _, order := range snapshot.Orders {
		if order.State != ledger.OrderUnknown {
			continue
		}
		id := order.Intent.ID
		current[id] = true
		if _, seen := m.UnknownSince[id]; !seen {
			m.UnknownSince[id] = now
		}
		byInstrument[order.Intent.Instrument.ID] = id
	}
	unknown := map[int64]bool{}
	for _, lot := range m.Journal.Lots {
		r := lot.Record.Metadata
		instrument, ok := m.Config.Bridge.Instruments[r.Symbol]
		if !ok {
			continue
		}
		id, hit := byInstrument[instrument.ID]
		if !hit {
			continue
		}
		unknown[r.OrderID] = true
		if now-m.UnknownSince[id] < deadline || m.UnknownNotified[id] || m.Deps.Strategies == nil {
			continue
		}
		if od, err := m.viewLocked(lot, false); err == nil {
			m.UnknownNotified[id] = true
			m.Deps.Logger().Error("hub: the outcome of an order is still unknown past the deadline; it stays reconciled by client order id and is not resent",
				zap.String("order", id), zap.Int64("order_id", od.ID), zap.String("symbol", od.Symbol))
			m.Deps.Strategies.NotifyOrderRejected(m.Deps.DefaultAccount, od, exacct.RejectVenueUnknownDeadline, od.Enter != nil && od.Enter.Filled == 0)
		}
	}
	for id := range m.UnknownSince {
		if !current[id] {
			delete(m.UnknownSince, id)
			delete(m.UnknownNotified, id)
		}
	}
	m.unknownLots = unknown
}
