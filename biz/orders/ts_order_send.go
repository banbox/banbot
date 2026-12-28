package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"errors"
	"sort"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botstatus"
	"go.uber.org/zap"
)

// Submission states of an order view.
const (
	SubmitStatePending = "pending" // frozen in the journal, not yet accepted by the owner
	SubmitStateUnknown = "unknown" // sent, the venue's answer is unknown: reconciled by client order id
)

// hubSendRetryMax is the longest wait before a command the owner could not take is offered again.
const hubSendRetryMax = 30 * time.Second

// hubLostRetryMax bounds that wait while the Hub is lost (exacct.ErrHubUnavailable).
const hubLostRetryMax = 5 * time.Second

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

// The send order of frozen commands is a set of lanes, one per strategy: the owner only requires a strategy's
// sequences to increase, so strategies never wait for each other. Within a lane the commands go in sequence order,
// with one exception: a command that already failed (and every command waiting behind it) is overtaken by one of a
// higher rank. Exits outrank stops, edits and cancels, which outrank entries, so an entry that keeps failing never
// holds back a close. Overtaking a command raises the owner's sequence above it, so an overtaken entry can no
// longer be accepted and is settled from the owner's state (confirmEntry) instead of being sent.
func commandRank(c *HubFrozenCommand) int {
	switch {
	case c.Exit != nil || c.Pending != nil && c.Pending.Action == exacct.PendingSetExit:
		return 2
	case c.Pending != nil && c.Pending.Action != exacct.PendingCreate:
		return 1
	}
	return 0
}

func commandStrategy(c *HubFrozenCommand) ledger.StrategyID {
	switch {
	case c.Exit != nil:
		return c.Exit.Strategy
	case c.Pending != nil:
		return c.Pending.Strategy
	}
	return ""
}

// nextCommandLocked is the frozen command to offer now, nil when none is due: of the commands their lane lets
// through, the highest rank first, then the oldest.
func (m *TSOrderMgr) nextCommandLocked(now time.Time) *HubFrozenCommand {
	type lane struct {
		rank    int  // highest rank of the earlier unsent commands
		barrier bool // an earlier command has not been tried yet: nothing may pass it
	}
	lanes := map[ledger.StrategyID]*lane{}
	var next *HubFrozenCommand
	for _, command := range m.pendingCommandsLocked() {
		rank := commandRank(command)
		l := lanes[commandStrategy(command)]
		through := l == nil || !l.barrier && rank > l.rank
		if l == nil {
			l = &lane{}
			lanes[commandStrategy(command)] = l
		}
		l.rank = max(l.rank, rank)
		if !through {
			continue
		}
		if command.sendFails == 0 {
			l.barrier = true
		}
		if !now.Before(command.retryAt) && (next == nil || rank > commandRank(next)) {
			next = command
		}
	}
	return next
}

// sendPending offers every due frozen command to the owner once, in the order of the lanes. A command the owner
// could not take is offered again after a growing wait; the others go on.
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
		next := m.nextCommandLocked(m.committer().now())
		if next == nil {
			m.Mu.Unlock()
			return
		}
		next.inflight = true
		retriedEntry := next.sendFails > 0 && commandRank(next) == 0
		m.Mu.Unlock()

		verdict := entryResend
		if retriedEntry {
			verdict = m.confirmEntry(next)
		}
		var results []exacct.TimeSeriesExitResult
		var err error
		if verdict == entryResend {
			results, err = m.callHub(next)
		}

		m.Mu.Lock()
		next.inflight = false
		switch verdict {
		case entryResend:
			err = m.finishSendLocked(next, results, err)
		case entryHeld:
			// the owner holds the lot: the command was accepted and only its answer was lost
			m.finishCommandLocked(next, false)
			err = m.saveLocked()
		case entryAbandoned:
			m.finishCommandLocked(next, true)
			m.Deps.Logger().Warn("hub: an entry that could not be confirmed in time is abandoned; the owner does not hold it and it is not sent again",
				zap.Int64("order_id", next.OrderID), zap.String("lot", string(next.Pending.Lot)))
			m.queueCommandDropLocked(next, exacct.RejectStaleEntry)
			if err = m.saveLocked(); err == nil {
				err = errTSEntryRejected
			}
		default:
			err = errEntryUnconfirmed
		}
		m.afterSendLocked(next, err)
		m.Mu.Unlock()
		m.deliverDrops()
		if err := m.Poll(false); err != nil && m.Ctx.Err() == nil && !hubRetryable(err) {
			m.Deps.Logger().Warn("hub: projection after a send failed", zap.Error(err))
		}
	}
}

// afterSendLocked schedules what the owner could not take and keeps the outage alarm (m.mu held).
func (m *TSOrderMgr) afterSendLocked(command *HubFrozenCommand, err error) {
	what := "apply exit"
	if command.Pending != nil {
		what = "apply pending command"
	}
	if err == nil || errors.Is(err, errTSEntryRejected) {
		if command.alarmed {
			botstatus.Clear(botstatus.HubDegraded, what)
		}
		command.sendFails, command.retryAt, command.failedSince, command.alarmed = 0, time.Time{}, time.Time{}, false
		if command.Rejected && command.Pending != nil && command.Pending.Action == exacct.PendingCreate && command.prevAdmission != nil {
			// the owner refused the entry before committing anything: it must not use up this bar's
			// open-order capacity
			m.Journal.Admission = *command.prevAdmission
			if saveErr := m.saveLocked(); saveErr != nil {
				m.Deps.Logger().Error("hub: saving the admission state failed", zap.Error(saveErr))
			}
		}
		command.prevAdmission = nil
		return
	}
	now := m.committer().now()
	command.sendFails++
	if command.failedSince.IsZero() {
		command.failedSince = now
	}
	if errors.Is(err, errHubEditUnconfirmed) {
		command.retryAt = now.Add(min(time.Duration(command.sendFails)*time.Second, hubSendRetryMax))
		return
	}
	wait := min(HubRetryBase<<min(command.sendFails, 6), hubSendRetryMax)
	if errors.Is(err, exacct.ErrHubUnavailable) {
		// the account is registered again within seconds of the Hub's return: an exit must not wait much longer
		wait = min(wait, hubLostRetryMax)
	}
	command.retryAt = now.Add(wait)
	m.Deps.Logger().Warn("hub: a frozen command could not be applied; it is offered again", zap.Int64("order_id", command.OrderID),
		zap.Bool("exit", command.Exit != nil), zap.Duration("wait", wait), zap.Error(err))
	if !command.alarmed && now.Sub(command.failedSince) >= hubOutageAlarm {
		command.alarmed = true
		m.Deps.Logger().Error("hub operation keeps failing", zap.String("op", what), zap.Duration("waited", now.Sub(command.failedSince)), zap.Error(err))
		botstatus.Set(botstatus.HubDegraded, what, "degraded: the order owner keeps failing ("+what+"); orders wait until it answers",
			map[string]any{"what": what})
	}
}

type entryVerdict int

const (
	entryResend    entryVerdict = iota // offer the same command again
	entryWait                          // unknown for now: ask again later
	entryHeld                          // the owner holds the lot
	entryAbandoned                     // never accepted and never to be
)

// errEntryUnconfirmed keeps an entry of unknown fate pending.
var errEntryUnconfirmed = errors.New("biz: the fate of a Hub entry is not known yet")

// hubEntryGrace is how long after an entry's signal went stale its absence at the owner is trusted: it covers a
// send still running at the Hub.
const hubEntryGrace = hubClientCallTimeout

// hubClientCallTimeout bounds one Hub call (execution/hub hubClientTimeout).
const hubClientCallTimeout = 30 * time.Second

// confirmEntry decides what to do with an entry whose last send failed. It is sent again, under its own
// identity, only while the owner can still take it: its signal is fresh and no later command of the strategy has
// been accepted. Otherwise the owner's state says whether it was ever taken; an entry it holds is reconciled
// there by client order id, one it does not hold is dropped.
func (m *TSOrderMgr) confirmEntry(command *HubFrozenCommand) entryVerdict {
	c := command.Pending
	lease, err := m.Config.Client.WriterLease(m.Ctx, m.Config.Account, c.Strategy)
	if err != nil {
		return entryWait
	}
	now := m.committer().now().UnixMilli()
	if m.Deps.Clock != nil {
		now = m.Deps.Clock.TimeMS()
	}
	stale := c.Metadata != nil && exacct.StaleEntry(c.Metadata, now)
	switch {
	case !stale && lease.Sequence <= c.StrategySequence:
		return entryResend
	case stale && lease.Sequence < c.StrategySequence && !exacct.StaleEntry(c.Metadata, now-hubEntryGrace.Milliseconds()):
		return entryWait
	}
	// the projection first, so a lot the owner already closed again still counts as taken
	if err := m.Poll(false); err != nil {
		return entryWait
	}
	m.Mu.LockClean()
	lot := m.Journal.Lots[hubLotKey(c.Strategy, c.Lot)]
	held := lot != nil && !lot.Provisional
	m.Mu.Unlock()
	if held {
		return entryHeld
	}
	definitions, err := m.Config.Client.PendingOrders(m.Ctx, m.Config.Account)
	if err != nil {
		return entryWait
	}
	for _, d := range definitions {
		if d.Order.Strategy == c.Strategy && d.Order.Lot == c.Lot {
			return entryHeld
		}
	}
	snapshot, err := m.Config.Client.Snapshot(m.Ctx, m.Config.Account)
	if err != nil {
		return entryWait
	}
	for _, l := range snapshot.Lots {
		if l.Strategy == c.Strategy && l.ID == c.Lot {
			return entryHeld
		}
	}
	return entryAbandoned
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
