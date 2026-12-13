package biz

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// Continuous futures and ex-date events on a Hub-hosted account (HubOrderMgr, embedded LocalAccount or a remote
// Hub). One path with the back-test: the data layer's AdjEvent drives biz.rollPositions (roll_positions in
// roll.go) through the observer below, the first bar of the new contract places the new leg through
// ProcessOrders, and the expiry guard of the Trader exits through ExitAndFill.
//
// What the Hub needs for it, and what it cannot do:
//   - Every contract the series can trade must be one of the account's instruments (orders are commands on declared
//     instruments, and the owner trades only what the account registered): the roll table is read at start
//     (CheckContinuous) and an order on an undeclared contract is refused with a typed error naming it.
//   - The old leg is a market exit command and the new leg an entry command, sent one bar apart; both carry command
//     identities derived from the old leg (strat.RollExitCommandID / RollEntryCommandID), so a roll replayed after
//     a restart or a repeated expiry exit is the same command, not a second one.
//   - The entry leg is also recorded in the journal (RollIntents) BEFORE the exit leg is sent. A restart between
//     the legs finds it and the reconciliation (roll_reconcile.go) places it, once.
//   - Settlement events of the account's ledger (corporate actions, day rolls and marks of calendar instruments)
//     are emitted by the same execution.SettleHost on an embedded account and on a remote Hub; the remote case only
//     delivers them over the Hub protocol (hub_settle.go).

// hubRollIntent is the journal record of one rolled order: the entry leg and the state of the roll
// (rollLeg, roll_state.go). Journals written before the state machine hold records without State: those with
// Placed set are done, the others wait for their old leg.
type hubRollIntent = rollLeg

// hubRollIntentKeepMS is how long a placed intent stays in the journal.
const hubRollIntentKeepMS = int64(7 * 24 * 3600 * 1000)

// hubJobTarget is what the orders of a job are placed on: the instrument, the source info that marks the order
// as the continuous job's, and the symbols the job's exits search.
func hubJobTarget(job *strat.StratJob) (exs *orm.Instrument, source map[string]any, pairs string) {
	if !job.Continuous() {
		return job.Ins, nil, job.Ins.Symbol
	}
	source = map[string]any{ormo.OdInfoSignalSid: int64(job.Ins.ID), ormo.OdInfoSignalSymbol: job.Ins.Symbol}
	return job.Mapped(), source, strings.Join(job.ContractSymbols(), ",")
}

// hubOwnsOrder reports whether the order belongs to the job: the order of its own instrument, or one the
// continuous instrument signalled.
func hubOwnsOrder(job *strat.StratJob, od *ormo.InOutOrder) bool {
	if job.Continuous() {
		return od.SignalSid() == job.Ins.ID
	}
	return od.Symbol == job.Ins.Symbol
}

// jobOfOrderLocked is the job that owns the order. m.mu is held.
func (m *HubOrderMgr) jobOfOrderLocked(od *ormo.InOutOrder) *strat.StratJob {
	if od == nil {
		return nil
	}
	if job := m.jobs[sharedJobIdentity{od.Strategy, od.SignalSymbol(), od.Timeframe}]; job != nil {
		return job
	}
	return m.jobs[sharedJobIdentity{od.Strategy, od.Symbol, od.Timeframe}]
}

// noteRollExits records the entry legs that follow the exit of the orders at a roll (policy auto) in the journal.
func (m *HubOrderMgr) noteRollExits(ods []*ormo.InOutOrder) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	now := m.deps.Clock.TimeMS()
	for _, od := range ods {
		if od == nil || od.IOrder == nil {
			continue
		}
		job := m.jobOfOrderLocked(od)
		qty := od.HoldAmount()
		if job == nil || !job.Continuous() || job.RollPolicy() != config.RollPolicyAuto || !(qty > 0) {
			continue
		}
		key := strat.RollEntryCommandID(od.ID)
		if m.journal.RollIntents[key] != nil {
			continue
		}
		in := &hubRollIntent{Key: key, Strategy: od.Strategy, TimeFrame: od.Timeframe, SignalSid: job.Ins.ID, From: od.ID,
			FromSymbol: od.Symbol, Short: od.Short, Qty: qty, Tag: od.EnterTag, Leverage: od.Leverage, AtMS: now, State: RollStatePendingClose}
		if sl := od.GetStopLoss(); sl != nil {
			in.StopLoss = sl.Price
		}
		if tp := od.GetTakeProfit(); tp != nil {
			in.TakeProfit = tp.Price
		}
		if m.journal.RollIntents == nil {
			m.journal.RollIntents = map[string]*hubRollIntent{}
		}
		m.journal.RollIntents[key] = in
		changed = true
	}
	if !changed {
		return nil
	}
	return m.saveLocked()
}

// markRollDoneLocked closes the intent of an entry request that continues a rolled order once the request has an
// outcome (placed, or refused for good: the strategy was told). A transient error leaves it for the retry.
func (m *HubOrderMgr) markRollDoneLocked(req *strat.EnterReq, err error) {
	if req == nil || !req.Rolled || req.CommandID == "" {
		return
	}
	in := m.journal.RollIntents[req.CommandID]
	if in == nil || in.Placed {
		return
	}
	if err != nil && !errors.Is(err, errSharedEntryRejected) && !errors.Is(err, errEntrySizeRejected) && hubRouteRefusal(err) == nil {
		return
	}
	in.Placed = true
	in.State = doneOrFailed(in)
	now := m.deps.Clock.TimeMS()
	for key, other := range m.journal.RollIntents {
		if other.Placed && now-other.AtMS > hubRollIntentKeepMS {
			delete(m.journal.RollIntents, key)
		}
	}
	if saveErr := m.saveLocked(); saveErr != nil {
		m.deps.Logger().Error("hub: saving the roll intent failed", zap.String("key", req.CommandID), zap.Error(saveErr))
	}
}

// PendingRollEntries returns the entry legs of rolled orders of the job that were recorded and never placed,
// converted to the contract in effect (see rollIntentStore, roll_reconcile.go).
func (m *HubOrderMgr) PendingRollEntries(job *strat.StratJob, state *engine.State) []*strat.EnterReq {
	if job == nil || !job.Continuous() || state == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for key, in := range m.journal.RollIntents {
		if !in.Placed && in.SignalSid == job.Ins.ID && in.Strategy == job.Strat.Name && in.TimeFrame == job.TimeFrame {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	var out []*strat.EnterReq
	for _, key := range keys {
		in := m.journal.RollIntents[key]
		from, _ := m.deps.Symbols.Resolve(in.FromSymbol)
		_, ratio, ok := state.RollPath(job.Ins.ID, from)
		if !ok {
			ratio = 1
			m.deps.Logger().Warn("hub: roll path unknown, the protective levels of the rolled entry are not converted",
				zap.String("pair", job.Ins.Symbol), zap.String("from", in.FromSymbol))
		}
		out = append(out, strat.RollEntryRequest(in.Strategy, in.From, in.Tag, in.Short, in.Qty, in.Leverage, in.StopLoss, in.TakeProfit, ratio))
	}
	return out
}

// observeAdjEvent is the Hub end of the data layer's events: a contract roll runs the roll handler of the account's
// jobs, an ex-date schedules the settlement of the holding on an embedded account.
func (m *HubOrderMgr) observeAdjEvent(evt *orm.AdjEvent) {
	if evt == nil {
		return
	}
	if evt.Kind == orm.AdjEventRoll {
		m.mu.Lock()
		mine := make(map[*strat.StratJob]bool, len(m.jobs))
		for _, j := range m.jobs {
			mine[j] = true
		}
		m.mu.Unlock()
		rollPositions(m.deps.Strategies, func(j *strat.StratJob) bool { return mine[j] }, m, evt, m.deps.Logger())
		return
	}
	if evt.Kind != orm.AdjEventCorpAction || m.deps.Symbols == nil {
		return
	}
	ins := m.deps.Symbols.BySID(evt.Sid)
	if ins == nil {
		return
	}
	host := m.settleHost()
	if host == nil {
		m.warnSettlementUnsupported(ins, evt)
		return
	}
	host.ScheduleCorpActions(ins.Symbol, func(id string, last float64) []execution.CorpAction {
		return CorpActionsOf(id, evt, last)
	})
}

// CheckContinuous verifies, for the jobs of the account, what the Hub path needs of the instruments it trades and
// warns about what it cannot do for them. It returns a typed error (errs.CodeNotSupport) naming the contracts of a
// continuous instrument that the account does not declare, when the roll table already names them; the contracts
// of the product that are declared nowhere are only warned about, since the table may never switch to them.
// On a remote Hub it also checks that the Hub serves the settle-event protocol (checkSettleTransport).
func (m *HubOrderMgr) CheckContinuous(jobs []*strat.StratJob) error {
	if err := m.checkSettleTransport(); err != nil {
		return err
	}
	var missing, undeclared []string
	for _, job := range jobs {
		if job == nil || job.Ins == nil {
			continue
		}
		if job.Continuous() {
			named := map[int32]bool{}
			if line := m.deps.Strategies.RollLineOf(job.Ins.ID); !line.Empty() {
				for _, p := range line.Points {
					named[p.SubID] = true
				}
			}
			for _, c := range m.deps.Symbols.ContractsOf(job.Ins) {
				if _, ok := m.config.Bridge.Instruments[c.Symbol]; ok {
					continue
				}
				if named[c.ID] {
					missing = append(missing, c.Symbol)
				} else {
					undeclared = append(undeclared, c.Symbol)
				}
			}
			continue
		}
	}
	slices.Sort(missing)
	slices.Sort(undeclared)
	if len(undeclared) > 0 {
		m.deps.Logger().Warn("hub: contracts of a continuous instrument are not declared by the account: orders on them are refused if the roll table switches to them",
			zap.Strings("contracts", slices.Compact(undeclared)))
	}
	if len(missing) > 0 {
		return errs.NewMsg(errs.CodeNotSupport, "continuous futures: the roll table names contracts the account does not declare: %s; declare them in the account's execution instruments", strings.Join(slices.Compact(missing), ", "))
	}
	return nil
}

// hubRollStore keeps the roll records in the Hub journal, under the manager's lock.
type hubRollStore struct{ m *HubOrderMgr }

func (s hubRollStore) lockRolls() func() { s.m.mu.Lock(); return s.m.mu.Unlock }
func (s hubRollStore) rollMap() map[string]*rollLeg {
	if s.m.journal.RollIntents == nil {
		s.m.journal.RollIntents = map[string]*hubRollIntent{}
	}
	return s.m.journal.RollIntents
}
func (s hubRollStore) saveRolls() error { return s.m.saveLocked() }

// rollBook is the account's roll state machine, built on first use.
func (m *HubOrderMgr) rollBook() *rollBook {
	m.rollOnce.Do(func() {
		env := rollEnv{deps: m.deps, account: m.deps.DefaultAccount, mgr: func() IOrderMgr { return m }, keepOnFail: true,
			clock: m.deps.Clock.TimeMS,
			owns: func(j *strat.StratJob) bool {
				m.mu.Lock()
				defer m.mu.Unlock()
				for _, mine := range m.jobs {
					if mine == j {
						return true
					}
				}
				return false
			}}
		m.rolls = newRollBook(env, hubRollStore{m}, &liveRoll{
			mgr:       func() IOrderMgr { return m },
			isWorking: m.rollExitWorking,
			settle: func(wait time.Duration) {
				m.FlushSends(wait)
				_ = m.poll(false)
			},
			instrument: func(symbol string) (execution.Instrument, bool) {
				inst, ok := m.config.Bridge.Instruments[symbol]
				return inst, ok
			},
		})
	})
	return m.rolls
}

// rollExitWorking reports that a close of the order is frozen, unknown at the venue, or resting there.
func (m *HubOrderMgr) rollExitWorking(od *ormo.InOutOrder) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.submitStateLocked(od.ID) != "" {
		return true
	}
	for _, lot := range m.journal.Lots {
		if lot.Record.Metadata.OrderID != od.ID {
			continue
		}
		if p, ok := m.pending[hubLotKey(lot.Record.Strategy, lot.Record.Lot)]; ok && p.Order.Exit != nil {
			switch p.Order.Exit.State {
			case execution.Filled, execution.Canceled, execution.Expired:
			default:
				return true
			}
		}
	}
	return false
}
