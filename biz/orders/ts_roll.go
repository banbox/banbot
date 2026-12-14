package orders

import (
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/execution/ledger"

	accountpkg "github.com/banbox/banbot/biz/account"
	rollspkg "github.com/banbox/banbot/biz/rolls"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// hubRollIntent is the journal record of one rolled order: the entry leg and the state of the roll
// (rollLeg, roll_state.go). Journals written before the state machine hold records without State: those with
// Placed set are done, the others wait for their old leg.
type HubRollIntent = rollspkg.RollLeg

// hubRollIntentKeepMS is how long a placed intent stays in the journal.
const hubRollIntentKeepMS = int64(7 * 24 * 3600 * 1000)

// hubJobTarget is what the orders of a job are placed on: the instrument, the source info that marks the order
// as the continuous job's, and the symbols the job's exits search.
func hubJobTarget(job *strat.StratJob) (exs *orm.Instrument, source map[string]any, pairs string) {
	if !job.Facts().Continuous() {
		return job.Ins, nil, job.Ins.Symbol
	}
	source = map[string]any{ormo.OdInfoSignalSid: int64(job.Ins.ID), ormo.OdInfoSignalSymbol: job.Ins.Symbol}
	return job.Facts().Mapped(), source, strings.Join(job.Facts().ContractSymbols(), ",")
}

// hubOwnsOrder reports whether the order belongs to the job: the order of its own instrument, or one the
// continuous instrument signalled.
func hubOwnsOrder(job *strat.StratJob, od *ormo.InOutOrder) bool {
	if job.Facts().Continuous() {
		return od.SignalSid() == job.Ins.ID
	}
	return od.Symbol == job.Ins.Symbol
}

// jobOfOrderLocked is the job that owns the order. m.mu is held.
func (m *TSOrderMgr) jobOfOrderLocked(od *ormo.InOutOrder) *strat.StratJob {
	if od == nil {
		return nil
	}
	if job := m.Jobs[TSJobIdentity{od.Strategy, od.SignalSymbol(), od.Timeframe}]; job != nil {
		return job
	}
	return m.Jobs[TSJobIdentity{od.Strategy, od.Symbol, od.Timeframe}]
}

// noteRollExits records the entry legs that follow the exit of the orders at a roll (policy auto) in the journal.
func (m *TSOrderMgr) NoteRollExits(ods []*ormo.InOutOrder) error {
	m.Mu.Lock()
	defer m.Mu.Unlock()
	changed := false
	now := m.Deps.Clock.TimeMS()
	for _, od := range ods {
		if od == nil || od.IOrder == nil {
			continue
		}
		job := m.jobOfOrderLocked(od)
		qty := od.HoldAmount()
		if job == nil || !job.Facts().Continuous() || job.Facts().RollPolicy() != config.RollPolicyAuto || !(qty > 0) {
			continue
		}
		key := strat.RollEntryCommandID(od.ID)
		if m.Journal.RollIntents[key] != nil {
			continue
		}
		in := &HubRollIntent{Key: key, Strategy: od.Strategy, TimeFrame: od.Timeframe, SignalSid: job.Ins.ID, From: od.ID,
			FromSymbol: od.Symbol, Short: od.Short, Qty: qty, Tag: od.EnterTag, Leverage: od.Leverage, AtMS: now, State: rollspkg.RollStatePendingClose}
		if sl := od.GetStopLoss(); sl != nil {
			in.StopLoss = sl.Price
		}
		if tp := od.GetTakeProfit(); tp != nil {
			in.TakeProfit = tp.Price
		}
		if m.Journal.RollIntents == nil {
			m.Journal.RollIntents = map[string]*HubRollIntent{}
		}
		m.Journal.RollIntents[key] = in
		changed = true
	}
	if !changed {
		return nil
	}
	return m.saveLocked()
}

// markRollDoneLocked closes the intent of an entry request that continues a rolled order once the request has an
// outcome (placed, or refused for good: the strategy was told). A transient error leaves it for the retry.
func (m *TSOrderMgr) MarkRollDoneLocked(req *strat.EnterReq, err error) {
	if req == nil || !req.Rolled || req.CommandID == "" {
		return
	}
	in := m.Journal.RollIntents[req.CommandID]
	if in == nil || in.Placed {
		return
	}
	if err != nil && !errors.Is(err, errTSEntryRejected) && !errors.Is(err, errEntrySizeRejected) && hubRouteRefusal(err) == nil {
		return
	}
	in.Placed = true
	in.State = rollspkg.DoneOrFailed(in)
	now := m.Deps.Clock.TimeMS()
	for key, other := range m.Journal.RollIntents {
		if other.Placed && now-other.AtMS > hubRollIntentKeepMS {
			delete(m.Journal.RollIntents, key)
		}
	}
	if saveErr := m.saveLocked(); saveErr != nil {
		m.Deps.Logger().Error("hub: saving the roll intent failed", zap.String("key", req.CommandID), zap.Error(saveErr))
	}
}

// PendingRollEntries returns the entry legs of rolled orders of the job that were recorded and never placed,
// converted to the contract in effect (see rollIntentStore, roll_reconcile.go).
func (m *TSOrderMgr) PendingRollEntries(job *strat.StratJob, state *engine.State) []*strat.EnterReq {
	if job == nil || !job.Facts().Continuous() || state == nil {
		return nil
	}
	m.Mu.LockClean() // reads the roll intents of the journal
	defer m.Mu.Unlock()
	var keys []string
	for key, in := range m.Journal.RollIntents {
		if !in.Placed && in.SignalSid == job.Ins.ID && in.Strategy == job.Strat.Name && in.TimeFrame == job.TimeFrame {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	var out []*strat.EnterReq
	for _, key := range keys {
		in := m.Journal.RollIntents[key]
		from, _ := m.Deps.Symbols.Resolve(in.FromSymbol)
		_, ratio, ok := state.RollPath(job.Ins.ID, from)
		if !ok {
			ratio = 1
			m.Deps.Logger().Warn("hub: roll path unknown, the protective levels of the rolled entry are not converted",
				zap.String("pair", job.Ins.Symbol), zap.String("from", in.FromSymbol))
		}
		out = append(out, strat.RollEntryRequest(in.Strategy, in.From, in.Tag, in.Short, in.Qty, in.Leverage, in.StopLoss, in.TakeProfit, ratio))
	}
	return out
}

// observeAdjEvent is the Hub end of the data layer's events: a contract roll runs the roll handler of the account's
// jobs, an ex-date schedules the settlement of the holding on an embedded account.
func (m *TSOrderMgr) ObserveAdjEvent(evt *orm.AdjEvent) {
	if evt == nil {
		return
	}
	if evt.Kind == orm.AdjEventRoll {
		m.Mu.Lock()
		mine := make(map[*strat.StratJob]bool, len(m.Jobs))
		for _, j := range m.Jobs {
			mine[j] = true
		}
		m.Mu.Unlock()
		rollspkg.RollPositions(m.Deps.Strategies, func(j *strat.StratJob) bool { return mine[j] }, m, evt, m.Deps.Logger())
		return
	}
	if evt.Kind != orm.AdjEventCorpAction || m.Deps.Symbols == nil {
		return
	}
	ins := m.Deps.Symbols.BySID(evt.Sid)
	if ins == nil {
		return
	}
	host := m.SettleHost()
	if host == nil {
		m.warnSettlementUnsupported(ins, evt)
		return
	}
	host.ScheduleCorpActions(ins.Symbol, func(id string, last float64) []ledger.CorpAction {
		return accountpkg.CorpActionsOf(id, evt, last)
	})
}

// CheckContinuous verifies, for the jobs of the account, what the Hub path needs of the instruments it trades and
// warns about what it cannot do for them. It returns a typed error (errs.CodeNotSupport) naming the contracts of a
// continuous instrument that the account does not declare, when the roll table already names them; the contracts
// of the product that are declared nowhere are only warned about, since the table may never switch to them.
// On a remote Hub it also checks that the Hub serves the settle-event protocol (checkSettleTransport).
func (m *TSOrderMgr) CheckContinuous(jobs []*strat.StratJob) error {
	if err := m.checkSettleTransport(); err != nil {
		return err
	}
	var missing, undeclared []string
	for _, job := range jobs {
		if job == nil || job.Ins == nil {
			continue
		}
		if job.Facts().Continuous() {
			named := map[int32]bool{}
			if line := m.Deps.Strategies.RollLineOf(job.Ins.ID); !line.Empty() {
				for _, p := range line.Points {
					named[p.SubID] = true
				}
			}
			for _, c := range m.Deps.Symbols.ContractsOf(job.Ins) {
				if _, ok := m.Config.Bridge.Instruments[c.Symbol]; ok {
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
		m.Deps.Logger().Warn("hub: contracts of a continuous instrument are not declared by the account: orders on them are refused if the roll table switches to them",
			zap.Strings("contracts", slices.Compact(undeclared)))
	}
	if len(missing) > 0 {
		return errs.NewMsg(errs.CodeNotSupport, "continuous futures: the roll table names contracts the account does not declare: %s; declare them in the account's execution instruments", strings.Join(slices.Compact(missing), ", "))
	}
	return nil
}

// hubRollStore keeps the roll records in the Hub journal, under the manager's lock.
type hubRollStore struct{ m *TSOrderMgr }

func (s hubRollStore) LockRolls() func() { s.m.Mu.Lock(); return s.m.Mu.Unlock }

func (s hubRollStore) RollMap() map[string]*rollspkg.RollLeg {
	if s.m.Journal.RollIntents == nil {
		s.m.Journal.RollIntents = map[string]*HubRollIntent{}
	}
	return s.m.Journal.RollIntents
}

func (s hubRollStore) SaveRolls() error { return s.m.saveLocked() }

// rollBook is the account's roll state machine, built on first use.
func (m *TSOrderMgr) RollBook() *rollspkg.RollBook {
	m.rollOnce.Do(func() {
		env := rollspkg.RollEnv{Deps: m.Deps, Account: m.Deps.DefaultAccount, Mgr: func() accountpkg.IOrderMgr { return m }, KeepOnFail: true,
			Clock: m.Deps.Clock.TimeMS,
			Owns: func(j *strat.StratJob) bool {
				m.Mu.LockClean() // reads the job table only
				defer m.Mu.Unlock()
				for _, mine := range m.Jobs {
					if mine == j {
						return true
					}
				}
				return false
			}}
		m.rolls = rollspkg.NewRollBook(env, hubRollStore{m}, &rollspkg.LiveRoll{
			Mgr:       func() accountpkg.IOrderMgr { return m },
			IsWorking: m.rollExitWorking,
			Settle: func(wait time.Duration) {
				m.FlushSends(wait)
				_ = m.Poll(false)
			},
			Instrument: func(symbol string) (ledger.Instrument, bool) {
				inst, ok := m.Config.Bridge.Instruments[symbol]
				return inst, ok
			},
		})
	})
	return m.rolls
}

// rollExitWorking reports that a close of the order is frozen, unknown at the venue, or resting there.
func (m *TSOrderMgr) rollExitWorking(od *ormo.InOutOrder) bool {
	m.Mu.LockClean() // reads commands, lots and pending definitions
	defer m.Mu.Unlock()
	if m.submitStateLocked(od.ID) != "" {
		return true
	}
	for _, lot := range m.Journal.Lots {
		if lot.Record.Metadata.OrderID != od.ID {
			continue
		}
		if p, ok := m.Pending[hubLotKey(lot.Record.Strategy, lot.Record.Lot)]; ok && p.Order.Exit != nil {
			switch p.Order.Exit.State {
			case ledger.Filled, ledger.Canceled, ledger.Expired:
			default:
				return true
			}
		}
	}
	return false
}
