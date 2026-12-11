package biz

import (
	"errors"
	"slices"
	"strings"

	"github.com/banbox/banbot/calendar"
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
//   - Settlement events of the account's ledger (corporate actions, day rolls of calendar instruments) can only be
//     applied by the process that owns the account store: an embedded account (LocalAccount) applies them through
//     execution.SettleHost like the back-test ledger; a remote Hub is driven by commands and has no port for them, so
//     the manager says so at start and at every ex-date it sees (a typed *execution.UnsupportedError in the log),
//     the holding is not restated.

// hubRollIntent is the recorded entry leg of one rolled order.
type hubRollIntent struct {
	Key        string // command identity of the entry (strat.RollEntryCommandID)
	Strategy   string
	TimeFrame  string
	SignalSid  int32
	From       int64  // order id of the old leg
	FromSymbol string // contract of the old leg
	Short      bool
	Qty        float64
	Tag        string
	Leverage   float64
	StopLoss   float64 // price level of the old leg, in its contract's raw prices
	TakeProfit float64
	AtMS       int64
	Placed     bool
}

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
			FromSymbol: od.Symbol, Short: od.Short, Qty: qty, Tag: od.EnterTag, Leverage: od.Leverage, AtMS: now}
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
func (m *HubOrderMgr) PendingRollEntries(job *strat.StratJob, state *strat.State) []*strat.EnterReq {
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

// warnSettlementUnsupported says that an ex-date of an instrument the account holds cannot be applied to its
// ledger: a remote Hub owns the ledger and has no command for settlement events, and an embedded account tracks
// no rule-bound instrument of that symbol.
func (m *HubOrderMgr) warnSettlementUnsupported(ins *orm.Instrument, evt *orm.AdjEvent) {
	m.mu.Lock()
	if m.takeoverWarned == nil {
		m.takeoverWarned = map[string]bool{}
	}
	key := "settle/" + ins.Symbol
	seen := m.takeoverWarned[key]
	m.takeoverWarned[key] = true
	m.mu.Unlock()
	if seen {
		return
	}
	feature := "corporate-action settlement on a Hub account that is not embedded (the ledger lives in the Hub host: no port applies settlement events, the holding is not restated at the ex-date)"
	if m.config.LocalAccount {
		feature = "corporate-action settlement of an instrument the account tracks no rules for (the embedded ledger restates only rule-bound instruments)"
	}
	m.deps.Logger().Warn("hub: an ex-date is not applied to the account ledger",
		zap.String("symbol", ins.Symbol), zap.Int64("ex_ms", evt.TimeMS), zap.Error(&execution.UnsupportedError{Feature: feature, Instrument: ins.Symbol}))
}

// settleHost builds the settlement host of an embedded account once: the same execution.SettleHost the back-test
// ledger and SharedOrderMgr use, over the account the runtime borrows. nil for a remote Hub or an account without
// rule-bound instruments.
func (m *HubOrderMgr) settleHost() *execution.SettleHost {
	if !m.config.LocalAccount || m.deps.SharedExecution == nil {
		return nil
	}
	m.settleOnce.Do(func() {
		units := make([]execution.BanexgInstrument, 0, len(m.config.Bridge.Instruments))
		cals := map[string]*calendar.Calendar{}
		delists := map[string]int64{} // venue symbol -> delisting time
		for symbol, inst := range m.config.Bridge.Instruments {
			units = append(units, execution.BanexgInstrument{Symbol: symbol, Instrument: inst})
			if ins, err := m.deps.Symbols.Resolve(symbol); err == nil {
				if inst.Calendar != "" {
					cals[inst.Calendar] = m.deps.Symbols.Calendar(ins)
				}
				if ins != nil && ins.DelistMs > 0 {
					delists[symbol] = ins.DelistMs
				}
			}
		}
		host := execution.NewSettleHost(units, func(id string) (*calendar.Calendar, bool) {
			cal, ok := cals[id]
			return cal, ok
		}, nil, func(event execution.BookEvent) error {
			return m.deps.SharedExecution.WithState(func(s *SharedAccount) error {
				_, err := s.Store().ApplyBookEvent(m.deps.SharedExecution.Context(), event)
				return err
			})
		})
		for symbol, at := range delists {
			host.SetDelist(symbol, at)
		}
		// a restart resumes the day rolls and the payment of declared receivables from the ledger
		host.SetSource(execution.StoreSettleSource(m.deps.SharedExecution.Context(), func(fn func(*execution.Store) error) error {
			return m.deps.SharedExecution.WithState(func(s *SharedAccount) error { return fn(s.Store()) })
		}))
		ledgerSymbols := make(map[string]string, len(units))
		for _, u := range units {
			ledgerSymbols[u.Instrument.ID] = u.Symbol
		}
		if src := m.deps.corpCatchupSource(m.deps.SharedExecution.Context(), ledgerSymbols); src != nil {
			host.SetCorpSource(src)
		}
		if host.Tracked() > 0 {
			m.settle = host
		}
		if len(host.Untracked) > 0 {
			m.deps.Logger().Warn("hub: instruments with a session calendar the runtime could not resolve get no settlement events",
				zap.Strings("instruments", host.Untracked))
		}
	})
	return m.settle
}

// observeLedgerBar feeds a closed bar to the settlement host of an embedded account: day rolls by the instrument's
// calendar, futures marks, corporate-action cash from the bar rows of the live stream.
func (m *HubOrderMgr) observeLedgerBar(evt *orm.DataSeries) error {
	if evt == nil || !evt.Closed || evt.IsWarmUp {
		return nil
	}
	host := m.settleHost()
	if host == nil {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.deps.Symbols, evt)
	if exs == nil || exs.Symbol == "" {
		return nil
	}
	return host.ObserveBar(exs.Symbol, evt.EndMS, evt.Values)
}

// CheckContinuous verifies, for the jobs of the account, what the Hub path needs of the instruments it trades and
// warns about what it cannot do for them. It returns a typed error (errs.CodeNotSupport) naming the contracts of a
// continuous instrument that the account does not declare, when the roll table already names them; the contracts
// of the product that are declared nowhere are only warned about, since the table may never switch to them.
// Instruments with a session calendar on a remote Hub get a warning that their settlement events are not applied.
func (m *HubOrderMgr) CheckContinuous(jobs []*strat.StratJob) error {
	var missing, undeclared, calendars []string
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
		if !m.config.LocalAccount {
			if cal := job.Ins.Calendar(); cal != nil && !cal.Full() {
				calendars = append(calendars, job.Ins.Symbol)
			}
		}
	}
	slices.Sort(missing)
	slices.Sort(undeclared)
	slices.Sort(calendars)
	if len(undeclared) > 0 {
		m.deps.Logger().Warn("hub: contracts of a continuous instrument are not declared by the account: orders on them are refused if the roll table switches to them",
			zap.Strings("contracts", slices.Compact(undeclared)))
	}
	if len(calendars) > 0 {
		m.deps.Logger().Warn("hub: remote Hub account: corporate actions and the day rolls of session-calendar instruments are settled by the Hub host, not by this runtime",
			zap.Error(&execution.UnsupportedError{Feature: "corporate-action settlement on a Hub account that is not embedded", Instrument: strings.Join(slices.Compact(calendars), ",")}))
	}
	if len(missing) > 0 {
		return errs.NewMsg(errs.CodeNotSupport, "continuous futures: the roll table names contracts the account does not declare: %s; declare them in the account's execution instruments", strings.Join(slices.Compact(missing), ", "))
	}
	return nil
}
