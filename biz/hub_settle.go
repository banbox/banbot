package biz

import (
	"errors"
	"sync"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
	"go.uber.org/zap"
)

// Settlement events of a Hub-hosted account. ONE emitter, execution.SettleHost, runs in this process for an
// embedded account and for a remote (separate-process) Hub alike: it has the calendars, the closed bars and the
// corporate-action store. It cannot know where the ledger is, so only the delivery differs:
//
//   - embedded: apply = the borrowed account's Store, source = the Store's settlement state;
//   - remote: apply = execution.RemoteSettle.Apply (one `/v1/settle-event` message per BookEvent), source = the
//     ledger's settlement state read back from the Hub (`/v1/settle-state`).
//
// So both accounts get the same events, in the same order, under the same deterministic event identities. Several
// robots attached to one Hub account each run their own host; the Hub applies an identity once. A host that is
// down at an event time catches up when it resumes (the ledger's last rolled days and unpaid receivables, and the
// corporate actions since). An event the Hub cannot take stays due, is retried and makes the host Degraded.

// settleRetryEvery is how often a degraded or backlogged remote host is retried without waiting for a bar.
const settleRetryEvery = 5 * time.Second

// settleHost builds the settlement host once. nil for an account without rule-bound instruments, and for a remote
// Hub port without the settle transport (a test double: warned about once).
func (m *HubOrderMgr) settleHost() *execution.SettleHost {
	remote := !m.config.LocalAccount
	if !remote && m.deps.SharedExecution == nil {
		return nil
	}
	m.settleOnce.Do(func() {
		var (
			apply  func(execution.BookEvent) error
			source execution.SettleSource
			ctx    = m.ctx
		)
		if remote {
			port, ok := m.config.Client.(execution.SettlePort)
			if !ok {
				if len(m.config.Bridge.Instruments) > 0 {
					m.deps.Logger().Warn("hub: the Hub port has no settle-event transport: ledger settlement events are not delivered",
						zap.Error(&execution.UnsupportedError{Feature: "settle events through a Hub port without the settle transport"}))
				}
				return
			}
			rs := &execution.RemoteSettle{Port: port, Account: m.config.Account, Sender: m.config.WriterID}
			m.settleRemote = rs
			apply, source = rs.Apply, rs.Source()
		} else {
			ctx = m.deps.SharedExecution.Context()
			apply = func(event execution.BookEvent) error {
				return m.deps.SharedExecution.WithState(func(s *execution.SharedAccount) error {
					_, err := s.Store().ApplyBookEvent(ctx, event)
					return err
				})
			}
			source = execution.StoreSettleSource(ctx, func(fn func(*execution.Store) error) error {
				return m.deps.SharedExecution.WithState(func(s *execution.SharedAccount) error { return fn(s.Store()) })
			})
		}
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
		}, nil, apply)
		for symbol, at := range delists {
			host.SetDelist(symbol, at)
		}
		// a restart resumes the day rolls and the payment of declared receivables from the ledger
		host.SetSource(source)
		ledgerSymbols := make(map[string]string, len(units))
		for _, u := range units {
			ledgerSymbols[u.Instrument.ID] = u.Symbol
		}
		if src := m.deps.corpCatchupSource(ctx, ledgerSymbols); src != nil {
			host.SetCorpSource(src)
		}
		if host.Tracked() > 0 {
			m.settle = host
			if remote {
				m.settleDone = make(chan struct{})
				go func() { defer close(m.settleDone); host.RunRetry(m.ctx, settleRetryEvery) }()
			}
		}
		if len(host.Untracked) > 0 {
			m.deps.Logger().Warn("hub: instruments with a session calendar the runtime could not resolve get no settlement events",
				zap.Strings("instruments", host.Untracked))
		}
	})
	return m.settle
}

// checkSettleTransport is the start check of a remote account that has rule-bound instruments: the Hub must
// serve this protocol version. A Hub that does not (older, or newer) is a typed start error
// (execution.ErrSettleUnsupported, execution.ErrSettleProtocol): the account's ledger would otherwise silently
// miss every day roll and corporate action. A Hub that cannot be reached right now is not an error here: the
// delivery degrades visibly and retries (SettleHealth).
func (m *HubOrderMgr) checkSettleTransport() error {
	if m.config.LocalAccount || m.settleHost() == nil || m.settleRemote == nil {
		return nil
	}
	err := m.settleRemote.Probe(m.ctx)
	if errors.Is(err, execution.ErrSettleUnsupported) || errors.Is(err, execution.ErrSettleProtocol) {
		return err
	}
	if err != nil && m.ctx.Err() == nil {
		m.deps.Logger().Warn("hub: the Hub's settle-event transport could not be checked at start; delivery retries", zap.Error(err))
	}
	return nil
}

// warnSettlementUnsupported says that an ex-date of an instrument cannot be applied to the account ledger: the
// account tracks no rule-bound instrument of that symbol (or the Hub port has no settle transport).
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
	m.deps.Logger().Warn("hub: an ex-date is not applied to the account ledger",
		zap.String("symbol", ins.Symbol), zap.Int64("ex_ms", evt.TimeMS), zap.Error(&execution.UnsupportedError{
			Feature:    "corporate-action settlement of an instrument the account tracks no rules for (the ledger restates only rule-bound instruments)",
			Instrument: ins.Symbol}))
}

// observeLedgerBar feeds a closed bar to the settlement host: day rolls by the instrument's calendar, futures
// marks, corporate-action cash from the bar rows of the live stream. On an embedded account a failing event fails
// the bar; on a remote Hub it makes the host degraded and is retried (the strategy keeps running, the status
// endpoints and the log say that the ledger lacks the event).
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
	err := host.ObserveBar(exs.Symbol, evt.EndMS, evt.Values)
	if err != nil && !m.config.LocalAccount && host.Health().Degraded {
		return nil
	}
	return err
}

// SettleHealth is the delivery state of this account's settlement events (zero value: healthy or untracked).
func (m *HubOrderMgr) SettleHealth() execution.SettleHealth {
	if host := m.settleHost(); host != nil {
		return host.Health()
	}
	return execution.SettleHealth{}
}

var hubSettleManagers sync.Map // *TradingState -> *HubOrderMgr

// BoundSettleHealth returns the settlement delivery state of the runtime's Hub account manager, if it has one.
func BoundSettleHealth(deps RuntimeDeps) (execution.SettleHealth, bool) {
	if deps.Trading == nil {
		return execution.SettleHealth{}, false
	}
	v, ok := hubSettleManagers.Load(deps.Trading)
	if !ok {
		return execution.SettleHealth{}, false
	}
	return v.(*HubOrderMgr).SettleHealth(), true
}

func bindSettleManager(m *HubOrderMgr) {
	if m.deps.Trading != nil {
		hubSettleManagers.Store(m.deps.Trading, m)
	}
}

// stopSettle joins the remote host's retry loop (m.ctx is already cancelled) and unbinds the manager.
func (m *HubOrderMgr) stopSettle() {
	m.settleOnce.Do(func() {}) // waits for a build in progress; none starts after this
	if m.settleDone != nil {
		<-m.settleDone
	}
	if m.deps.Trading != nil {
		hubSettleManagers.CompareAndDelete(m.deps.Trading, m)
	}
}
