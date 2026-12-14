package orders

import (
	exacct "github.com/banbox/banbot/execution/account"

	"errors"
	"time"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"go.uber.org/zap"
)

// settleRetryEvery is how often a degraded or backlogged remote host is retried without waiting for a bar.
const settleRetryEvery = 5 * time.Second

// settleHost builds the settlement host once. nil for an account without rule-bound instruments, and for a remote
// Hub port without the settle transport (a test double: warned about once).
func (m *TSOrderMgr) SettleHost() *exacct.SettleHost {
	remote := !m.Config.LocalAccount
	if !remote && m.Deps.SharedExecution == nil {
		return nil
	}
	m.settleOnce.Do(func() {
		var (
			apply  func(ledger.BookEvent) error
			source exacct.SettleSource
			paper  exacct.MarketStateSink // the paper venue's market-state input; nil for a real account
			ctx    = m.Ctx
		)
		if remote {
			port, ok := m.Config.Client.(exacct.SettlePort)
			if !ok {
				if len(m.Config.Bridge.Instruments) > 0 {
					m.Deps.Logger().Warn("hub: the Hub port has no settle-event transport: ledger settlement events are not delivered",
						zap.Error(&ledger.UnsupportedError{Feature: "settle events through a Hub port without the settle transport"}))
				}
				return
			}
			rs := &exacct.RemoteSettle{Port: port, Account: m.Config.Account, Sender: m.Config.WriterID}
			m.settleRemote = rs
			apply, source = rs.Apply, rs.Source()
			paper = paperMarketSink(nil, rs, m.dryRun())
		} else {
			ctx = m.Deps.SharedExecution.Context()
			apply = func(event ledger.BookEvent) error {
				return m.Deps.SharedExecution.WithState(func(s *exacct.SharedAccount) error {
					_, err := s.Records().ApplyBookEvent(ctx, event)
					return err
				})
			}
			paper = paperMarketSink(m.Deps.SharedExecution, nil, true)
			source = exacct.RecordSettleSource(ctx, func(fn func(exacct.RecordStore) error) error {
				return m.Deps.SharedExecution.WithState(func(s *exacct.SharedAccount) error { return fn(s.Records()) })
			})
		}
		units := make([]exacct.SettleUnit, 0, len(m.Config.Bridge.Instruments))
		cals := map[string]*calendar.Calendar{}
		delists := map[string]int64{} // venue symbol -> delisting time
		for symbol, inst := range m.Config.Bridge.Instruments {
			units = append(units, exacct.SettleUnit{Symbol: symbol, Instrument: inst})
			if ins, err := m.Deps.Symbols.Resolve(symbol); err == nil {
				if inst.Calendar != "" {
					cals[inst.Calendar] = m.Deps.Symbols.Calendar(ins)
				}
				if ins != nil && ins.DelistMs > 0 {
					delists[symbol] = ins.DelistMs
				}
			}
		}
		host := exacct.NewSettleHost(units, func(id string) (*calendar.Calendar, bool) {
			cal, ok := cals[id]
			return cal, ok
		}, paper, apply)
		if remote && paper != nil {
			host.SoftMarketState()
		}
		for symbol, at := range delists {
			host.SetDelist(symbol, at)
		}
		// a restart resumes the day rolls and the payment of declared receivables from the ledger
		host.SetSource(source)
		ledgerSymbols := make(map[string]string, len(units))
		for _, u := range units {
			ledgerSymbols[u.Instrument.ID] = u.Symbol
		}
		if src := corpCatchupSourceOf(m.Deps, ctx, ledgerSymbols); src != nil {
			host.SetCorpSource(src)
		}
		if host.Tracked() > 0 {
			m.settle = host
			if remote {
				m.settleDone = make(chan struct{})
				goroutine.Go(m.Ctx, "orders.TSOrderMgr.SettleHost", func() { defer close(m.settleDone); host.RunRetry(m.Ctx, settleRetryEvery) })
			}
		}
		if len(host.Untracked) > 0 {
			m.Deps.Logger().Warn("hub: instruments with a session calendar the runtime could not resolve get no settlement events",
				zap.Strings("instruments", host.Untracked))
		}
	})
	return m.settle
}

// paperMarketSink is where the settlement host sends the market state a paper venue guards its fills by: the
// embedded account (when its venue is simulated) or the Hub port (on a dry run, when it carries the message). A
// real venue has none: nil, never a typed nil.
func paperMarketSink(local *exacct.SharedAccountBorrow, remote *exacct.RemoteSettle, dry bool) exacct.MarketStateSink {
	switch {
	case !dry:
		return nil
	case local != nil:
		if local.IsSimulated() {
			return local
		}
	case remote != nil:
		return remote.MarketSink()
	}
	return nil
}

// dryRun reports a run on the paper account (env dry_run): the account's venue then guards its fills by the market
// state the settlement host feeds it.
func (m *TSOrderMgr) dryRun() bool {
	return m.Deps.Config != nil && m.Deps.Config.View() != nil && m.Deps.Config.View().Env == core.RunEnvDryRun
}

// checkSettleTransport is the start check of a remote account that has rule-bound instruments: the Hub must
// serve this protocol version. A Hub that does not (older, or newer) is a typed start error
// (exacct.ErrSettleUnsupported, exacct.ErrSettleProtocol): the account's ledger would otherwise silently
// miss every day roll and corporate action. A Hub that cannot be reached right now is not an error here: the
// delivery degrades visibly and retries (SettleHealth).
func (m *TSOrderMgr) checkSettleTransport() error {
	if m.Config.LocalAccount || m.SettleHost() == nil || m.settleRemote == nil {
		return nil
	}
	err := m.settleRemote.Probe(m.Ctx)
	if errors.Is(err, exacct.ErrSettleUnsupported) || errors.Is(err, exacct.ErrSettleProtocol) {
		return err
	}
	if err != nil && m.Ctx.Err() == nil {
		m.Deps.Logger().Warn("hub: the Hub's settle-event transport could not be checked at start; delivery retries", zap.Error(err))
	}
	return nil
}

// warnSettlementUnsupported says that an ex-date of an instrument cannot be applied to the account ledger: the
// account tracks no rule-bound instrument of that symbol (or the Hub port has no settle transport).
func (m *TSOrderMgr) warnSettlementUnsupported(ins *orm.Instrument, evt *orm.AdjEvent) {
	m.Mu.Lock()
	if m.takeoverWarned == nil {
		m.takeoverWarned = map[string]bool{}
	}
	key := "settle/" + ins.Symbol
	seen := m.takeoverWarned[key]
	m.takeoverWarned[key] = true
	m.Mu.Unlock()
	if seen {
		return
	}
	m.Deps.Logger().Warn("hub: an ex-date is not applied to the account ledger",
		zap.String("symbol", ins.Symbol), zap.Int64("ex_ms", evt.TimeMS), zap.Error(&ledger.UnsupportedError{
			Feature:    "corporate-action settlement of an instrument the account tracks no rules for (the ledger restates only rule-bound instruments)",
			Instrument: ins.Symbol}))
}

// observeLedgerBar feeds a closed bar to the settlement host: day rolls by the instrument's calendar, futures
// marks, corporate-action cash from the bar rows of the live stream. On an embedded account a failing event fails
// the bar; on a remote Hub it makes the host degraded and is retried (the strategy keeps running, the status
// endpoints and the log say that the ledger lacks the event).
func (m *TSOrderMgr) observeLedgerBar(evt *orm.DataSeries) error {
	if evt == nil || !evt.Closed || evt.IsWarmUp {
		return nil
	}
	host := m.SettleHost()
	if host == nil {
		return nil
	}
	exs := orm.ResolveSeriesExSymbolWithSymbolState(m.Deps.Symbols, evt)
	if exs == nil || exs.Symbol == "" {
		return nil
	}
	err := host.ObserveBar(m.Ctx, exs.Symbol, evt.EndMS, evt.Values)
	if err != nil && !m.Config.LocalAccount && host.Health().Degraded {
		return nil
	}
	return err
}

// SettleHealth is the delivery state of this account's settlement events (zero value: healthy or untracked).
func (m *TSOrderMgr) SettleHealth() exacct.SettleHealth {
	if host := m.SettleHost(); host != nil {
		return host.Health()
	}
	return exacct.SettleHealth{}
}

// BoundSettleHealth returns the settlement delivery state of the runtime's Hub account manager, if it has one.
func BoundSettleHealth(deps *biz.RuntimeDeps) (exacct.SettleHealth, bool) {
	if deps.Trading == nil {
		return exacct.SettleHealth{}, false
	}
	m := biz.SlotOf[TSOrderMgr](deps.Trading).Load()
	if m == nil {
		return exacct.SettleHealth{}, false
	}
	return m.SettleHealth(), true
}

func bindSettleManager(m *TSOrderMgr) {
	if m.Deps.Trading != nil {
		biz.SlotOf[TSOrderMgr](m.Deps.Trading).Store(m)
	}
}

// stopSettle joins the remote host's retry loop (m.ctx is already cancelled) and unbinds the manager.
func (m *TSOrderMgr) stopSettle() {
	m.settleOnce.Do(func() {}) // waits for a build in progress; none starts after this
	if m.settleDone != nil {
		<-m.settleDone
	}
	if m.Deps.Trading != nil {
		biz.SlotOf[TSOrderMgr](m.Deps.Trading).CompareAndSwap(m, nil)
	}
}
