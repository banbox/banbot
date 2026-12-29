package engine

import (
	"fmt"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// AdviceSubject says which job at what time a decision is about. Policy is the run_policy ID and Instrument is
// <market>@<symbol>, the names decisions are recorded under.
type AdviceSubject struct {
	Policy, Instrument, Account, TimeFrame string
	BarMS                                  int64 // end of the newest bar of the job, 0 before the first
	NowMS                                  int64 // time of the run
	// DecisionTF is the timeframe of the auxiliary-series callback the request is made in, "" on the job's own bar.
	DecisionTF string
}

// AdviceAsk is a new entry the port decides on.
type AdviceAsk struct {
	AdviceSubject
	Short bool
	strat.AdviceEntry
}

// AdvicePort decides on new entries of a run. It gets values only: neither a job nor anything else it could place or
// close orders with.
//
// Both methods run on the trading goroutine, and an entry may hold a lock of its job meanwhile. An implementation must
// answer from memory: no input or output, no model call, no waiting for another goroutine that does either. A trading
// run warns when an answer takes longer than adviceSlow. A panic refuses the entry.
type AdvicePort interface {
	// GateEntry is asked once per new entry of a strategy. req is a copy. The answer carries the RecordID of the
	// posture it follows: a pass without one counts as "advice does not cover this policy", and the side of its order
	// is not pinned.
	GateEntry(ask AdviceAsk, req *strat.EnterReq) strat.AdviceGate
	// View is the posture for a job; ok is false when advice does not cover it.
	View(sub AdviceSubject) (v strat.AdviceView, ok bool)
}

// AdviceOrderObserver is an optional extension of AdvicePort. EntryOrdered is called on the trading goroutine, under
// the rules of AdvicePort, when an entry with an AdviceGate.EntryID has become an order.
type AdviceOrderObserver interface {
	// orderID is the ID strategies see; historyKey is ormo.OdInfoArchiveKey of the row the order gets in the history.
	EntryOrdered(entryID string, orderID int64, historyKey string)
}

// adviceEntryMax bounds AdviceGate.EntryID; a longer one is dropped.
const adviceEntryMax = 64

const adviceSlow = 5 * time.Millisecond

type adviceKey struct{}

// adviceBinding is the advice of a run: the mode and who answers.
type adviceBinding struct {
	mode    string
	port    AdvicePort
	panics  atomic.Int64
	slow    atomic.Int64
	mu      sync.Mutex
	refused map[string]int // entries refused for their size after they were shrunk, by reason
}

var _ strat.AdviceHost = (*State)(nil)

// BindAdvice sets the advice of the run: once, before the first bar, mode and port together. It refuses a second
// call, a mode other than the configured ai_advice.mode or one that does not belong to the run (replay needs a backtest;
// shadow and paper need a dry_run), and a real or testnet environment, whatever the configuration was checked for
// before. After a refusal a run whose configuration enforces advice enters nothing new. In mode shadow the port is asked and its
// answers change nothing. Paper and replay without a port refuse every new entry and return an error.
func (s *State) BindAdvice(mode string, port AdvicePort) error {
	if s == nil || s.Core == nil {
		return fmt.Errorf("ai_advice: the run has no state to bind to")
	}
	switch mode {
	case config.AdviceReplay:
		if !s.Core.IsBacktest() {
			return fmt.Errorf("ai_advice: mode replay belongs to a backtest")
		}
	case config.AdviceShadow, config.AdvicePaper:
		if !s.Core.IsLive() || s.Core.IsReal() {
			return fmt.Errorf("ai_advice: mode %s needs a trading run with env dry_run", mode)
		}
	default:
		return fmt.Errorf("ai_advice: mode %q cannot be bound", mode)
	}
	if cfg := s.ConfigView(); cfg == nil || cfg.AdviceMode() != mode {
		return fmt.Errorf("ai_advice: mode %s is not the configured one", mode)
	}
	b := &adviceBinding{mode: mode, port: port, refused: map[string]int{}}
	if s.LoadOrStoreExt(adviceKey{}, b) != any(b) {
		return fmt.Errorf("ai_advice: the run has its advice already")
	}
	if port == nil {
		return fmt.Errorf("ai_advice: mode %s has nothing that answers", mode)
	}
	return nil
}

func (s *State) advice() *adviceBinding {
	b, _ := s.Ext(adviceKey{}).(*adviceBinding)
	return b
}

// adviceMissing reports a run whose configuration applies advice while nothing was bound.
func (s *State) adviceMissing() bool {
	cfg := s.ConfigView()
	if cfg == nil || cfg.AIAdvice == nil {
		return false
	}
	mode := cfg.AdviceMode()
	return mode == config.AdviceReplay || mode == config.AdvicePaper && !s.Core.IsBacktest()
}

// adviceSubject names a job in the terms of AdviceSubject.
func (s *State) adviceSubject(job *strat.StratJob) AdviceSubject {
	sub := AdviceSubject{Policy: job.Strat.Name, Instrument: job.Ins.Symbol, Account: job.Account, TimeFrame: job.TimeFrame, NowMS: job.NowMS(),
		DecisionTF: Of(job).DecisionTF()}
	if job.Strat.Policy != nil {
		sub.Policy = job.Strat.Policy.ID()
	}
	if market := s.SymbolCatalog().MarketFor(job.Ins); market != nil {
		sub.Instrument = market.Label + config.PairLabelSep + sub.Instrument
	}
	if job.Env != nil {
		sub.BarMS = job.Env.TimeStop
	}
	return sub
}

// GateEntry implements strat.AdviceHost.
func (s *State) GateEntry(job *strat.StratJob, req *strat.EnterReq, at strat.AdviceEntry) strat.AdviceGate {
	pass := strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}
	if s.reviewCooling(job, req.Short) {
		return strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceCooldown}
	}
	b := s.advice()
	if b == nil {
		if s.adviceMissing() {
			return strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}
		}
		return pass
	}
	gate := strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}
	if b.port != nil {
		gate = strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceInvalid}
		s.askAdvice(b, func() {
			gate = b.port.GateEntry(AdviceAsk{AdviceSubject: s.adviceSubject(job), Short: req.Short, AdviceEntry: at}, req.Clone())
		})
	}
	if len(gate.EntryID) > adviceEntryMax {
		gate.EntryID = ""
	}
	if b.mode == config.AdviceShadow {
		pass.EntryID = gate.EntryID
		return pass
	}
	return gate
}

// NoteAdviceOrder tells the port which order an entry it named became. Whatever the port does, the order stands.
func (s *State) NoteAdviceOrder(entryID string, orderID int64, historyKey string) {
	b := s.advice()
	if b == nil || entryID == "" {
		return
	}
	if observer, ok := b.port.(AdviceOrderObserver); ok {
		s.askAdvice(b, func() { observer.EntryOrdered(entryID, orderID, historyKey) })
	}
}

// AdviceView implements strat.AdviceHost.
func (s *State) AdviceView(job *strat.StratJob) (v strat.AdviceView, ok bool) {
	b := s.advice()
	if b == nil {
		return strat.AdviceView{}, s.adviceMissing()
	}
	if b.mode == config.AdviceShadow {
		return strat.AdviceView{}, false
	}
	ok = true
	if b.port != nil {
		s.askAdvice(b, func() {
			answer, covered := b.port.View(s.adviceSubject(job))
			v, ok = answer, covered
		})
	}
	return v, ok
}

// askAdvice runs one question to the port. A panic stays here, so that the rest of the strategy callback (its exits)
// runs; the caller's answer is then the refusing one it started with.
func (s *State) askAdvice(b *adviceBinding, ask func()) {
	start := time.Now()
	defer func() {
		if cause := recover(); cause != nil {
			if b.panics.Add(1) == 1 {
				s.Core.Log().Error("ai_advice: the advice port panicked, an entry it is asked about is refused while it does", zap.Any("cause", cause), zap.Stack("stack"))
			}
			return
		}
		// powers of two keep a port that is always slow from filling the log
		if took := time.Since(start); took > adviceSlow && b.mode != config.AdviceReplay {
			if n := b.slow.Add(1); n&(n-1) == 0 {
				s.Core.Log().Warn("ai_advice: the advice port holds up trading, it must answer from memory", zap.Duration("took", took), zap.Int64("times", n))
			}
		}
	}()
	ask()
}

// NoteScaledRefusal implements strat.AdviceHost.
func (s *State) NoteScaledRefusal(reason string) {
	if b := s.advice(); b != nil {
		b.mu.Lock()
		b.refused[reason]++
		b.mu.Unlock()
	}
}

// AdviceScaledRefusals counts, by reason, the entries that were refused for their size after the gate had shrunk them.
// They are part of RejectCounts.
func (s *State) AdviceScaledRefusals() map[string]int {
	b := s.advice()
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return maps.Clone(b.refused)
}

// SubmitManualEnter submits an entry a person placed or approved: SubmitEnter without the advice gate.
func (e Job) SubmitManualEnter(req *strat.EnterReq) *errs.Error {
	return e.Eng().SubmitManualEnter(req)
}

// ContinueRoll holds the entry that continues od on the new contract, for the engine's own rolls: what
// JobOrders.RollEntry holds, without the advice gate.
func (e Job) ContinueRoll(od *ormo.InOutOrder, qty, priceRatio float64) {
	var stop, profit float64
	if sl := od.GetStopLoss(); sl != nil {
		stop = sl.Price
	}
	if tp := od.GetTakeProfit(); tp != nil {
		profit = tp.Price
	}
	e.HoldRollEntry(strat.RollEntryRequest(e.Strat.Name, od.ID, od.EnterTag, od.Short, qty, od.Leverage, stop, profit, priceRatio))
}
