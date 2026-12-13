package trader

import (
	"fmt"
	"iter"
	"math"
	"slices"
	"sync"

	"github.com/banbox/banbot/biz"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"go.uber.org/zap"
)

// BarPolicy is everything in the bar pipeline that depends on the run mode. The pipeline (Trader.feedClosedSeries
// and barCtx.runAccount) is written once; a policy is chosen when the Trader is built and the pipeline only asks
// it. Policies are small comparable values, so choosing one never allocates and the calls are cheap per-bar
// interface calls (never per order).
type BarPolicy interface {
	// BeforeBar runs the guards that must see a bar before its price is registered (backtest data-gap guard and
	// delist sweep). Called for non-warm-up bars only.
	BeforeBar(t *Trader, evt *orm.DataSeries, exs *orm.Instrument) *errs.Error
	// CoarseFallback reports that a bar whose timeframe has order matching off is still matched when an open order
	// falls back to this coarse timeframe (a simulated clock).
	CoarseFallback() bool
	// ReconcileRolls reports that the first bar of a continuous series reconciles contract rolls the process
	// missed (the local roll book of a backtest starts clean).
	ReconcileRolls() bool
	// StaleEnvBar reports that a bar of an existing environment was already processed and must be dropped; it also
	// warns about bars the feed skipped.
	StaleEnvBar(t *Trader, env *ta.BarEnv, evt *orm.DataSeries, exs *orm.Instrument) bool
	// Expired reports that the bar arrived too late to open orders on (live feeds only).
	Expired(t *Trader, evt *orm.DataSeries, exs *orm.Instrument) bool
	// LogsBars reports that every non-warm-up bar logs the per-account open order counts.
	LogsBars() bool
	// Parallel reports that accounts, and the jobs of an account, run concurrently on a bar.
	Parallel() bool
	// OrderedJobs reports that the jobs of an account run in sorted key order (reproducible fills).
	OrderedJobs() bool
}

// policyFor picks the policy of a runtime from its mode: a backtest is always serial and ordered (issue 111),
// live runs may fan out, and a runtime with no mode set behaves like a live one without the live-only checks.
func policyFor(deps *biz.RuntimeDeps) BarPolicy {
	if deps == nil || deps.Core == nil {
		return plainPolicy{}
	}
	switch parallel := deps.Core.ParallelOnBar(); {
	case deps.Core.IsBacktest():
		return backtestPolicy{}
	case deps.Core.IsLive():
		return livePolicy{parallel: parallel}
	default:
		return plainPolicy{parallel: parallel}
	}
}

// policy is the Trader's bar policy; a Trader assembled without NewTrader derives it from its runtime.
func (t *Trader) policy() BarPolicy {
	if t.bar != nil {
		return t.bar
	}
	return policyFor(t.runtime)
}

// gapGuards is the data-gap guard and delist sweep shared by every policy that simulates the clock.
type gapGuards struct{}

func (gapGuards) BeforeBar(t *Trader, evt *orm.DataSeries, exs *orm.Instrument) *errs.Error {
	if genv, ok := t.strategyEnv(strat.Key(exs, evt.TimeFrame)); ok && genv != nil {
		nextOpen, _ := evt.FloatValue("open")
		if gerr := t.guardBarGap(exs.Calendar(), evt.TimeMS, evt.TimeFrame, exs.Symbol, genv.TimeStop, genv.TFMSecs, nextOpen); gerr != nil {
			return gerr
		}
	}
	return t.sweepDelistedAll(evt.TimeMS)
}

// noLiveChecks are the live-only hooks a simulated run skips.
type noLiveChecks struct{}

func (noLiveChecks) StaleEnvBar(*Trader, *ta.BarEnv, *orm.DataSeries, *orm.Instrument) bool {
	return false
}
func (noLiveChecks) Expired(*Trader, *orm.DataSeries, *orm.Instrument) bool { return false }
func (noLiveChecks) LogsBars() bool                                         { return false }

// backtestPolicy: gap/delist guards, coarse-timeframe fallback matching, always serial in sorted order.
type backtestPolicy struct {
	gapGuards
	noLiveChecks
}

func (backtestPolicy) CoarseFallback() bool { return true }
func (backtestPolicy) ReconcileRolls() bool { return false }
func (backtestPolicy) Parallel() bool       { return false }
func (backtestPolicy) OrderedJobs() bool    { return true }

// plainPolicy: a runtime with neither backtest nor live mode.
type plainPolicy struct {
	gapGuards
	noLiveChecks
	parallel bool
}

func (plainPolicy) CoarseFallback() bool { return false }
func (plainPolicy) ReconcileRolls() bool { return true }
func (p plainPolicy) Parallel() bool     { return p.parallel }
func (plainPolicy) OrderedJobs() bool    { return false }

// livePolicy: real-time feed. Late bars are dropped or marked expired and every bar is logged.
type livePolicy struct{ parallel bool }

func (livePolicy) BeforeBar(*Trader, *orm.DataSeries, *orm.Instrument) *errs.Error { return nil }
func (livePolicy) CoarseFallback() bool                                            { return false }
func (livePolicy) ReconcileRolls() bool                                            { return true }
func (livePolicy) LogsBars() bool                                                  { return true }
func (p livePolicy) Parallel() bool                                                { return p.parallel }
func (livePolicy) OrderedJobs() bool                                               { return false }

func (livePolicy) StaleEnvBar(t *Trader, env *ta.BarEnv, evt *orm.DataSeries, exs *orm.Instrument) bool {
	if env.TimeStop > evt.TimeMS {
		// This bar has expired, ignore it, the crawler may push the processed expired bar when starting
		return true
	}
	if env.TimeStop > 0 && env.TimeStop < evt.TimeMS {
		lackNum := int(math.Round(float64(evt.TimeMS-env.TimeStop) / float64(env.TFMSecs)))
		if lackNum > 0 {
			t.Logger().Warn("taEnv bar lack", zap.Int("num", lackNum), zap.String("env", exs.Symbol+"_"+evt.TimeFrame))
		}
	}
	return false
}

// Expired measures the delay from the bar's own end (a session-grid bar is not TimeMS + timeframe long).
func (livePolicy) Expired(t *Trader, evt *orm.DataSeries, exs *orm.Instrument) bool {
	if evt.IsWarmUp {
		return false
	}
	tfSecs := utils2.TFToSecs(evt.TimeFrame)
	delaySecs := int((t.TimeMS()-evt.TimeMS)/1000) - tfSecs
	if orderspkg.SessionCalendar(evt.Ins) != nil {
		delaySecs = int((t.TimeMS() - orderspkg.SeriesEndMSForMatch(evt)) / 1000)
	}
	if delaySecs < max(60, tfSecs/2) {
		return false
	}
	t.Logger().Warn(fmt.Sprintf("%s/%s delay %v s, open order disabled for this data series", exs.Symbol, evt.TimeFrame, delaySecs))
	return true
}

// orderedJobs yields the jobs of an account with their keys, sorted by key when ordered. A runtime has a handful
// of jobs per series: the keys are sorted in a stack buffer.
func orderedJobs(jobs map[string]*strat.StratJob, ordered bool) iter.Seq2[string, *strat.StratJob] {
	return func(yield func(string, *strat.StratJob) bool) {
		if !ordered {
			for key, job := range jobs {
				if !yield(key, job) {
					return
				}
			}
			return
		}
		var buf [16]string
		keys := buf[:0]
		for key := range jobs {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			if !yield(key, jobs[key]) {
				return
			}
		}
	}
}

// fanOut is the parallel scheduler of one level (accounts of a bar, or jobs of an account): goroutines run the
// work and the failure with the smallest key wins, so the reported error does not depend on timing. The serial
// scheduler is a nil *fanOut: the pipeline then calls the work inline.
type fanOut struct {
	wg  sync.WaitGroup
	mu  sync.Mutex
	key string
	err *errs.Error
}

func newFanOut(parallel bool) *fanOut {
	if !parallel {
		return nil
	}
	return new(fanOut)
}

func (f *fanOut) fail(key string, err *errs.Error) {
	f.mu.Lock()
	if f.err == nil || key < f.key {
		f.key, f.err = key, err
	}
	f.mu.Unlock()
}

// recoverFail is deferred by a fanned-out account goroutine: a panic fails the bar with its error (logged with the
// stack), so the joiner returns it instead of the process dying with the other accounts' work half done.
func (f *fanOut) recoverFail(key string) {
	if value := recover(); value != nil {
		f.fail(key, errs.New(core.ErrRunTime, goroutine.Panicked("trader.fanOut", value)))
	}
}

// wait joins the goroutines and returns the winning failure.
func (f *fanOut) wait() *errs.Error {
	f.wg.Wait()
	return f.err
}
