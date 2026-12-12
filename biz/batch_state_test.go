package biz

import (
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

const fireAllBatchMS = int64(^uint64(0) >> 1)

var (
	batchSidMu sync.Mutex
	batchSids  = map[string]int32{}
)

func batchTestSid(symbol string) int32 {
	batchSidMu.Lock()
	defer batchSidMu.Unlock()
	if sid, ok := batchSids[symbol]; ok {
		return sid
	}
	sid := int32(len(batchSids) + 1)
	batchSids[symbol] = sid
	return sid
}

func batchTestJob(strategy *strat.TradeStrat, symbol string) *strat.StratJob {
	// every symbol is its own instrument: a batch task is keyed by the instrument id
	return &strat.StratJob{Strat: strategy, Env: &ta.BarEnv{}, Ins: &orm.Instrument{ID: batchTestSid(symbol), Symbol: symbol}}
}

// batchTestDeps is the smallest runtime that can schedule and fire batches:
// a clock for admission plus the order and trading state of the fire path.
func batchTestDeps() *RuntimeDeps {
	return &RuntimeDeps{
		Env:    &rtenv.Env{Clock: btime.NewClockState(true, nil)},
		Orders: ormo.NewOrderState(), Trading: NewTradingState()}
}

type batchRuntimeOrderMgr struct {
	IOrderMgr
	calls int
}

func (m *batchRuntimeOrderMgr) ProcessOrders(*strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	m.calls++
	return nil, nil, nil
}

func TestBatchStatesAreIsolated(t *testing.T) {
	deps := batchTestDeps()
	first, second := strat.NewBatchState(), strat.NewBatchState()
	var firstCalls, secondCalls int
	firstStrategy := &strat.TradeStrat{Name: "first", OnBatchJobs: func([]*strat.StratJob) { firstCalls++ }}
	secondStrategy := &strat.TradeStrat{Name: "second", OnBatchJobs: func([]*strat.StratJob) { secondCalls++ }}
	AddBatchJobWithRuntimeDeps(deps, first, "default", "1m", batchTestJob(firstStrategy, "BTC/USDT"), nil)
	AddBatchJobWithRuntimeDeps(deps, second, "default", "1m", batchTestJob(secondStrategy, "ETH/USDT"), nil)

	TryFireBatchesWithRuntimeDeps(deps, first, fireAllBatchMS, true)
	if firstCalls != 1 || secondCalls != 0 || first.PendingCount() != 0 || second.PendingCount() != 1 {
		t.Fatalf("states leaked: calls=%d/%d pending=%d/%d", firstCalls, secondCalls, first.PendingCount(), second.PendingCount())
	}
	first.SetLastBatchMS(100)
	second.SetLastBatchMS(200)
	if first.LastBatchMS() != 100 || second.LastBatchMS() != 200 {
		t.Fatalf("timestamps leaked: first=%d second=%d", first.LastBatchMS(), second.LastBatchMS())
	}
}

func TestRuntimeBatchAdmissionUsesOwnedClock(t *testing.T) {
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(100_000)
	state := strat.NewBatchState()
	strategy := &strat.TradeStrat{Name: "runtime-clock"}
	AddBatchJobWithRuntimeDeps(&RuntimeDeps{
		Env: &rtenv.Env{Clock: clock},
	}, state, "default", "1m",
		batchTestJob(strategy, "BTC/USDT"), nil)

	ready, _ := state.TakeReady(1+core.DelayBatchMS+1, false)
	if len(ready) != 0 {
		t.Fatalf("runtime batch became ready before its owned clock: %d", len(ready))
	}
	ready, _ = state.TakeReady(clock.TimeMS()+core.DelayBatchMS+1, false)
	if len(ready) != 1 {
		t.Fatalf("runtime batch ready count = %d, want 1", len(ready))
	}
}

func TestTraderZeroValueBatchStateInitializesOnceConcurrently(t *testing.T) {
	var trader Trader
	const callers = 64
	states := make(chan *strat.BatchState, callers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			states <- trader.BatchState()
		}()
	}
	close(start)
	wg.Wait()
	close(states)

	var first *strat.BatchState
	for state := range states {
		if state == nil {
			t.Fatal("zero-value trader returned nil batch state")
		}
		if first == nil {
			first = state
		} else if state != first {
			t.Fatalf("zero-value trader initialized multiple batch states: %p and %p", first, state)
		}
	}
}

// A nil batch state queues and fires nothing: there is no process-wide batch
// queue behind it.
func TestTypedBatchAPIsIgnoreNilBatchState(t *testing.T) {
	fired := 0
	strategy := &strat.TradeStrat{Name: "typed-nil", OnBatchJobs: func([]*strat.StratJob) { fired++ }}
	job := batchTestJob(strategy, "BTC/USDT")

	deps := batchTestDeps()
	AddBatchJobWithRuntimeDeps(deps, nil, "default", "1m", job, nil)
	if got := TryFireBatchesWithRuntimeDeps(deps, nil, fireAllBatchMS, true); got != 0 || fired != 0 {
		t.Fatalf("nil batch state queued or fired a task: wait=%d fired=%d", got, fired)
	}
}

func TestRuntimeBatchPathUsesTypedOrderManager(t *testing.T) {
	state := strat.NewBatchState()
	manager := &batchRuntimeOrderMgr{}
	trading := NewTradingState()
	trading.SetOrderManager("typed-account", manager)
	deps := &RuntimeDeps{
		Env: &rtenv.Env{Clock: btime.NewClockState(true, nil)},

		Orders:         ormo.NewOrderState(),
		Trading:        trading,
		DefaultAccount: "typed-account",
	}
	strategy := &strat.TradeStrat{Name: "typed-runtime-batch", OnBatchJobs: func([]*strat.StratJob) {}}
	AddBatchJobWithRuntimeDeps(deps, state, "typed-account", "1m", batchTestJob(strategy, "BTC/USDT"), nil)

	TryFireBatchesWithRuntimeDeps(deps, state, fireAllBatchMS, false)

	if manager.calls != 1 {
		t.Fatalf("typed order manager calls = %d, want 1", manager.calls)
	}
}

func TestRuntimeBatchPathDoesNotFallbackWhenTypedStateIsIncomplete(t *testing.T) {
	state := strat.NewBatchState()
	var callbackCalls int
	strategy := &strat.TradeStrat{
		Name:        "incomplete-runtime-batch",
		OnBatchJobs: func([]*strat.StratJob) { callbackCalls++ },
	}
	AddBatchJobWithRuntimeDeps(batchTestDeps(), state, "other-account", "1m", batchTestJob(strategy, "BTC/USDT"), nil)

	// Neither a runtime without order/trading state nor a missing runtime may fire the queue.
	for name, deps := range map[string]*RuntimeDeps{"incomplete": {
		Env: &rtenv.Env{},
	}, "nil": nil} {
		if got := TryFireBatchesWithRuntimeDeps(deps, state, fireAllBatchMS, false); got != 0 {
			t.Fatalf("%s runtime returned wait count %d, want 0", name, got)
		}
		if callbackCalls != 0 || state.PendingCount() != 1 {
			t.Fatalf("%s runtime fired the queue: callbacks=%d pending=%d", name, callbackCalls, state.PendingCount())
		}
	}
}

func TestBatchStateConcurrentAdd(t *testing.T) {
	deps := batchTestDeps()
	state := strat.NewBatchState()
	var fired atomic.Int64
	strategy := &strat.TradeStrat{Name: "concurrent", OnBatchJobs: func(jobs []*strat.StratJob) {
		fired.Add(int64(len(jobs)))
	}}
	const jobCount = 100
	var wg sync.WaitGroup
	for i := 0; i < jobCount; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			AddBatchJobWithRuntimeDeps(deps, state, "default", "1m", batchTestJob(strategy, fmt.Sprintf("PAIR-%d", index)), nil)
		}(i)
	}
	wg.Wait()
	TryFireBatchesWithRuntimeDeps(deps, state, fireAllBatchMS, true)
	if got := fired.Load(); got != jobCount {
		t.Fatalf("fired jobs = %d, want %d", got, jobCount)
	}
}

func TestBatchCallbackCanReenterSameState(t *testing.T) {
	deps := batchTestDeps()
	state := strat.NewBatchState()
	reentered := make(chan struct{})
	nextStrategy := &strat.TradeStrat{Name: "next", OnBatchJobs: func([]*strat.StratJob) {}}
	strategy := &strat.TradeStrat{Name: "reenter"}
	strategy.OnBatchJobs = func([]*strat.StratJob) {
		AddBatchJobWithRuntimeDeps(deps, state, "default", "1m", batchTestJob(nextStrategy, "ETH/USDT"), nil)
		close(reentered)
	}
	AddBatchJobWithRuntimeDeps(deps, state, "default", "1m", batchTestJob(strategy, "BTC/USDT"), nil)
	done := make(chan struct{})
	go func() {
		TryFireBatchesWithRuntimeDeps(deps, state, fireAllBatchMS, true)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("batch callback reentry deadlocked")
	}
	select {
	case <-reentered:
	default:
		t.Fatal("batch callback did not reenter")
	}
	if state.PendingCount() != 1 {
		t.Fatalf("pending batches = %d, want 1 reentered batch", state.PendingCount())
	}
}

// A batch task cannot be scheduled without a runtime clock: there is no
// process-wide clock or batch queue to fall back to.
func TestBatchAdmissionRequiresRuntimeClock(t *testing.T) {
	state := strat.NewBatchState()
	strategy := &strat.TradeStrat{Name: "no-runtime", OnBatchJobs: func([]*strat.StratJob) {}}
	AddBatchJobWithRuntimeDeps(nil, state, "default", "1m", batchTestJob(strategy, "BTC/USDT"), nil)
	AddBatchJobWithRuntimeDeps(&RuntimeDeps{
		Env: &rtenv.Env{},
	}, state, "default", "1m", batchTestJob(strategy, "BTC/USDT"), nil)
	if state.PendingCount() != 0 {
		t.Fatalf("clock-less admission queued a task: pending=%d", state.PendingCount())
	}
}
