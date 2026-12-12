package opt

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

const parallelTestStrategy = "opt_parallel_test"

func init() {
	strat.RegisterStrategy(parallelTestStrategy, func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		pol.Def("fast", 10, core.PUniform(1, 100))
		pol.Def("slow", 0.5, core.PUniform(0, 1))
		return &strat.TradeStrat{}
	})
}

// stubEval scores a trial by its parameters only, so a run does not depend on scheduling; it records how many
// trials ran at the same time.
type stubEval struct {
	running, peak atomic.Int32
	delay         func(fast float64) time.Duration
	failAt        func(fast float64) bool
	calls         atomic.Int32
}

func (s *stubEval) eval(_ *config.Snapshot, policies []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error) {
	s.calls.Add(1)
	n := s.running.Add(1)
	defer s.running.Add(-1)
	for {
		peak := s.peak.Load()
		if n <= peak || s.peak.CompareAndSwap(peak, n) {
			break
		}
	}
	fast := policies[0].Params["fast"]
	if s.delay != nil {
		time.Sleep(s.delay(fast))
	}
	if s.failAt != nil && s.failAt(fast) {
		return nil, 0, errs.NewMsg(core.ErrRunTime, "trial failed at %v", fast)
	}
	result := NewBTResult()
	result.TotProfitPct = 100 - math.Abs(fast-30)
	result.OrderNum = int(fast)
	return &BackTest{BackTestLite: &BackTestLite{BTResult: result}}, -result.Score(), nil
}

func runParallelStub(t *testing.T, parallel int, sampler string, rounds int, stub *stubEval) (string, []WorkbenchTrial, *errs.Error) {
	t.Helper()
	dir := t.TempDir()
	log, err := createOptLog(filepath.Join(dir, "opt.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	snapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 10, EndMS: 20}})
	args := &config.CmdArgs{Sampler: sampler, Picker: "score", OptRounds: rounds}
	run := newOptRun(args, optSettings{seed: 5}, snapshot, NewTrialRunner(nil, parallel))
	run.eval = stub.eval
	_, runErr := run.optForPol(&config.RunPolicyConfig{Name: parallelTestStrategy}, snapshot, log)
	rows, readErr := readTrialRows(log.Name())
	if readErr != nil && runErr == nil {
		t.Fatal(readErr)
	}
	text, _ := os.ReadFile(log.Name())
	return string(text), rows, runErr
}

// Every trial is stored in the order it was asked, whatever order the evaluations finish in, and a run with
// parallel trials produces the same per-trial results as one without.
func TestParallelTrialsMatchSequentialTrials(t *testing.T) {
	slowFirst := func(fast float64) time.Duration { return time.Duration(100-int(fast)) * 100 * time.Microsecond }
	_, seq, err := runParallelStub(t, 1, "random", 24, &stubEval{})
	if err != nil {
		t.Fatal(err)
	}
	stub := &stubEval{delay: slowFirst}
	_, par, err := runParallelStub(t, 6, "random", 24, stub)
	if err != nil {
		t.Fatal(err)
	}
	if len(seq) != 24 || len(par) != 24 {
		t.Fatalf("trial rows: sequential %d, parallel %d, want 24", len(seq), len(par))
	}
	for i := range seq {
		if !reflect.DeepEqual(seq[i].Params, par[i].Params) || seq[i].Score == nil || par[i].Score == nil || *seq[i].Score != *par[i].Score {
			t.Fatalf("trial %d differs: sequential %+v, parallel %+v", i, seq[i], par[i])
		}
	}
	if peak := stub.peak.Load(); peak < 2 || peak > 6 {
		t.Fatalf("peak concurrent trials = %d, want between 2 and the 6 slots", peak)
	}
}

// the trials of a group never exceed the run's slots, however many groups share them
func TestTrialSlotsBoundConcurrentTrialsAcrossGroups(t *testing.T) {
	stub := &stubEval{delay: func(float64) time.Duration { return 2 * time.Millisecond }}
	snapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 10, EndMS: 20}})
	args := &config.CmdArgs{Sampler: "random", Picker: "score", OptRounds: 16}
	run := newOptRun(args, optSettings{seed: 1}, snapshot, NewTrialRunner(nil, 3))
	run.eval = stub.eval
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			log, err := createOptLog(filepath.Join(t.TempDir(), "opt.log"))
			if err != nil {
				t.Error(err)
				return
			}
			defer log.Close()
			if _, runErr := run.optForPol(&config.RunPolicyConfig{Name: parallelTestStrategy}, snapshot, log); runErr != nil {
				t.Error(runErr)
			}
		}()
	}
	wg.Wait()
	if peak := stub.peak.Load(); peak > 3 {
		t.Fatalf("peak concurrent trials = %d, want at most the 3 slots", peak)
	}
	if calls := stub.calls.Load(); calls != 4*16 {
		t.Fatalf("trial evaluations = %d, want %d", calls, 4*16)
	}
}

// a failing trial is recorded and fails the run; trials told before it are kept
func TestParallelTrialFailureIsRecordedAndStopsTheRun(t *testing.T) {
	stub := &stubEval{failAt: func(fast float64) bool { return fast > 50 }}
	_, rows, err := runParallelStub(t, 4, "random", 40, stub)
	if err == nil || !strings.Contains(err.Short(), "trial failed") {
		t.Fatalf("run error = %v, want the trial failure", err)
	}
	if len(rows) == 0 || rows[len(rows)-1].Status != "failed" {
		t.Fatalf("the failed trial must be the last recorded row: %+v", rows)
	}
	for _, row := range rows[:len(rows)-1] {
		if row.Status == "failed" {
			t.Fatalf("rows after the first failure were recorded: %+v", rows)
		}
	}
}

// a panic in a trial becomes that trial's error instead of killing the process
func TestTrialPanicBecomesError(t *testing.T) {
	snapshot := config.NewSnapshot(&config.Config{TimeRange: &config.TimeTuple{StartMS: 10, EndMS: 20}})
	log, err := createOptLog(filepath.Join(t.TempDir(), "opt.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	run := newOptRun(&config.CmdArgs{Sampler: "random", Picker: "score", OptRounds: 4}, optSettings{}, snapshot, NewTrialRunner(nil, 2))
	run.eval = func(*config.Snapshot, []*config.RunPolicyConfig) (*BackTest, float64, *errs.Error) { panic("boom") }
	_, runErr := run.optForPol(&config.RunPolicyConfig{Name: parallelTestStrategy}, snapshot, log)
	if runErr == nil || !strings.Contains(runErr.Short(), "panicked") {
		t.Fatalf("panic error = %v", runErr)
	}
}

func TestOptRunRejectsUnknownSampler(t *testing.T) {
	_, _, err := runParallelStub(t, 1, "nope", 3, &stubEval{})
	if err == nil || !strings.Contains(err.Short(), "invalid sampler") {
		t.Fatalf("unknown sampler error = %v", err)
	}
}
