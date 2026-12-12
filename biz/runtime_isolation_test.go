package biz

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
)

// blShiftBars returns bars moved by offsetMS: the same workload on another clock.
func blShiftBars(bars []blBar, offsetMS int64) []blBar {
	out := make([]blBar, len(bars))
	copy(out, bars)
	for i := range out {
		out[i].ms += offsetMS
	}
	return out
}

// TestBacktestRuntimesAreIsolated runs backtests with different markets, wallets, margin modes, clocks and data
// directories concurrently in one process (run with -race) next to a live-mode instance, and requires each to
// produce exactly what it produces alone. There is no process-wide mode flag or clock left to leak between them, and the process-default storage
// configuration must stay untouched.
func TestBacktestRuntimesAreIsolated(t *testing.T) {
	type job struct {
		name string
		v    blVariant
		syms []string
		bars []blBar
	}
	var jobs []job
	for _, v := range blVariants {
		syms := blSymbols
		if v.symbols != nil {
			syms = v.symbols
		}
		jobs = append(jobs, job{name: v.name, v: v, syms: syms, bars: blGenBarsFor(syms)})
	}
	small := blVariant{name: "linear_isolated_small", margin: "isolated", wallet: map[string]float64{"USDT": 600}}
	jobs = append(jobs, job{name: small.name, v: small, syms: blSymbols, bars: blGenBarsFor(blSymbols)})
	shifted := blVariant{name: "linear_shifted_clock"}
	jobs = append(jobs, job{name: shifted.name, v: shifted, syms: blSymbols,
		bars: blShiftBars(blGenBarsFor(blSymbols), 400*24*3600*1000)})

	render := func(r blResult) string {
		return fmt.Sprintf("%d\n%s\n%s", strings.Count(r.orders, "\n"), r.equity, r.orders)
	}
	alone := make(map[string]string, len(jobs))
	for _, j := range jobs {
		alone[j.name] = render(blRunWith(t, j.v, j.syms, j.bars, true))
		if strings.Count(alone[j.name], "\n") < 100 {
			t.Fatalf("%s: workload produced too little to prove anything", j.name)
		}
	}

	defaultCfgBefore := *orm.DefaultConfig()

	t.Run("concurrent", func(t *testing.T) {
		// A live-mode instance reading its own wall clock while the backtests replay.
		live, err := core.NewState(nil)
		if err != nil {
			t.Fatal(err)
		}
		defer live.Close()
		live.SetRunMode(core.RunModeLive)
		liveClock := btime.NewClockState(false, nil)
		stop := make(chan struct{})
		var liveDone sync.WaitGroup
		liveDone.Add(1)
		go func() {
			defer liveDone.Done()
			var last int64
			for {
				select {
				case <-stop:
					return
				default:
				}
				now := liveClock.TimeMS()
				if now < last || now < time.Now().UnixMilli()-60_000 {
					t.Errorf("live clock disturbed: %d", now)
					return
				}
				last = now
				time.Sleep(time.Millisecond)
			}
		}()
		defer func() { close(stop); liveDone.Wait() }()

		t.Run("group", func(t *testing.T) {
			// two copies of every job run at once: equal configs on separate runtimes must also not interact
			for round := 0; round < 2; round++ {
				for _, j := range jobs {
					j, round := j, round
					t.Run(fmt.Sprintf("%s/%d", j.name, round), func(t *testing.T) {
						t.Parallel()
						if got := render(blRunWith(t, j.v, j.syms, j.bars, true)); got != alone[j.name] {
							t.Fatalf("%s differs from its solo run (len %d vs %d)", j.name, len(got), len(alone[j.name]))
						}
					})
				}
			}
		})
		if !live.LiveMode || live.BackTestMode {
			t.Fatalf("live instance mode changed: live=%v backtest=%v", live.LiveMode, live.BackTestMode)
		}
	})

	if !reflect.DeepEqual(defaultCfgBefore, *orm.DefaultConfig()) {
		t.Fatal("a runtime changed the process-default storage configuration")
	}
}
