package opt

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/rtenv"
)

// A panic in a goroutine of a backtest runtime ends the run with an error instead of a result computed after the
// worker died.
func TestBacktestReturnsGoroutinePanic(t *testing.T) {
	state := core.NewStateWith(core.WithMode(core.ModeBacktest))
	lite := newBackTestLiteForTest(t, &biz.RuntimeDeps{Env: &rtenv.Env{Core: state}}, ModeTrial, nil, nil, nil)
	bt := &BackTest{BackTestLite: lite}
	if err := bt.goroutineFault(); err != nil {
		t.Fatalf("healthy run reports %v", err)
	}
	goroutine.Go(state.Context(), "bt.worker", func() { panic("feeder died") })
	select {
	case <-state.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("goroutine panic did not cancel the backtest runtime")
	}
	err := bt.resolveLoopErrorContext(context.Background(), nil)
	if err == nil || err.Code != core.ErrRunTime || !strings.Contains(err.Error(), "bt.worker") || !strings.Contains(err.Error(), "feeder died") {
		t.Fatalf("run error = %v", err)
	}
	if got := bt.goroutineFault(); got == nil {
		t.Fatal("final fault check misses the panic")
	}
}
