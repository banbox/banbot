package entry

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/rtenv"
	runtimepkg "github.com/banbox/banbot/runtime"
)

// A panic in a goroutine of a live run cancels the run and joins into its result: the orderly shutdown returns the
// error, which the command maps to a non-zero exit (runExplicitTradeSpecContext wraps it in a run-time error).
func TestLiveRunFaultCancelsRunAndSurfacesPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, joinFault := bindRunFault(ctx, cancel)
	if got := joinFault(nil); got != nil {
		t.Fatalf("healthy run joined %v", got)
	}
	goroutine.Go(ctx, "feed.worker", func() { panic("feed died") })
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("panic did not cancel the run")
	}
	runErr := errors.New("context canceled")
	got := joinFault(runErr)
	if !goroutine.IsPanic(got) || !errors.Is(got, runErr) {
		t.Fatalf("result = %v", got)
	}
}

// A runtime whose goroutine panicked reports the panic, not a bare cancellation, when its robot loop ends.
func TestRobotRuntimeErrorReportsGoroutinePanic(t *testing.T) {
	state := core.NewStateWith(core.WithMode(core.ModeLive))
	rt := &runtimepkg.Runtime{Env: &rtenv.Env{Core: state}}
	goroutine.Go(state.Context(), "runtime.worker", func() { panic("hook died") })
	<-state.Done()
	err := hubRobotRuntimeError(rt, "acct")
	if !goroutine.IsPanic(err) {
		t.Fatalf("robot runtime error = %v, want the goroutine panic", err)
	}
}

type panicLiveEngine struct{ LiveEngine }

func (panicLiveEngine) Live(context.Context, *LiveEnv, string) error { panic("strategy died") }

// A panic on the robot goroutine itself (a strategy callback) ends the live run with the panic: the run must not
// wait forever for that robot's result.
func TestLiveStartReturnsWhenRobotPanics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, joinFault := bindRunFault(ctx, cancel)
	env := &LiveEnv{Hub: true, Session: &explicitEntrySession{}, Plan: EnginePlan{Accounts: []string{"a"}}}
	done := make(chan error, 1)
	go func() { done <- joinFault(env.start(ctx, cancel, panicLiveEngine{})) }()
	select {
	case err := <-done:
		if !goroutine.IsPanic(err) {
			t.Fatalf("run result = %v, want the robot panic", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not end after the robot panicked")
	}
}
