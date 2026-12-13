package core

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
)

func TestStateExitCallbacksAreScopedAndIdempotent(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)

	var calls atomic.Int32
	state.OnExit(func() { calls.Add(1) })
	state.Stop()
	state.Stop()
	state.OnExit(func() { calls.Add(1) })

	if got := calls.Load(); got != 2 {
		t.Fatalf("exit callbacks = %d, want 2", got)
	}
	if state.IsBotRunning() {
		t.Fatal("state remains running after Stop")
	}
}

func TestStateExitRunsLIFOAndSurvivesFailingHooks(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	state.OnExit(func() { order = append(order, "first") })
	state.OnExitCtx(func(context.Context) error { order = append(order, "err"); return errors.New("boom") })
	state.OnExit(func() { order = append(order, "panic"); panic("bad hook") })
	state.OnExit(func() { order = append(order, "last") })
	state.Close()
	state.Close()
	if want := []string{"last", "panic", "err", "first"}; !slices.Equal(order, want) {
		t.Fatalf("exit order = %v, want %v", order, want)
	}
}

func TestRuntimeFlagsUseTypedAccessorsConcurrently(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)

	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for n := 0; n < 1000; n++ {
				state.SetBotRunning((n+worker)%2 == 0)
				_ = state.IsBotRunning()
				state.SetCheckWallets((n+worker)%2 == 0)
				_ = state.ShouldCheckWallets()
			}
		}(worker)
	}
	wg.Wait()
}

func TestStateCallbacksCanReenterStopAndClose(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}

	var stopAllCalls atomic.Int32
	var exitCalls atomic.Int32
	state.SetStopAll(func() {
		stopAllCalls.Add(1)
		state.Stop()
		state.Close()
	})
	state.OnExit(func() {
		exitCalls.Add(1)
		state.Stop()
		state.Close()
	})

	done := make(chan struct{})
	go func() {
		state.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("State.Close deadlocked while callbacks reentered Stop/Close")
	}

	if got := stopAllCalls.Load(); got != 1 {
		t.Fatalf("StopAll calls = %d, want 1", got)
	}
	if got := exitCalls.Load(); got != 1 {
		t.Fatalf("OnExit calls = %d, want 1", got)
	}
}

func TestStateAdmissionIsIsolatedAcrossInstances(t *testing.T) {
	first, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewState(nil)
	if err != nil {
		first.Close()
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	t.Cleanup(second.Close)

	first.SetPairs([]int32{1}, []int32{2})
	second.SetPairs([]int32{3}, nil)
	first.SetAdmissionPair(4, true)
	first.SetAdmissionPair(1, false)

	if first.PairEnabled(1) || !first.PairEnabled(2) ||
		!first.PairEnabled(4) {
		t.Fatalf("first admission snapshot = %#v", first.admission.Load().enabled)
	}
	if !second.PairEnabled(3) || second.PairEnabled(4) {
		t.Fatalf("second admission snapshot = %#v", second.admission.Load().enabled)
	}
	if first.PairEnabled(1) || !first.PairEnabled(4) {
		t.Fatalf("admission update was not published: %#v", first.admission.Load().enabled)
	}
}

func TestStateAdmissionSnapshotIncludesDiscoveredPairs(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetPairs([]int32{5}, nil)

	active := map[int32]bool{
		5: true,
		6: true,
	}
	state.SetAdmissionSnapshot(active)
	active[6] = false

	if !state.PairEnabled(6) {
		t.Fatal("snapshot lost a newly discovered enabled pair")
	}
	if !slices.Contains(state.AdmissionPairs(), 6) {
		t.Fatalf("new pair was not retained in compatibility list: %v", state.AdmissionPairs())
	}
	if !state.PairEnabled(6) {
		t.Fatalf("admission snapshot does not contain discovered pair: %#v", state.admission.Load().enabled)
	}
}

func TestStateAdmissionConcurrentPairReservations(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)

	const workers = 8
	const pairsPerWorker = 32
	var wg sync.WaitGroup
	wg.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < pairsPerWorker; i++ {
				state.SetAdmissionPair(int32(1000+worker*pairsPerWorker+i), true)
			}
		}(worker)
	}
	wg.Wait()

	pairs := state.AdmissionPairs()
	seen := make(map[int32]bool, len(pairs))
	for _, pair := range pairs {
		if seen[pair] {
			t.Fatalf("duplicate pair in admission list: %d/%v", pair, pairs)
		}
		seen[pair] = true
		if !state.PairEnabled(pair) {
			t.Fatalf("reserved pair is not enabled: %d", pair)
		}
	}
	if len(pairs) != workers*pairsPerWorker {
		t.Fatalf("reserved pair count = %d, want %d", len(pairs), workers*pairsPerWorker)
	}
}

func TestStateAdmissionConcurrentSnapshotReads(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetPairs([]int32{5}, nil)

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(5)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetPairs([]int32{5, int32(100 + i%8)}, nil)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetAdmissionPair(int32(200+i%8), i%2 == 0)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetAdmissionSnapshot(map[int32]bool{
				5:                true,
				int32(200 + i%8): i%2 == 0,
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations*2; i++ {
			_ = state.PairEnabled(5)
			_ = state.PairEnabled(int32(200 + i%8))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			pairs := state.AdmissionPairs()
			if len(pairs) > 0 {
				_ = pairs[0]
			}
		}
	}()
	wg.Wait()

	state.SetPairs([]int32{7}, nil)
	if !state.PairEnabled(7) || state.PairEnabled(5) {
		t.Fatalf("final admission snapshot = %#v", state.admission.Load().enabled)
	}
}

func TestStateAdmissionOverridesAreSynchronized(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetPairs([]int32{8}, nil)

	const iterations = 1000
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetPairBanUntil(8, int64(i+1))
			_ = state.IsPairBanned(8, int64(i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetNoEnterUntil("account", int64(i+1))
			_, _ = state.NoEnterUntilFor("account")
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < iterations; i++ {
			state.SetPairs([]int32{8, int32(200 + i%8)}, nil)
			for _, pair := range state.BannedPairs() {
				if !state.PairEnabled(pair) {
					state.SetPairBanUntil(pair, 0)
				}
			}
		}
	}()
	wg.Wait()
}

func TestStateSerializesSimulationMatchPasses(t *testing.T) {
	state, err := NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)

	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	firstDone := make(chan int, 1)
	go func() {
		state.BeginSimOrderMatch()
		close(firstStarted)
		state.AddSimOrder()
		<-firstRelease
		firstDone <- state.EndSimOrderMatch()
	}()
	<-firstStarted

	secondStarted := make(chan struct{})
	secondDone := make(chan int, 1)
	go func() {
		state.BeginSimOrderMatch()
		close(secondStarted)
		state.AddSimOrder()
		state.AddSimOrder()
		secondDone <- state.EndSimOrderMatch()
	}()
	select {
	case <-secondStarted:
		t.Fatal("second simulation pass interleaved with the first")
	case <-time.After(20 * time.Millisecond):
	}
	close(firstRelease)
	if got := <-firstDone; got != 1 {
		t.Fatalf("first simulation count = %d, want 1", got)
	}
	select {
	case got := <-secondDone:
		if got != 2 {
			t.Fatalf("second simulation count = %d, want 2", got)
		}
	case <-time.After(time.Second):
		t.Fatal("second simulation pass did not run")
	}
}

func TestStateModeAndEnvFlagsAreDerived(t *testing.T) {
	cases := []struct {
		name                 string
		mode                 Mode
		env                  EnvKind
		live, backtest, real bool
	}{
		{"default", ModeOther, EnvDryRun, false, false, false},
		{"live dry_run", ModeLive, EnvDryRun, true, false, false},
		{"live test", ModeLive, EnvTest, true, false, true},
		{"live prod", ModeLive, EnvProd, true, false, true},
		{"backtest prod", ModeBacktest, EnvProd, false, true, false},
		{"data prod", ModeData, EnvProd, false, false, false},
	}
	for _, c := range cases {
		state := NewStateWith(WithMode(c.mode), WithEnv(c.env))
		t.Cleanup(state.Close)
		if state.IsLive() != c.live || state.IsBacktest() != c.backtest || state.IsReal() != c.real {
			t.Errorf("%s: live=%v backtest=%v real=%v, want %v/%v/%v", c.name,
				state.IsLive(), state.IsBacktest(), state.IsReal(), c.live, c.backtest, c.real)
		}
		if state.Mode() != c.mode || state.EnvKind() != c.env {
			t.Errorf("%s: mode/env = %v/%v", c.name, state.Mode(), state.EnvKind())
		}
	}
	var nilState *State
	if nilState.IsLive() || nilState.IsBacktest() || nilState.IsReal() || nilState.Mode() != ModeOther {
		t.Fatal("a nil State must report the neutral mode")
	}
}

func TestModeAndEnvRoundTripWireNames(t *testing.T) {
	for _, name := range []string{RunModeLive, RunModeBackTest, RunModeData, RunModeOther} {
		if got := ParseMode(name).String(); got != name {
			t.Errorf("mode %q round-trips to %q", name, got)
		}
	}
	for _, name := range []string{RunEnvProd, RunEnvTest, RunEnvDryRun} {
		if got := ParseEnv(name).String(); got != name {
			t.Errorf("env %q round-trips to %q", name, got)
		}
	}
	if ParseMode("") != ModeOther || ParseEnv("") != EnvDryRun || ParseMode("x") != ModeOther {
		t.Fatal("unknown names must map to the neutral values")
	}
}

func TestGoroutinePanicFailsTheRuntimeState(t *testing.T) {
	state := NewStateWith(WithMode(ModeLive))
	if state.Fault() != nil {
		t.Fatal("fresh state has a fault")
	}
	goroutine.Go(state.Context(), "core.test", func() { panic("worker died") })
	select {
	case <-state.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("a goroutine panic did not cancel the runtime context")
	}
	fault := state.Fault()
	if !goroutine.IsPanic(fault) || !strings.Contains(fault.Error(), "core.test") {
		t.Fatalf("Fault = %v", fault)
	}
	other := errors.New("later")
	state.Fail(other)
	if state.Fault() != fault {
		t.Fatal("the first fault must win")
	}
	var nilState *State
	nilState.Fail(other)
	if nilState.Fault() != nil {
		t.Fatal("nil state reports a fault")
	}
}
