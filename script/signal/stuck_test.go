package signal

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/script"
)

// A call that never returns (native code, a blocking provider) must not hold up removal, kill or shutdown, and must
// not act afterwards.
func TestStuckCallDoesNotBlockRemovalKillOrStop(t *testing.T) {
	release := make(chan struct{})
	started := make(chan struct{}, 8)
	stuck := callFn(func(context.Context, script.CallInput) (*script.Result, error) {
		started <- struct{}{}
		<-release
		return &script.Result{Intents: []script.Intent{{Action: script.ActionEnter, Symbol: "BTC/USDT", Side: "long"}}}, nil
	})
	defer close(release)
	clk := &clock{}
	clk.ms.Store(1_700_000_000_000)
	sink := &sinkRec{}
	host, err := OpenRuleHost("acc", t.TempDir(), Options{Clock: clk.now, TickInterval: -1, Intents: sink,
		Env: Env{DryRun: true}, StopWait: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	spec := sigSpec("stuck", "h1", stuck, func(s *Spec) {
		s.Act.TickMS, s.Act.TimeFrames = 1000, nil
		s.Act.Capabilities = []script.Capability{script.CapTrade}
		s.Act.Confirmed, s.Act.Carrier, s.Act.MaxCost = true, "c", 10
	})
	if err = host.runner.Apply(spec); err != nil {
		t.Fatal(err)
	}
	clk.ms.Add(2000)
	host.Tick()
	<-started

	within := func(what string, fn func()) {
		t.Helper()
		done := make(chan struct{})
		go func() { fn(); close(done) }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatalf("%s blocked on the stuck call", what)
		}
	}
	host.sync.Lock() // a sync in progress must not delay the kill switch
	within("kill", func() {
		if _, err := host.Kill("t"); err != nil {
			t.Error(err)
		}
	})
	host.sync.Unlock()
	within("remove", func() { host.runner.Remove("stuck") })
	within("stop", host.Stop)
	if n := sink.n(); n != 0 {
		t.Fatalf("an abandoned call submitted %d intents", n)
	}
}
