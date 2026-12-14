package strat

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/strathooks"
	"sync"
	"sync/atomic"
	"testing"
)

// Re-registering a resolver or factory (every installScriptHost calls stratjs.Register, tests and embedding
// applications re-register per run) must replace the entry atomically: a concurrent lookup never sees the name
// missing, and two concurrent registrations never collide on a duplicate key.
func TestReRegisteringResolverAndFactoryIsAtomic(t *testing.T) {
	const prefix = "replace_atomic_test:"
	res := StrategyResolver{Resolve: func(Host, string) (FuncMakeStrat, bool) {
		return func(*config.RunPolicyConfig) *TradeStrat { return nil }, true
	}}
	fac := func(*config.RunPolicyConfig) *TradeStrat { return nil }
	RegisterStrategyResolver(strathooks.Mint(), prefix, res)
	ReplaceStrategy(strathooks.Mint(), "replace_atomic_test", fac)
	t.Cleanup(func() {
		_ = stratResolvers.Unregister(prefix)
		deleteStratFactory("replace_atomic_test")
	})
	var stop atomic.Bool
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				RegisterStrategyResolver(strathooks.Mint(), prefix, res)
				ReplaceStrategy(strathooks.Mint(), "replace_atomic_test", fac)
			}
		}()
	}
	var missing int
	for i := 0; i < 30000 && missing == 0; i++ {
		if _, ok := LookupFactory(nil, nil, prefix+"x"); !ok {
			missing++
		}
		if _, ok := GetStrategyFactory("replace_atomic_test"); !ok {
			missing++
		}
	}
	stop.Store(true)
	wg.Wait()
	if missing != 0 {
		t.Fatal("a registered resolver/factory vanished while it was re-registered")
	}
}
