package control

import (
	"context"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/script/signal"
)

// RuleController is the rule host of one runtime's account: what a managing site syncs, reads and stops.
type RuleController interface {
	// Account is the account the rules run on.
	Account() string
	Sync(set signal.DesiredSet) (signal.RulesState, error)
	State() signal.RulesState
	Events(after int64, limit int) (signal.EventsPage, error)
	Replay(ctx context.Context, req signal.ReplayRequest) (*signal.ReplayResult, error)
	Kill(by string) (signal.RulesState, error)
}

// RuleBinding holds the runtime's rule host.
type RuleBinding struct {
	mu sync.Mutex
	c  RuleController
}

// BindRuleController attaches c to the runtime owning trading and returns the function that detaches it.
func BindRuleController(trading *biz.TradingState, c RuleController) (unbind func()) {
	if trading == nil {
		return func() {}
	}
	b := biz.SlotOf[RuleBinding](trading).Ensure()
	b.mu.Lock()
	b.c = c
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		if b.c == c {
			b.c = nil
		}
		b.mu.Unlock()
	}
}

// RuleControllerOf is the rule host of the runtime, nil when it runs no scripts.
func RuleControllerOf(trading *biz.TradingState) RuleController {
	if trading == nil {
		return nil
	}
	b := biz.SlotOf[RuleBinding](trading).Ensure()
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.c
}
