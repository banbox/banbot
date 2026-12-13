package orders

import (
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution"
)

// DefaultUnknownDeadline is how long an order may stay unknown before the strategy hears a typed failure.
const DefaultUnknownDeadline = 15 * time.Minute

// SubmitGuardOf converts the order_guard config into the submit policy of an execution account.
func SubmitGuardOf(cfg *config.Config) execution.SubmitGuardConfig {
	if cfg == nil || cfg.OrderGuard == nil {
		return execution.SubmitGuardConfig{}
	}
	g := cfg.OrderGuard
	return execution.SubmitGuardConfig{
		MaxOrders: g.MaxOrders, Window: time.Duration(g.WindowSecs) * time.Second, ThrottleAttempts: g.ThrottleAttempts,
		ThrottleBase: time.Duration(g.ThrottleBaseMS) * time.Millisecond, ThrottleCap: time.Duration(g.ThrottleCapMS) * time.Millisecond,
		ThrottleTotal:   time.Duration(g.ThrottleTotalMS) * time.Millisecond,
		ProtectionRetry: time.Duration(g.ProtectionRetrySecs) * time.Second, ProtectionAttempts: g.ProtectionAttempts,
	}
}

// UnknownDeadlineOf is the unknown-outcome deadline of the config.
func UnknownDeadlineOf(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.OrderGuard != nil && cfg.OrderGuard.UnknownDeadlineSecs > 0 {
		return time.Duration(cfg.OrderGuard.UnknownDeadlineSecs) * time.Second
	}
	return DefaultUnknownDeadline
}
