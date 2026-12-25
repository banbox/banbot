package orders

import (
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
)

// DefaultUnknownDeadline is how long an order may stay unknown before the strategy hears a typed failure.
const DefaultUnknownDeadline = 15 * time.Minute

// EntryGateOf is the startup state of the account entry gate the configuration declares (nil: keep the stored one).
func EntryGateOf(cfg *config.Config) *bool {
	if cfg == nil || cfg.EntryGate == nil {
		return nil
	}
	return cfg.EntryGate.AllowOpen
}

// SubmitGuardOf converts the order_guard config into the submit policy of an execution account.
func SubmitGuardOf(cfg *config.Config) account.SubmitGuardConfig {
	if cfg == nil || cfg.OrderGuard == nil {
		return account.SubmitGuardConfig{}
	}
	g := cfg.OrderGuard
	return account.SubmitGuardConfig{
		MaxOrders: g.MaxOrders, Window: time.Duration(g.WindowSecs) * time.Second, ThrottleAttempts: g.ThrottleAttempts,
		ThrottleBase: time.Duration(g.ThrottleBaseMS) * time.Millisecond, ThrottleCap: time.Duration(g.ThrottleCapMS) * time.Millisecond,
		ThrottleTotal:   time.Duration(g.ThrottleTotalMS) * time.Millisecond,
		ProtectionRetry: time.Duration(g.ProtectionRetrySecs) * time.Second, ProtectionAttempts: g.ProtectionAttempts,
	}
}

// LateFeeCapOf is order_guard.late_fee_cap of the config, 0 for the default.
func LateFeeCapOf(cfg *config.Config) float64 {
	if cfg == nil || cfg.OrderGuard == nil {
		return 0
	}
	return cfg.OrderGuard.LateFeeCap
}

// UnknownDeadlineOf is the unknown-outcome deadline of the config.
func UnknownDeadlineOf(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.OrderGuard != nil && cfg.OrderGuard.UnknownDeadlineSecs > 0 {
		return time.Duration(cfg.OrderGuard.UnknownDeadlineSecs) * time.Second
	}
	return DefaultUnknownDeadline
}
