package biz

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
)

type SharedStrategyBinding struct {
	ID               execution.StrategyID
	StakeNAVFraction dnum.Dec
	MaxNotional      dnum.Dec
}

// SharedOrderBridgeConfig fixes strategy attribution and instrument units.
// Quote must return an actually visible bid/ask, not an OHLC future range.
type SharedOrderBridgeConfig struct {
	OrderPolicy       execution.OrderPolicy
	DefaultLimitPrice func(context.Context, string, execution.OrderSide, int) (float64, error)
	Version           string
	Instruments       map[string]execution.Instrument
	Strategies        map[string]SharedStrategyBinding
	Risk              execution.PortfolioRisk
	Quote             func(string, int64) (execution.VisibleQuote, error)
	QuoteContext      func(context.Context, string, int64) (execution.VisibleQuote, error)
	IntentTTLMS       int64
}

func (c *SharedOrderBridgeConfig) Validate() error {
	if c == nil || c.Version == "" || len(c.Instruments) == 0 || len(c.Strategies) == 0 || c.Quote == nil && c.QuoteContext == nil || c.IntentTTLMS <= 0 {
		return errors.New("biz: incomplete shared legacy bridge declaration")
	}
	if err := c.OrderPolicy.Validate(); err != nil {
		return err
	}
	seen := map[execution.StrategyID]bool{}
	for name, b := range c.Strategies {
		if name == "" || b.ID == "" || seen[b.ID] || !b.MaxNotional.IsPositive() || b.StakeNAVFraction.IsNegative() || b.StakeNAVFraction.GreaterThan(dnum.NewFromInt(1)) {
			return errors.New("biz: invalid shared strategy attribution/budget")
		}
		seen[b.ID] = true
		if cap, ok := c.Risk.StrategyGrossLimits[b.ID]; !ok || !cap.IsPositive() {
			return errors.New("biz: shared legacy strategy risk policy missing")
		}
	}
	seenInstruments := map[string]bool{}
	for symbol, i := range c.Instruments {
		if symbol == "" {
			return errors.New("biz: empty shared instrument symbol")
		}
		if err := i.Validate(); err != nil {
			return err
		}
		if seenInstruments[i.ID] {
			return errors.New("biz: duplicate shared instrument identity")
		}
		seenInstruments[i.ID] = true
	}
	return nil
}
