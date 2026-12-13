package hub

import (
	"context"
	"errors"
	"math"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// DefaultLimitPrice runs liquidity-based pricing in the execution owner, never
// in the robot. Paper venues have no depth/volume transport and use their mark.
func (h *Hub) DefaultLimitPrice(ctx context.Context, key ledger.AccountKey, instrument string, side ledger.OrderSide, seconds int) (float64, error) {
	if !ledger.CanonicalID(instrument) || (side != ledger.Buy && side != ledger.Sell) || seconds < 0 {
		return 0, errors.New("execution: invalid hub limit-price request")
	}
	var price float64
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		return account.WithState(func(s *accountpkg.SharedAccount) error {
			if provider, ok := s.Opts.Adapter.(interface {
				DefaultLimitPrice(context.Context, string, ledger.OrderSide, int) (float64, error)
			}); ok {
				var err error
				price, err = s.ReadLimitPrice(ctx, provider.DefaultLimitPrice, instrument, side, seconds)
				return err
			}
			if _, paper := accountpkg.AsSimulated(s.Opts.Adapter); !paper {
				return errors.New("execution: owner limit-price provider unavailable")
			}
			now := time.Now().UnixMilli()
			quote, err := s.ReadQuote(ctx, instrument, now)
			if err != nil {
				return err
			}
			if _, _, err := accountpkg.PendingQuote(map[string]ledger.VisibleQuote{instrument: quote}, instrument, now); err != nil {
				return err
			}
			value := quote.Bid
			if side == ledger.Buy {
				value = quote.Ask
			}
			price, _ = value.Float64()
			return nil
		})
	})
	if err == nil && (price <= 0 || math.IsNaN(price) || math.IsInf(price, 0)) {
		err = errors.New("execution: owner returned invalid limit price")
	}
	if err != nil {
		return 0, err
	}
	return price, nil
}

func (h *Hub) AccountRisk(ctx context.Context, key ledger.AccountKey) (ledger.PortfolioRisk, error) {
	var risk ledger.PortfolioRisk
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		var err error
		risk, err = account.AccountRisk(ctx, time.Now().UnixMilli())
		return err
	})
	return risk, err
}

func (h *Hub) StrategyTotals(ctx context.Context, key ledger.AccountKey, strategy ledger.StrategyID) (store.StrategyTotals, error) {
	var totals store.StrategyTotals
	if !ledger.CanonicalID(string(strategy)) {
		return totals, errors.New("execution: invalid hub strategy identity")
	}
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		var err error
		totals, err = account.StrategyTotals(ctx, strategy)
		return err
	})
	return totals, err
}

func (h *Hub) VisibleQuote(ctx context.Context, key ledger.AccountKey, instrument string) (ledger.VisibleQuote, error) {
	var quote ledger.VisibleQuote
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		var err error
		quote, err = account.VisibleQuote(ctx, instrument, time.Now().UnixMilli())
		return err
	})
	return quote, err
}

func (h *Hub) InstrumentSettled(ctx context.Context, key ledger.AccountKey, instrument ledger.Instrument, option bool) (bool, error) {
	if err := instrument.Validate(); err != nil {
		return false, err
	}
	var settled bool
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		var err error
		if option {
			settled, err = account.OptionSettled(ctx, instrument)
		} else {
			settled, err = account.TerminalSettled(ctx, instrument)
		}
		return err
	})
	return settled, err
}

// HubWriterLease is read-only evidence for a fresh session's explicit CAS claim.
type HubWriterLease = accountpkg.HubWriterLease

func (h *Hub) WriterLease(ctx context.Context, key ledger.AccountKey, strategy ledger.StrategyID) (HubWriterLease, error) {
	var result HubWriterLease
	err := h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		return account.WithState(func(s *accountpkg.SharedAccount) error {
			if !ledger.CanonicalID(string(strategy)) {
				return errors.New("execution: invalid strategy identity")
			}
			state, err := s.AccountStore.StrategyWriter(ctx, strategy)
			result = HubWriterLease{Epoch: state.Epoch, Sequence: state.Sequence, Revision: state.Revision}
			return err
		})
	})
	return result, err
}
