package runner

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/stats"
)

type paperMarket struct {
	mu     sync.Mutex
	quotes map[string]ledger.VisibleQuote
}

func (m *paperMarket) quote(_ context.Context, id string, _ int64) (ledger.VisibleQuote, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	q, ok := m.quotes[id]
	if !ok {
		return q, errors.New("runner: shared paper quote unavailable")
	}
	return q, nil
}
func (m *paperMarket) observe(id string, q ledger.VisibleQuote) {
	m.mu.Lock()
	defer m.mu.Unlock()
	old, ok := m.quotes[id]
	if !ok || old.AtMS <= q.AtMS {
		m.quotes[id] = q
	}
}

// NewPaperSinks creates one account owner/venue per account within this run,
// allocates each strategy's budget and retains any unallocated account cash.
func NewPaperSinks(ctx context.Context, configs []Config) ([]Sink, func() error, error) {
	return NewPaperSinksWithAccounts(ctx, configs, nil)
}

func NewPaperSinksWithAccounts(ctx context.Context, configs []Config, factory PaperAccountFactory) ([]Sink, func() error, error) {
	sinks := make([]Sink, len(configs))
	groups := map[string][]int{}
	fillModels := map[string]venue.PaperFillModel{}
	for i, c := range configs {
		model := c.Execution.PaperFillModel
		if err := model.Validate(); err != nil {
			return nil, nil, fmt.Errorf("runner: shared paper account %s strategy %s: %w", c.AccountID, c.StrategyID, err)
		}
		if model == "" {
			model = venue.PaperMidpoint
		}
		if prior, ok := fillModels[c.AccountID]; ok && prior != model {
			return nil, nil, fmt.Errorf("runner: incompatible shared paper account %s fill models: %s and %s", c.AccountID, prior, model)
		}
		fillModels[c.AccountID] = model
		groups[c.AccountID] = append(groups[c.AccountID], i)
	}
	var cleanups []func() error
	cleanup := func() error {
		var errs []error
		for i := len(cleanups) - 1; i >= 0; i-- {
			errs = append(errs, cleanups[i]())
		}
		return errors.Join(errs...)
	}
	for _, indexes := range groups {
		first := configs[indexes[0]]
		total := dnum.Zero
		ids := map[string]bool{}
		for _, i := range indexes {
			c := configs[i]
			if c.InitialNAV <= 0 || !stats.IsFinite(c.InitialNAV) || !stats.IsFinite(c.AccountInitialNAV) {
				return nil, nil, errors.Join(errors.New("runner: invalid shared paper capital"), cleanup())
			}
			e, base := c.Execution, first.Execution
			if ids[c.StrategyID] {
				return nil, nil, errors.Join(fmt.Errorf("runner: duplicate simulated strategy %s", c.StrategyID), cleanup())
			}
			ids[c.StrategyID] = true
			if c.Manifest.Currency != first.Manifest.Currency || c.Manifest.Costs != first.Manifest.Costs || !e.MarginRate.Equal(base.MarginRate) || !e.MaxAccountMargin.Equal(base.MaxAccountMargin) || !e.MaxVirtualGross.Equal(base.MaxVirtualGross) || e.StorePath != base.StorePath || e.SenderLeaseDir != base.SenderLeaseDir || e.HistoryPath != base.HistoryPath {
				return nil, nil, errors.Join(errors.New("runner: incompatible shared paper account policy"), cleanup())
			}
			total = total.Add(dnum.NewFromFloat(c.InitialNAV))
		}
		capital := first.AccountInitialNAV
		if capital == 0 {
			capital = total.InexactFloat64()
		}
		for _, i := range indexes {
			if configs[i].AccountInitialNAV != 0 && configs[i].AccountInitialNAV != capital {
				return nil, nil, errors.Join(errors.New("runner: conflicting shared account initial capital"), cleanup())
			}
		}
		if dnum.NewFromFloat(capital).LessThan(total) {
			return nil, nil, errors.Join(errors.New("runner: strategy allocations exceed account capital"), cleanup())
		}
		first.AccountInitialNAV = capital
		sink, close, err := NewPaperSinkWithAccount(ctx, first, factory)
		if err != nil {
			return nil, nil, errors.Join(err, cleanup())
		}
		cleanups = append(cleanups, close)
		market := &paperMarket{quotes: map[string]ledger.VisibleQuote{}}
		sink.paperMarket = market
		sinks[indexes[0]] = sink
		for _, i := range indexes[1:] {
			c := configs[i]
			e := c.Execution
			borrow := sink.Account.Service().Borrow()
			cleanups = append(cleanups, func() error { borrow.Release(); return nil })
			nav := dnum.NewFromFloat(c.InitialNAV)
			if err = borrow.CashEvent(ledger.CashEvent{ID: "paper-strategy-allocation:" + c.StrategyID, Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: nav.Neg()}, {Strategy: ledger.StrategyID(c.StrategyID), Amount: nav}}}); err != nil {
				return nil, nil, errors.Join(err, cleanup())
			}
			other := &AccountSink{Account: borrow, AccountID: c.AccountID, StrategyID: c.StrategyID, Currency: c.Manifest.Currency, Instruments: e.Instruments, Paper: sink.Paper, paperMarket: market, QuoteTTLMS: c.DecisionInterval + c.ExpiryMS, Risk: ledger.PortfolioRisk{MarginRate: e.MarginRate, MaxAccountMargin: e.MaxAccountMargin, MaxVirtualGross: e.MaxVirtualGross, StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{ledger.StrategyID(c.StrategyID): e.StrategyGrossLimit}}}
			if err = other.RegisterExecution(); err != nil {
				return nil, nil, errors.Join(err, cleanup())
			}
			sinks[i] = other
		}
	}
	return sinks, cleanup, nil
}
