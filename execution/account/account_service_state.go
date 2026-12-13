package account

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// WithState is the serialized extension boundary for strategy checkpoint and
// projection adapters. Callers must not reenter the borrow from its callback.
// Networking remains behind OwnerExecutor and its durable-attempt gate.
func (b *SharedAccountBorrow) WithState(call func(*SharedAccount) error) error { return b.Use(call) }

func (b *SharedAccountBorrow) Context() context.Context                        { return b.Ctx }

func (b *SharedAccountBorrow) AccountKey() ledger.AccountKey                          { return b.service.Owner.Token().Key }

func (s *SharedAccount) Store() *store.Store                                         { return s.AccountStore }

func (s *SharedAccount) AccountKey() ledger.AccountKey                                { return s.Owner.Token().Key }

func (s *SharedAccount) Reconciled() bool                                      { return s.Ready }

func (s *SharedAccount) SendTime(now int64) int64                              { return s.sendTime(now) }

func (s *SharedAccount) ExecutorFor(ctx context.Context) *OwnerExecutor        { return s.executorFor(ctx) }

func (s *SharedAccount) PrepareWithCheckpoint(request ledger.CombinedRebalance, ctx context.Context, checkpoint *store.StrategyCheckpoint) (PreparedRebalance, error) {
	return s.prepareRebalance(request, ctx, checkpoint)
}

func (s *SharedAccount) SendPrepared(prepared PreparedRebalance, now int64, ctx context.Context) error {
	return s.sendPreparedRebalance(prepared, now, ctx)
}

func (s *SharedAccount) ReadQuote(callerCtx context.Context, id string, now int64) (ledger.VisibleQuote, error) {
	var quote ledger.VisibleQuote
	err := s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
		ctx, cancel := JoinedOperationContext(ctx, callerCtx)
		defer cancel()
		market, ok := s.Markets[id]
		if !ok {
			return errors.New("execution: account quote provider missing")
		}
		var err error
		quote, err = market.Quote(ctx, id, now)
		return err
	})
	return quote, err
}


// ReadLimitPrice keeps read-only liquidity transport under the same owner
// admission and bounded context as quote collection.
func (s *SharedAccount) ReadLimitPrice(callerCtx context.Context, provider func(context.Context, string, ledger.OrderSide, int) (float64, error), id string, side ledger.OrderSide, seconds int) (float64, error) {
	var price float64
	if provider == nil {
		return 0, errors.New("execution: limit-price provider unavailable")
	}
	err := s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
		ctx, cancel := JoinedOperationContext(ctx, callerCtx)
		defer cancel()
		var err error
		price, err = provider(ctx, id, side, seconds)
		return err
	})
	return price, err
}


// AdvancePaperQuote settles resting maker orders before processing this quote's
// strategy decisions. Recovery also picks up a prior simulated fill whose local
// persistence was interrupted; observing the same quote cannot lose that fill.
func (b *SharedAccountBorrow) AdvancePaperQuote(callerCtx context.Context, id string, quote ledger.VisibleQuote, nowMS int64) error {
	return b.Use(func(s *SharedAccount) error {
		ctx, done := JoinedOperationContext(b.Ctx, callerCtx)
		defer done()
		return s.AdvancePaperQuote(ctx, id, quote, nowMS)
	})
}


func (s *SharedAccount) AdvancePaperQuote(ctx context.Context, id string, quote ledger.VisibleQuote, nowMS int64) error {
	paper, ok := AsSimulated(s.Opts.Adapter)
	if !ok {
		// Live and wrapped adapters deliver their own venue reports.
		return nil
	}
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	executor := s.executorFor(ctx)
	var completed []string
	err = executor.local(func(ctx context.Context) error {
		if _, err := paper.AdvanceQuote(ctx, id, quote, nowMS); err != nil {
			return err
		}
		for _, order := range snapshot.Orders {
			// resting limits, and the rest of an order the venue filled in part
			if order.Intent.Instrument.ID != id || !order.Intent.Limit.IsPositive() && order.FilledSteps == 0 || order.State == ledger.OrderPrepared {
				continue
			}
			result, err := paper.Query(ctx, order.ClientID, order.ExchangeID)
			if err != nil {
				return err
			}
			filled := int64(0)
			for _, fill := range result.Receipt.Fills {
				filled += fill.Steps
			}
			if result.Canceled || result.Receipt.Rejected || filled > order.FilledSteps {
				completed = append(completed, order.Intent.ID)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, orderID := range completed {
		if err := executor.Recover(orderID); err != nil {
			return err
		}
	}
	return nil
}
