package venue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// RecoverExternal adopts a completed external order into position events: hint check -> fetch the
// complete order -> cumulative economics -> per-trade events that must sum to them.
func (a *BanexgAdapter) RecoverExternal(ctx context.Context, report account.BanexgStreamReport) ([]store.ExternalPositionEvent, error) {
	hint, instrument, err := a.checkExternalHint(ctx, report)
	if err != nil {
		return nil, err
	}
	params := a.params(ctx)
	params[banexg.ParamCompleteOrder] = true
	var raw *banexg.Order
	if err := a.invoke(ctx, func() error {
		fetcher, err := exgvenue.Require[banexg.OrderFetcher](a.exchange)
		if err != nil {
			return err
		}
		order, err := fetcher.FetchOrder(hint.Symbol, hint.ExchangeID, params)
		raw = order
		if err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if raw == nil || raw.ID != hint.ExchangeID || raw.Symbol != hint.Symbol || hint.ClientID != "" && raw.ClientOrderID != hint.ClientID || strings.HasPrefix(raw.ClientOrderID, "exec-") {
		return nil, errors.New("execution: complete external order identity mismatch")
	}
	if _, err := a.storedIdentity(ctx, raw.ClientOrderID, raw.ID); !errors.Is(err, sql.ErrNoRows) {
		return nil, errors.Join(errors.New("execution: queried external order belongs to a known or conflicting identity"), err)
	}
	totals, err := a.externalOrderTotals(ctx, raw, instrument)
	if err != nil {
		return nil, err
	}
	return a.externalTradeEvents(ctx, raw, instrument, totals)
}

// checkExternalHint validates the unassigned-order hint and the adapter's recovery capability.
func (a *BanexgAdapter) checkExternalHint(ctx context.Context, report account.BanexgStreamReport) (*account.ExternalOrderHint, ledger.Instrument, error) {
	hint := report.ExternalOrder
	if hint == nil || !ledger.CanonicalID(hint.Symbol) || !ledger.CanonicalID(hint.ExchangeID) || hint.ExchangeID != report.UnassignedExchangeID || report.Err != nil && !errors.Is(report.Err, sql.ErrNoRows) {
		return nil, ledger.Instrument{}, errors.New("execution: external recovery requires an unassigned identity hint")
	}
	instrument, ok := a.bySymbol[hint.Symbol]
	if !ok || !a.proof.CompleteCumulativeReports || !a.proof.ContextBound || !a.proof.NetLinearPositions {
		return nil, instrument, errors.New("execution: external instrument or complete recovery capability is unproven")
	}
	if strings.HasPrefix(hint.ClientID, "exec-") {
		return nil, instrument, errors.New("execution: unknown execution client identity cannot be adopted")
	}
	if _, err := a.storedIdentity(ctx, hint.ClientID, hint.ExchangeID); !errors.Is(err, sql.ErrNoRows) {
		return nil, instrument, errors.Join(errors.New("execution: external identity is known or conflicting"), err)
	}
	return hint, instrument, nil
}

// externalTotals are the cumulative economics of a finished external order.
type externalTotals struct {
	filled int64
	cost   dnum.Dec
	fee    settledFee
}

// externalOrderTotals validates that the order is finished, one-sided and complete in quantity, cost and fee (in
// the settlement currency, or converted to it).
func (a *BanexgAdapter) externalOrderTotals(ctx context.Context, raw *banexg.Order, instrument ledger.Instrument) (externalTotals, error) {
	var t externalTotals
	if raw.Status != banexg.OdStatusFilled && raw.Status != banexg.OdStatusCanceled && raw.Status != banexg.OdStatusExpired {
		return t, errors.New("execution: active external orders remain quarantined")
	}
	if raw.Side != string(ledger.Buy) && raw.Side != string(ledger.Sell) {
		return t, errors.New("execution: external order side is incomplete")
	}
	filled, err := quantitySteps(raw.Filled, instrument)
	if err != nil || filled <= 0 {
		return t, errors.New("execution: external order has no complete filled quantity")
	}
	amount, err := quantitySteps(raw.Amount, instrument)
	if err != nil || filled > amount || raw.Status == banexg.OdStatusFilled && filled != amount {
		return t, errors.New("execution: external order fill quantity mismatch")
	}
	cost, err := ledger.DecimalBoundary(raw.Cost)
	if err != nil || !cost.IsPositive() || raw.Fee == nil {
		return t, errors.New("execution: external cumulative cost or fee is incomplete")
	}
	fee, err := a.orderFee(ctx, raw, instrument)
	if err != nil {
		return t, err
	}
	return externalTotals{filled: filled, cost: cost, fee: fee}, nil
}

// externalTradeEvents turns the order's trades into time-ordered position events and verifies they sum
// exactly to the cumulative totals.
func (a *BanexgAdapter) externalTradeEvents(ctx context.Context, raw *banexg.Order, instrument ledger.Instrument, totals externalTotals) ([]store.ExternalPositionEvent, error) {
	filled := totals.filled
	var totalSteps int64
	totalCost, totalFee := dnum.Zero, settledFee{}
	seen := make(map[string]bool)
	events := make([]store.ExternalPositionEvent, 0, len(raw.Trades))
	for _, trade := range raw.Trades {
		if trade == nil || !ledger.CanonicalID(trade.ID) || seen[trade.ID] || trade.Order != raw.ID || trade.Symbol != raw.Symbol || trade.Side != raw.Side || trade.Timestamp <= 0 || trade.Fee == nil {
			return nil, errors.New("execution: external trade identity, timestamp or fee is incomplete")
		}
		seen[trade.ID] = true
		steps, err := quantitySteps(trade.Amount, instrument)
		if err != nil || steps <= 0 || steps > filled-totalSteps {
			return nil, errors.New("execution: external trade quantity is incomplete")
		}
		price, err := ledger.DecimalBoundary(trade.Price)
		if err != nil || !price.IsPositive() {
			return nil, errors.New("execution: external trade price is incomplete")
		}
		tradeCost, err := ledger.DecimalBoundary(trade.Cost)
		// banexg's Cost has no contract multiplier: a linear Cost is amount x price, an inverse one the face value of
		// the fill (not an amount in the settlement currency)
		quantity := dnum.NewFromInt(steps).Mul(instrument.QuantityStep)
		expected := quantity.Mul(price)
		if instrument.IsInverse() {
			expected = quantity.Mul(instrument.ContractSize)
		}
		if err != nil || !tradeCost.Equal(expected) {
			return nil, errors.New("execution: external trade cost does not match exact units")
		}
		tradeFee, err := a.settleFee(ctx, trade.Fee, instrument, trade.Timestamp)
		if err != nil {
			return nil, err
		}
		totalSteps += steps
		totalCost = totalCost.Add(tradeCost)
		totalFee.add(tradeFee)
		events = append(events, store.ExternalPositionEvent{
			ID: "external-trade/" + ledger.RebalanceID(instrument.ID, raw.ID, trade.ID), Kind: ledger.ExternalCashChange,
			Instrument: instrument, Side: ledger.OrderSide(raw.Side), Steps: steps, Price: price, Fee: tradeFee.total, FeeOffCash: tradeFee.offCash, AtMS: trade.Timestamp,
		})
	}
	if totalSteps != filled || !totalCost.Equal(totals.cost) || !totalFee.total.Equal(totals.fee.total) || !totalFee.offCash.Equal(totals.fee.offCash) {
		return nil, errors.New("execution: complete external trade history does not match cumulative economics")
	}
	sort.Slice(events, func(i, j int) bool {
		if events[i].AtMS != events[j].AtMS {
			return events[i].AtMS < events[j].AtMS
		}
		return events[i].ID < events[j].ID
	})
	return events, nil
}

// externalScanLimit bounds the orders one instrument's history scan reads.
const externalScanLimit = 500

// externalScanLookback bounds how far back ExternalFills reads; older differences must be settled by hand.
const externalScanLookback = 90 * 24 * time.Hour

// ExternalFills lists the finished orders of the instruments, created since sinceMS and not placed by this
// execution account, with their exact trades. An order whose history is incomplete fails the whole call: the
// ledger is only aligned with fills the venue proves completely. A working external order is reported as such.
func (a *BanexgAdapter) ExternalFills(ctx context.Context, instruments []string, sinceMS int64) ([]account.ExternalOrderFills, error) {
	if !a.proof.CompleteCumulativeReports || !a.proof.ContextBound || !a.proof.NetLinearPositions {
		return nil, errors.New("execution: complete external order recovery capability is unproven")
	}
	wanted := make(map[string]bool, len(instruments))
	for _, id := range instruments {
		wanted[id] = true
	}
	symbols := make([]string, 0, len(wanted))
	for symbol, instrument := range a.bySymbol {
		if wanted[instrument.ID] {
			symbols = append(symbols, symbol)
		}
	}
	sort.Strings(symbols)
	// the history is read window by window: an account never reconciled would otherwise page from 1970
	now := wallNow().UnixMilli()
	sinceMS = max(sinceMS, now-externalScanLookback.Milliseconds())
	var result []account.ExternalOrderFills
	for _, symbol := range symbols {
		instrument := a.bySymbol[symbol]
		params := a.params(ctx)
		// venues that limit one history request to a window page through it
		params[banexg.ParamLoopIntv] = int64(7 * 24 * 60 * 60 * 1000)
		params[banexg.ParamUntil] = now
		var orders []*banexg.Order
		if err := a.invoke(ctx, func() error {
			fetcher, err := exgvenue.Require[banexg.OrderFetcher](a.exchange)
			if err != nil {
				return err
			}
			list, err := fetcher.FetchOrders(symbol, sinceMS, externalScanLimit, params)
			orders = list
			if err != nil {
				return err
			}
			return nil
		}); err != nil {
			return nil, err
		}
		if len(orders) >= externalScanLimit {
			return nil, fmt.Errorf("execution: too many orders of %s since the last reconciliation to align", symbol)
		}
		for _, order := range orders {
			if order == nil || order.Filled <= 0 || strings.HasPrefix(order.ClientOrderID, "exec-") {
				continue
			}
			if _, err := a.storedIdentity(ctx, order.ClientOrderID, order.ID); !errors.Is(err, sql.ErrNoRows) {
				if err != nil {
					return nil, err
				}
				continue
			}
			events, err := a.RecoverExternal(ctx, account.BanexgStreamReport{UnassignedExchangeID: order.ID,
				ExternalOrder: &account.ExternalOrderHint{Symbol: symbol, ExchangeID: order.ID, ClientID: order.ClientOrderID}})
			if err != nil {
				return nil, fmt.Errorf("execution: external order %s of %s: %w", order.ID, symbol, err)
			}
			result = append(result, account.ExternalOrderFills{Symbol: symbol, ExchangeID: order.ID, Instrument: instrument, Events: events})
		}
	}
	return result, nil
}
