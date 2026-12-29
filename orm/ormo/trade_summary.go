package ormo

import (
	"cmp"
	"math"
	"slices"
	"time"

	"github.com/shopspring/decimal"
)

const tradeDrawdownLimit = 10

type TradeSummary struct {
	Drawdowns       []TradeDrawdown         `json:"drawdowns"`
	HoldingDuration []HoldingDurationBucket `json:"holding_duration"`
	// FXUnavailable lists the settlement currencies without an FX rate to the base currency. Drawdowns are
	// withheld (nil) while it is non-empty, as are they when the currencies are mixed and no conversion is given.
	FXUnavailable []string `json:"fx_unavailable,omitempty"`
	// HistoryShared is set by the live API when the summary of a shared dry-run history holds rows of no account.
	HistoryShared bool `json:"history_shared_across_accounts,omitempty"`
}

// TradeDrawdown describes one excursion below a high in cumulative realized PnL.
type TradeDrawdown struct {
	PeakMS     int64   `json:"peak_ms"`     // Zero denotes the starting PnL of zero before any closes.
	TroughMS   int64   `json:"trough_ms"`   // First timestamp at the deepest point.
	RecoveryMS int64   `json:"recovery_ms"` // First close at or above the prior high. Zero while unrecovered.
	Depth      float64 `json:"depth"`       // Positive loss from peak to trough in the order PnL units.
}

type HoldingDurationBucket struct {
	FromMS int64 `json:"from_ms"` // Inclusive.
	ToMS   int64 `json:"to_ms"`   // Exclusive. Zero denotes an unbounded bucket.
	Count  int   `json:"count"`
}

type tradeClose struct {
	atMS   int64
	profit float64
}

// SummarizeTrades is SummarizeTradesIn without conversion: drawdowns need one common settlement currency.
func SummarizeTrades(orders []*InOutOrder) TradeSummary { return SummarizeTradesIn(orders, nil) }

// SummarizeTradesIn ranks the ten deepest realized-PnL drawdowns, with earlier
// troughs first on ties. PnL is a settlement-currency amount (the order ledger's Currency): with conv it is
// converted to the base currency at the close time of each order, and a currency without a rate is listed in
// FXUnavailable; without conv drawdowns require one common non-empty settlement currency. PnL is
// recognized at the close of each order, and simultaneous closes are netted.
// Holding durations use both recorded fill bounds. For live projections,
// UpdateAt describes the cumulative fill at each leg's recorded timestamp.
func SummarizeTradesIn(orders []*InOutOrder, conv *BaseConv) TradeSummary {
	result := TradeSummary{
		Drawdowns: make([]TradeDrawdown, 0),
		HoldingDuration: []HoldingDurationBucket{
			{ToMS: time.Minute.Milliseconds()},
			{FromMS: time.Minute.Milliseconds(), ToMS: (5 * time.Minute).Milliseconds()},
			{FromMS: (5 * time.Minute).Milliseconds(), ToMS: (15 * time.Minute).Milliseconds()},
			{FromMS: (15 * time.Minute).Milliseconds(), ToMS: time.Hour.Milliseconds()},
			{FromMS: time.Hour.Milliseconds(), ToMS: (4 * time.Hour).Milliseconds()},
			{FromMS: (4 * time.Hour).Milliseconds(), ToMS: (24 * time.Hour).Milliseconds()},
			{FromMS: (24 * time.Hour).Milliseconds(), ToMS: (7 * 24 * time.Hour).Milliseconds()},
			{FromMS: (7 * 24 * time.Hour).Milliseconds()},
		},
	}
	closes := make([]tradeClose, 0, len(orders))
	var currency string
	comparable := true
	for _, order := range orders {
		if order == nil || order.IOrder == nil || order.Status != InOutStatusFullExit {
			continue
		}
		closeMS := tradeFillMS(order.Exit)
		if closeMS == 0 {
			continue
		}
		if !math.IsNaN(order.Profit) && !math.IsInf(order.Profit, 0) {
			profit := order.Profit
			if conv != nil {
				v, ok := conv.Convert(profit, order.Currency(), closeMS)
				if !ok {
					if !slices.Contains(result.FXUnavailable, order.Currency()) {
						result.FXUnavailable = append(result.FXUnavailable, order.Currency())
					}
					comparable = false
				}
				profit = v
			} else {
				cur := order.Currency()
				comparable = comparable && cur != "" && (currency == "" || currency == cur)
				currency = cur
			}
			closes = append(closes, tradeClose{atMS: closeMS, profit: profit})
		}
		if openMS := tradeFillMS(order.Enter); openMS > 0 && openMS <= closeMS {
			duration := closeMS - openMS
			for i, bucket := range result.HoldingDuration {
				if bucket.ToMS == 0 || duration < bucket.ToMS {
					result.HoldingDuration[i].Count++
					break
				}
			}
		}
	}
	slices.Sort(result.FXUnavailable)
	if !comparable {
		result.Drawdowns = nil
		return result
	}

	slices.SortFunc(closes, func(a, b tradeClose) int { return cmp.Compare(a.atMS, b.atMS) })
	var peakMS, troughMS int64
	// Use decimal PnL so offsetting closes and exact recoveries stay exact.
	belowPeak, depth := decimal.Zero, decimal.Zero
	for i := 0; i < len(closes); {
		closeMS := closes[i].atMS
		for i < len(closes) && closes[i].atMS == closeMS {
			belowPeak = belowPeak.Sub(decimal.NewFromFloat(closes[i].profit))
			i++
		}
		if belowPeak.Sign() <= 0 {
			if depth.Sign() > 0 {
				result.Drawdowns = append(result.Drawdowns, TradeDrawdown{peakMS, troughMS, closeMS, depth.InexactFloat64()})
			}
			peakMS, belowPeak, depth = closeMS, decimal.Zero, decimal.Zero
		} else if belowPeak.GreaterThan(depth) {
			troughMS, depth = closeMS, belowPeak
		}
	}
	if depth.Sign() > 0 {
		result.Drawdowns = append(result.Drawdowns, TradeDrawdown{peakMS, troughMS, 0, depth.InexactFloat64()})
	}
	slices.SortFunc(result.Drawdowns, func(a, b TradeDrawdown) int {
		if order := cmp.Compare(b.Depth, a.Depth); order != 0 {
			return order
		}
		return cmp.Compare(a.TroughMS, b.TroughMS)
	})
	result.Drawdowns = result.Drawdowns[:min(len(result.Drawdowns), tradeDrawdownLimit)]
	return result
}

// The order-level times and CreateAt may describe a signal or submission.
func tradeFillMS(leg *ExOrder) int64 {
	if leg != nil && leg.UpdateAt > 0 && leg.Filled > 0 && !math.IsInf(leg.Filled, 0) {
		return leg.UpdateAt
	}
	return 0
}
