package ormo

import (
	"math"
	"slices"
	"testing"
	"time"
)

func TestSummarizeTradesDrawdowns(t *testing.T) {
	orders := []*InOutOrder{
		closedSummaryOrder(10, 70, -8),
		closedSummaryOrder(10, 20, -0.1),
		closedSummaryOrder(10, 30, -0.5),
		closedSummaryOrder(10, 60, 12),
		closedSummaryOrder(10, 20, 0.3),
		closedSummaryOrder(10, 50, -6),
		closedSummaryOrder(10, 20, -0.2),
		closedSummaryOrder(10, 40, 0.5),
	}
	want := []TradeDrawdown{
		{PeakMS: 60, TroughMS: 70, Depth: 8},
		{PeakMS: 40, TroughMS: 50, RecoveryMS: 60, Depth: 6},
		{PeakMS: 20, TroughMS: 30, RecoveryMS: 40, Depth: 0.5},
	}
	original := slices.Clone(orders)
	if got := SummarizeTrades(orders).Drawdowns; !slices.Equal(got, want) {
		t.Fatalf("drawdowns = %+v, want %+v", got, want)
	}
	if !slices.Equal(orders, original) {
		t.Fatal("SummarizeTrades changed the order of its input")
	}
	slices.Reverse(orders)
	if got := SummarizeTrades(orders).Drawdowns; !slices.Equal(got, want) {
		t.Fatalf("reversed input drawdowns = %+v, want %+v", got, want)
	}
}

func TestSummarizeTradesTopDrawdowns(t *testing.T) {
	var orders []*InOutOrder
	for i := int64(0); i < 12; i++ {
		orders = append(orders, closedSummaryOrder(1, 10+2*i, -1), closedSummaryOrder(1, 11+2*i, 1))
	}
	orders = append(orders, closedSummaryOrder(1, 34, -2))
	got := SummarizeTrades(orders).Drawdowns
	if len(got) != 10 {
		t.Fatalf("got %d drawdowns, want 10", len(got))
	}
	if want := (TradeDrawdown{PeakMS: 33, TroughMS: 34, Depth: 2}); got[0] != want {
		t.Fatalf("top drawdown = %+v, want %+v", got[0], want)
	}
	for i, drawdown := range got[1:] {
		trough := 10 + 2*int64(i)
		peak := trough - 1
		if i == 0 {
			peak = 0
		}
		want := TradeDrawdown{PeakMS: peak, TroughMS: trough, RecoveryMS: trough + 1, Depth: 1}
		if drawdown != want {
			t.Fatalf("drawdown %d = %+v, want %+v", i+1, drawdown, want)
		}
	}
}

func TestSummarizeTradesHoldingDuration(t *testing.T) {
	minute, hour := time.Minute.Milliseconds(), time.Hour.Milliseconds()
	const enterMS = 1_700_000_000_000
	live := closedSummaryOrder(enterMS, enterMS+minute-1, 0)
	live.EnterAt, live.Enter.CreateAt = enterMS-hour, enterMS-hour
	live.ExitAt = live.Exit.UpdateAt
	backtest := closedSummaryOrder(enterMS, enterMS+minute, 0)
	backtest.EnterAt, backtest.Enter.CreateAt = enterMS-hour, enterMS-hour
	backtest.ExitAt, backtest.Exit.CreateAt = backtest.Exit.UpdateAt, backtest.Exit.UpdateAt
	missingEntry := closedSummaryOrder(enterMS, enterMS+15*minute, -3)
	missingEntry.EnterAt, missingEntry.Enter.CreateAt, missingEntry.Enter.UpdateAt = enterMS, enterMS, 0
	missingExit := closedSummaryOrder(enterMS, enterMS+15*minute, -100)
	missingExit.ExitAt, missingExit.Exit.CreateAt, missingExit.Exit.UpdateAt = enterMS+minute, enterMS+minute, 0
	unfilled := closedSummaryOrder(enterMS, enterMS+15*minute, -100)
	unfilled.Exit.Filled = 0
	open := closedSummaryOrder(enterMS, enterMS+minute, -100)
	open.Status = InOutStatusPartExit
	deleted := closedSummaryOrder(enterMS, enterMS+minute, -100)
	deleted.Status = InOutStatusDelete
	orders := []*InOutOrder{
		nil, {}, live, backtest, missingEntry, missingExit, unfilled, open, deleted,
		closedSummaryOrder(enterMS, enterMS, math.NaN()),
		closedSummaryOrder(enterMS+1, enterMS, 0),
		closedSummaryOrder(enterMS, enterMS+5*minute, 0),
		closedSummaryOrder(enterMS, enterMS+15*minute, 0),
		closedSummaryOrder(enterMS, enterMS+hour, 0),
		closedSummaryOrder(enterMS, enterMS+4*hour, 0),
		closedSummaryOrder(enterMS, enterMS+24*hour, 0),
		closedSummaryOrder(enterMS, enterMS+7*24*hour, 0),
	}
	got := SummarizeTrades(orders)
	want := []HoldingDurationBucket{
		{0, minute, 2}, {minute, 5 * minute, 1}, {5 * minute, 15 * minute, 1},
		{15 * minute, hour, 1}, {hour, 4 * hour, 1}, {4 * hour, 24 * hour, 1},
		{24 * hour, 7 * 24 * hour, 1}, {7 * 24 * hour, 0, 1},
	}
	if !slices.Equal(got.HoldingDuration, want) {
		t.Fatalf("holding duration = %+v, want %+v", got.HoldingDuration, want)
	}
	if len(got.Drawdowns) != 1 || got.Drawdowns[0].Depth != 3 || got.Drawdowns[0].TroughMS != missingEntry.Exit.UpdateAt {
		t.Fatalf("drawdowns = %+v, want only the loss with a recorded close", got.Drawdowns)
	}
}

func closedSummaryOrder(enterMS, exitMS int64, profit float64) *InOutOrder {
	return &InOutOrder{
		IOrder: &IOrder{Symbol: "BTC/USDT:USDT", Status: InOutStatusFullExit, Profit: profit},
		Enter:  &ExOrder{UpdateAt: enterMS, Filled: 1},
		Exit:   &ExOrder{UpdateAt: exitMS, Filled: 1},
		ledger: &OrderLedger{Currency: "USDT"},
	}
}

func TestSummarizeTradesRequiresCommonQuoteCurrency(t *testing.T) {
	orders := []*InOutOrder{closedSummaryOrder(1000, 2000, -1), closedSummaryOrder(1000, 2000, -1)}
	if same := SummarizeTrades(orders); len(same.Drawdowns) != 1 || same.Drawdowns[0].Depth != 2 {
		t.Fatalf("drawdowns = %+v", same.Drawdowns)
	}
	for _, currency := range []string{"USDC", ""} {
		orders[1].ledger = &OrderLedger{Currency: currency}
		mixed := SummarizeTrades(orders)
		if mixed.Drawdowns != nil || mixed.HoldingDuration[0].Count != 2 {
			t.Fatalf("mixed currency summary = %+v", mixed)
		}
	}
}

// Orders stored without a ledger currency count as the base currency, as they do in the profit statistics.
func TestSummarizeTradesInCountsUnrecordedCurrencyAsBase(t *testing.T) {
	order := closedSummaryOrder(1000, 2000, -1)
	order.ledger = nil
	got := SummarizeTradesIn([]*InOutOrder{order}, &BaseConv{Base: "USDT"})
	if len(got.Drawdowns) != 1 || got.Drawdowns[0].Depth != 1 || len(got.FXUnavailable) != 0 {
		t.Fatalf("summary = %+v", got)
	}
}
