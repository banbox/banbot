package trader

import (
	"context"
	"slices"

	"github.com/banbox/banbot/opt/metrics"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

const equityDayMS = int64(86400000)

// StrategyEquityArgs selects the range and the optional valuations of ReadStrategyEquity.
type StrategyEquityArgs struct {
	// StartMS / StopMS bound the day grid (ms, <= 0 = unbounded). The orders are always read in full: a closed
	// order contributes from its exit on, whatever the range.
	StartMS, StopMS int64
	// BaseSince > 0 anchors the curve on snapshots from then on (ormo.TaskOwner.SharedSince).
	BaseSince int64
	// Account keeps only this account's orders of a shared task (ormo.GetOrdersArgs.Account); "" keeps all.
	Account string
	// MarketOf names the market of a symbol (nil or "": the series "unknown").
	MarketOf func(symbol string) string
	// OpenValue values an order that was open at a past day end (nil: unknown); it is consulted only for snapshots
	// without a stored open-profit split (EquitySnapshot.OpenAttr == nil, rows written before the split existed).
	// Without it such a day's open profit is only known in total (BotPnL minus closed profit): it goes to the
	// strategy / market when all open orders of that day belong to one, otherwise to unattributed.
	OpenValue metrics.OpenValuer
	// NowMS > 0 appends the live end of the curve: BotPnL is the live bot profit (CollectEquityInputs.BotPnL) and the
	// open orders count with their current Profit, exactly like the bot curve does.
	NowMS     int64
	NowBotPnL float64
	// NowOpen is the live split of the open profit (CollectEquityInputs.OpenAttr). Execution accounts keep open
	// orders only in memory, so the stored orders cannot value the live point. nil = value it from the orders.
	NowOpen *ormo.OpenAttr
}

// ReadStrategyEquity returns the daily per-strategy and per-market contribution to the bot equity curve of one
// task (live or paper account) from the persisted equity snapshots and orders; see BuildStrategyEquity. The
// series live in the unit of the bot curve: the sum of the orders' Profit, which is one currency per account.
func ReadStrategyEquity(ctx context.Context, conn ormo.DBTX, taskID int64, args StrategyEquityArgs) (*metrics.StrategyEquity, *errs.Error) {
	// the snapshots before the range matter too: the base and the last mark before the first grid day
	rows, err := ormo.ListEquitySnapshots(ctx, conn, taskID, 0, args.StopMS)
	if err != nil {
		return nil, err
	}
	base, currency, haveBase, err := ormo.LoadEquityBaseSince(ctx, conn, taskID, args.BaseSince)
	if err != nil {
		return nil, err
	}
	if !haveBase && len(rows) > 0 {
		last := rows[len(rows)-1]
		base = last.BotEquity - last.BotPnL
		if args.BaseSince <= 0 {
			base = rows[0].BotEquity - rows[0].BotPnL
		}
	}
	orders, err := ormo.New(conn).GetOrders(ctx, ormo.GetOrdersArgs{TaskID: taskID, Account: args.Account})
	if err != nil {
		return nil, err
	}
	return BuildStrategyEquity(rows, base, currency, orders, args), nil
}

// BuildStrategyEquity is the pure core of ReadStrategyEquity. The day grid is the UTC days from the first
// snapshot (or StartMS) to the last: each day closes with the last snapshot at or before its end, the final
// partial day with its last snapshot (EndMS = that snapshot's time), plus the live point when args.NowMS > 0.
// Equity is the bot equity (BotEquity of the snapshot, base + BotPnL live); Initial is the curve base.
//
// Per day: when the day's snapshot carries its open-profit split, closed orders (exit <= the snapshot instant) are
// exact and the open profit of each strategy / market is the stored split; otherwise (old rows) closed orders are
// exact (exit <= day end) and the open orders' profit is valued by args.OpenValue, else deduced / left to
// unattributed as StrategyEquityArgs describes. unattributed is by construction the difference
// to the bot equity, so the sum rule is exact in every case.
func BuildStrategyEquity(rows []*ormo.EquitySnapshot, base float64, currency string, orders []*ormo.InOutOrder, args StrategyEquityArgs) *metrics.StrategyEquity {
	rows = slices.Clone(rows)
	slices.SortFunc(rows, func(a, b *ormo.EquitySnapshot) int { return int(a.TsMS - b.TsMS) })
	if currency == "" && len(rows) > 0 {
		currency = rows[len(rows)-1].Currency
	}
	attr := make([]metrics.AttrOrder, 0, len(orders))
	for _, od := range orders {
		if od == nil || od.IOrder == nil {
			continue
		}
		o := metrics.AttrOrder{Strategy: od.Strategy, EnterMS: od.RealEnterMS(), Profit: od.Profit}
		if args.MarketOf != nil {
			o.Market = args.MarketOf(od.Symbol)
		}
		if od.Status >= ormo.InOutStatusFullExit {
			o.ExitMS = max(od.RealExitMS(), 1)
		}
		attr = append(attr, o)
	}
	var marks []metrics.DayMark
	if len(rows) > 0 {
		first, last := rows[0].TsMS, rows[len(rows)-1].TsMS
		if args.StartMS > first {
			first = args.StartMS
		}
		next := 0
		var cur *ormo.EquitySnapshot
		for end := (first/equityDayMS + 1) * equityDayMS; ; end += equityDayMS {
			stop := min(end, last)
			for next < len(rows) && rows[next].TsMS <= stop {
				cur = rows[next]
				next++
			}
			if cur != nil && (args.StopMS <= 0 || stop <= args.StopMS) {
				m := metrics.DayMark{EndMS: stop, Equity: cur.BotEquity}
				if cur.OpenAttr != nil { // the snapshot carries the split of its open profit
					m.OpenKnown, m.AsOfMS = true, cur.TsMS
					m.OpenByStrategy, m.OpenByMarket = cur.OpenAttr.Strategies, cur.OpenAttr.Markets
				}
				marks = append(marks, m)
			}
			if end >= last {
				break
			}
		}
	}
	live := false
	if args.NowMS > 0 && (len(marks) == 0 || args.NowMS > marks[len(marks)-1].EndMS) {
		m := metrics.DayMark{EndMS: args.NowMS, Equity: base + args.NowBotPnL}
		if args.NowOpen != nil {
			m.OpenKnown, m.OpenByStrategy, m.OpenByMarket = true, args.NowOpen.Strategies, args.NowOpen.Markets
		}
		marks = append(marks, m)
		live = true
	}
	return metrics.AttributeOrders(attr, marks, base, currency, args.OpenValue, true, live)
}
