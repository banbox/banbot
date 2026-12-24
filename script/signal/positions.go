package signal

import (
	"context"
	"math"
	"slices"

	"github.com/banbox/banbot/script"
)

// Match reports whether an order of strategy and side passes the filter; a nil filter passes everything.
func (f *OrderFilter) Match(strategy string, short bool) bool {
	return f == nil || (f.Strategy == "" || f.Strategy == strategy) && (f.Side == "" || f.Side == sideOf(short))
}

// filteredQuerier narrows ctx.query.positions() to the orders a script is scoped to.
type filteredQuerier struct {
	script.Querier
	filter *OrderFilter
}

func (q filteredQuerier) Positions(ctx context.Context, account string) ([]map[string]any, error) {
	rows, err := q.Querier.Positions(ctx, account)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(slices.Clone(rows), func(row map[string]any) bool {
		p := positionOf(row)
		return !q.filter.Match(p.Strategy, p.Short)
	}), nil
}

func number(v any) (float64, bool) {
	var f float64
	switch n := v.(type) {
	case float64:
		f = n
	case int64:
		f = float64(n)
	case int:
		f = float64(n)
	default:
		return 0, false
	}
	return f, !math.IsNaN(f) && !math.IsInf(f, 0)
}

// positionOf reads back the script view of an open order (script.Position.Map).
func positionOf(row map[string]any) script.Position {
	num := func(k string) float64 { f, _ := number(row[k]); return f }
	whole := func(k string) int64 {
		if n, ok := row[k].(int64); ok {
			return n
		}
		return int64(num(k))
	}
	p := script.Position{ID: whole("id"), EnterAt: whole("enterAt"), EnterPrice: num("enterPrice"), Amount: num("amount"),
		Profit: num("profit"), Leverage: num("leverage"), StopPrice: num("stopPrice")}
	p.Symbol, _ = row["symbol"].(string)
	p.Strategy, _ = row["strategy"].(string)
	p.SharedLot, _ = row["sharedLot"].(string)
	p.Short, _ = row["short"].(bool)
	if rate, ok := number(row["profitRate"]); ok {
		p.ProfitRate = &rate
	}
	return p
}
