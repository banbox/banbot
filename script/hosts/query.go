package hosts

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/errs"
)

const (
	DefaultOrderLimit   = 200
	DefaultOrderMaxRows = 5000
)

// OrdersFunc reads orders; the default host binds ormo.Queries.GetOrders.
type OrdersFunc func(ctx context.Context, args ormo.GetOrdersArgs) ([]*ormo.InOutOrder, *errs.Error)

// AccountSource is the minimal live-side face for positions and balances.
// Research hosts leave it nil; the live side injects an implementation.
type AccountSource interface {
	Positions(ctx context.Context, account string) ([]map[string]any, error)
	Balance(ctx context.Context, account string) (map[string]any, error)
}

// QueryDeps are the explicit dependencies of a Querier.
type QueryDeps struct {
	Orders  OrdersFunc    // nil: orders unavailable
	Account AccountSource // nil: positions/balance unavailable
	MaxRows int           // order history guard passed as GetOrdersArgs.MaxRows
	// AsOfMS > 0 makes orders point-in-time: close_before is clamped to it and
	// orders entered after it, or exited after it, are dropped. Dropping the
	// latter is deliberately conservative (an order still open at AsOfMS is
	// not reconstructed, so its later exit cannot leak). 0 = live, no filter.
	AsOfMS int64
}

// Querier implements script.Querier (read-only).
type Querier struct{ deps QueryDeps }

var _ script.Querier = (*Querier)(nil)

func NewQuerier(deps QueryDeps) *Querier {
	if deps.MaxRows <= 0 {
		deps.MaxRows = DefaultOrderMaxRows
	}
	return &Querier{deps: deps}
}

func unavailable(what string) *script.ScriptError {
	return &script.ScriptError{Kind: "runtime", Message: what + " is unavailable in this environment",
		Hint: "research/backtest hosts have no live account; use orders with task_id"}
}

func (q *Querier) Positions(ctx context.Context, account string) ([]map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.deps.Account == nil {
		return nil, unavailable("positions")
	}
	return q.deps.Account.Positions(ctx, account)
}

func (q *Querier) Balance(ctx context.Context, account string) (map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.deps.Account == nil {
		return nil, unavailable("balance")
	}
	return q.deps.Account.Balance(ctx, account)
}

// Orders accepts: strategy, pairs([]string), timeframe, task_id, status
// (0 all,1 open,2 history), dirt, enter_tag, exit_tag, close_after,
// close_before, after_id, limit (<=1000). With QueryDeps.AsOfMS set the result
// is point-in-time (see QueryDeps.AsOfMS).
func (q *Querier) Orders(ctx context.Context, args map[string]any) ([]map[string]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if q.deps.Orders == nil {
		return nil, unavailable("orders")
	}
	oa := ormo.GetOrdersArgs{MaxRows: q.deps.MaxRows}
	oa.Strategy, _ = args["strategy"].(string)
	oa.TimeFrame, _ = args["timeframe"].(string)
	oa.EnterTag, _ = args["enter_tag"].(string)
	oa.ExitTag, _ = args["exit_tag"].(string)
	switch v := args["pairs"].(type) {
	case []string:
		oa.Pairs = v
	case []any:
		for _, it := range v {
			if s, ok := it.(string); ok {
				oa.Pairs = append(oa.Pairs, s)
			}
		}
	case string:
		oa.Pairs = []string{v}
	}
	oa.TaskID = intArg(args["task_id"])
	oa.Status = smallArg(args["status"])
	oa.Dirt = smallArg(args["dirt"])
	oa.CloseAfter = intArg(args["close_after"])
	oa.CloseBefore = intArg(args["close_before"])
	oa.AfterID = smallArg(args["after_id"])
	if asof := q.deps.AsOfMS; asof > 0 && (oa.CloseBefore <= 0 || oa.CloseBefore > asof) {
		oa.CloseBefore = asof
	}
	oa.Limit = smallArg(args["limit"])
	if oa.Limit <= 0 {
		oa.Limit = DefaultOrderLimit
	}
	oa.Limit = min(oa.Limit, DefaultMaxRowsPerCall)
	rows, err := q.deps.Orders(ctx, oa)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		if errors.Is(err, ormo.ErrOrderReadLimit) {
			return nil, &script.ScriptError{Kind: "limit", Message: "order history exceeds the row limit",
				Hint: "add task_id/pairs/close_after filters or lower limit"}
		}
		return nil, &script.ScriptError{Kind: "runtime", Message: boundedMsg(err.Error())}
	}
	res := make([]map[string]any, 0, len(rows))
	for _, od := range rows {
		if asof := q.deps.AsOfMS; asof > 0 && od != nil && (od.EnterAt > asof || od.ExitAt > asof) {
			continue
		}
		raw, jerr := json.Marshal(od)
		if jerr != nil {
			return nil, &script.ScriptError{Kind: "runtime", Message: "encode order: " + boundedMsg(jerr.Error())}
		}
		m := map[string]any{}
		if jerr = json.Unmarshal(raw, &m); jerr != nil {
			return nil, &script.ScriptError{Kind: "runtime", Message: "decode order: " + boundedMsg(jerr.Error())}
		}
		res = append(res, m)
	}
	return res, nil
}

// smallArg reads an int argument, saturating at the int32 range instead of wrapping.
func smallArg(v any) int {
	return int(min(max(intArg(v), math.MinInt32), math.MaxInt32))
}

func intArg(v any) int64 {
	switch x := v.(type) {
	case int:
		return int64(x)
	case int32:
		return int64(x)
	case int64:
		return x
	case float64:
		return int64(x)
	case json.Number:
		n, _ := x.Int64()
		return n
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	case nil:
		return 0
	}
	return 0
}
