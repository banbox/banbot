package runtime

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/banbox/banbot/biz"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banexg/errs"
)

// scriptAccount is the live side of ctx.query for one account. A script cannot read another account through it.
type scriptAccount struct {
	deps    *biz.RuntimeDeps
	account string
}

func scriptAccountQuerier(deps *biz.RuntimeDeps, account string) script.Querier {
	a := scriptAccount{deps: deps, account: account}
	return hosts.NewQuerier(hosts.QueryDeps{Orders: a.orders, Account: a})
}

func (a scriptAccount) check(account string) error {
	if account != "" && account != a.account {
		return fmt.Errorf("this script runs for account %q and cannot read %q", a.account, account)
	}
	return nil
}

// orders reads the order history of the account's current task only.
func (a scriptAccount) orders(ctx context.Context, args ormo.GetOrdersArgs) ([]*ormo.InOutOrder, *errs.Error) {
	if a.deps.Orders == nil || a.deps.Orders.GetTaskID(a.account) <= 0 {
		return nil, errs.NewMsg(errs.CodeRunTime, "orders are unavailable for account %s", a.account)
	}
	args.TaskID = a.deps.Orders.GetTaskID(a.account)
	queries, db, err := a.deps.Orders.ReadConn(ctx)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	return queries.GetOrders(ctx, args)
}

// Positions are the open orders the engine tracks for the account, oldest first.
func (a scriptAccount) Positions(_ context.Context, account string) ([]map[string]any, error) {
	if err := a.check(account); err != nil {
		return nil, err
	}
	if a.deps.Orders == nil {
		return nil, errors.New("positions are unavailable in this runtime")
	}
	open, lock := a.deps.Orders.GetOpenODs(a.account)
	lock.Lock()
	locked := true
	defer func() {
		if locked {
			lock.Unlock()
		}
	}()
	list := make([]script.Position, 0, len(open))
	for _, od := range open {
		if od == nil || od.IOrder == nil || od.Status >= ormo.InOutStatusFullExit {
			continue
		}
		list = append(list, scriptPosition(od))
	}
	slices.SortFunc(list, func(x, y script.Position) int { return cmp.Compare(x.ID, y.ID) })
	lock.Unlock()
	locked = false
	if owner, ok := biz.GetOdMgr(a.deps.Trading, a.account).(interface {
		ProtectedStops() (func(strategy, lot string) float64, error)
	}); ok && slices.ContainsFunc(list, func(p script.Position) bool { return p.SharedLot != "" }) {
		// the stop an order holds is the owner's, not the robot's view of it
		stops, err := owner.ProtectedStops()
		if err != nil {
			if exacct.DegradedError(err) || errors.Is(err, exacct.ErrHubUnavailable) || errors.Is(err, exacct.ErrHubAccountNotRegistered) {
				err = fmt.Errorf("%w (%w)", err, script.ErrHostUnavailable)
			}
			return nil, fmt.Errorf("positions are unavailable: cannot read the orders' stops: %w", err)
		}
		for i, p := range list {
			if p.SharedLot != "" {
				list[i].StopPrice = stops(p.Strategy, p.SharedLot)
			}
		}
	}
	out := make([]map[string]any, len(list))
	for i, p := range list {
		out[i] = p.Map()
	}
	return out, nil
}

// scriptPosition is the script view of one open order.
func scriptPosition(od *ormo.InOutOrder) script.Position {
	p := script.Position{ID: od.ID, Symbol: od.Symbol, Short: od.Short, Strategy: od.Strategy, EnterPrice: od.InitPrice,
		Amount: od.HoldAmount(), EnterAt: od.EnterAt, Profit: od.Profit, Leverage: od.Leverage,
		SharedLot: od.GetInfoString("shared_lot")}
	if od.Enter != nil && od.Enter.Filled > 0 {
		rate := od.ProfitRate
		p.ProfitRate = &rate
		if od.Enter.Average > 0 {
			p.EnterPrice = od.Enter.Average
		}
	}
	if sl := od.GetStopLoss(); sl != nil && sl.ExitTrigger != nil {
		p.StopPrice = sl.Price
	}
	return p
}

// Balance is {account, base, items:[{currency,total,free,used}]} of the account's venue or simulated wallet.
func (a scriptAccount) Balance(_ context.Context, account string) (map[string]any, error) {
	if err := a.check(account); err != nil {
		return nil, err
	}
	if a.deps.Trading == nil {
		return nil, errors.New("balance is unavailable in this runtime")
	}
	wallet := a.deps.Trading.LookupWallet(a.account)
	if wallet == nil {
		return nil, fmt.Errorf("account %s has no wallet in this runtime", a.account)
	}
	items := []any{}
	for _, coin := range slices.Sorted(maps.Keys(wallet.Items)) {
		item := wallet.Items[coin]
		items = append(items, map[string]any{"currency": coin, "total": item.Total(false), "free": item.Available, "used": item.Used()})
	}
	return map[string]any{"account": a.account, "base": wallet.Base(), "items": items}, nil
}
