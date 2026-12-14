package approval

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
)

func (a *Service) ReadPreview(r Record) (Preview, *mcp.ToolError) {
	p := Preview{Parameters: r.Command, Targets: []Target{}, Notional: map[string]float64{}}
	cmd := r.RemoteCommand()
	if !a.ports.Remote().CanOperate(r.Account) {
		return p, toolErr("authorization", "account", "account cannot operate")
	}
	switch cmd.Action {
	case control.RemoteActionCloseOrder:
		orders, lock := a.ports.OpenOrders(r.Account)
		if lock == nil {
			return p, toolErr("execution", "account", "runtime orders unavailable")
		}
		lock.Lock()
		defer lock.Unlock()
		for _, order := range orders {
			if order == nil || order.IOrder == nil || order.Status >= ormo.InOutStatusFullExit || !cmd.All && order.ID != cmd.OrderID {
				continue
			}
			t, ok := a.approvalCloseTarget(order)
			if !ok || len(p.Targets) == MaxTargets {
				return p, toolErr("validation", "orders", "close targets cannot be priced or exceed the preview limit")
			}
			p.Targets = append(p.Targets, t)
			p.Notional[t.Currency] += t.Notional
		}
		if len(p.Targets) == 0 {
			return p, toolErr("validation", "orders", "no eligible open orders")
		}
		slices.SortFunc(p.Targets, func(a, b Target) int { return cmp.Compare(a.OrderID, b.OrderID) })
	case control.RemoteActionSetEntryPause:
		p.Targets = append(p.Targets, Target{State: fmt.Sprintf("%d", a.ports.Remote().EntryPauseUntil(r.Account))})
	default:
		job, ok := a.ports.Remote().MCPApprovalJobState(r.Account, cmd.Job)
		if !ok || cmd.Action == control.RemoteActionSetJobEnabled && !job.CanToggle ||
			cmd.Action == control.RemoteActionSetJobParams && !ValidJobParams(cmd.Params, job) {
			return p, toolErr("validation", "job", "strategy task or parameters unavailable")
		}
		until := int64(0)
		if cmd.Action == control.RemoteActionForceEnter {
			until = a.ports.Remote().EntryPauseUntil(r.Account)
			if !job.Enabled || until > a.ports.NowMS() || !PositiveFinite(cmd.Entry.Cost) {
				return p, toolErr("validation", "job", "strategy task or account is paused")
			}
		}
		t, ok := JobTarget(cmd, job, until)
		if !ok {
			return p, toolErr("validation", "job", "strategy task state unavailable")
		}
		if cmd.Action == control.RemoteActionForceEnter {
			// The notional is priced with a slippage buffer, and the pair must have a live price to
			// re-check against at dispatch time.
			if a.Real && !PositiveFinite(a.ports.Price(cmd.Job.Pair)) {
				return p, toolErr("validation", "job", "no current price for the pair")
			}
			t.Notional *= 1 + a.Slippage()
		}
		if t.Currency != "" {
			p.Notional[t.Currency] = t.Notional
		}
		p.Targets = append(p.Targets, t)
	}
	return p, nil
}

func JobTarget(cmd control.RemoteCommand, job control.RemoteJobControl, until int64) (Target, bool) {
	value, err := json.Marshal(job)
	if err != nil {
		return Target{}, false
	}
	t := Target{Pair: cmd.Job.Pair, Strategy: cmd.Job.Strategy, Timeframe: cmd.Job.TF,
		State: fmt.Sprintf("%x", sha256.Sum256(value))}
	if cmd.Action == control.RemoteActionForceEnter {
		t.State = fmt.Sprintf("%s/%d", t.State, until)
		t.Currency, t.Notional = "legal", cmd.Entry.Cost
	}
	return t, true
}

func ValidJobParams(params map[string]float64, job control.RemoteJobControl) bool {
	if !job.CanEdit || len(params) == 0 || len(params) > 64 {
		return false
	}
	for name, value := range params {
		i := slices.IndexFunc(job.Params, func(def control.RemoteJobParam) bool { return def.Name == name })
		if i < 0 || math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
		def := job.Params[i]
		if value < def.Min || value > def.Max || def.Integer && value != math.Trunc(value) {
			return false
		}
	}
	return true
}

func (a *Service) approvalCloseTarget(order *ormo.InOutOrder) (Target, bool) {
	if order.ID <= 0 || order.Status >= ormo.InOutStatusFullExit || order.Enter == nil {
		return Target{}, false
	}
	quote := a.ports.OrderQuote(order)
	quantity := order.Enter.Filled
	if order.Exit != nil {
		quantity -= order.Exit.Filled
	}
	if quote == "" || math.IsInf(quantity, 0) || math.IsNaN(quantity) || quantity < 0 {
		return Target{}, false
	}
	notional := 0.0
	if quantity > 0 {
		price := a.ports.PriceSid(int32(order.Sid))
		if !PositiveFinite(price) {
			return Target{}, false
		}
		notional = quantity * price * (1 + a.Slippage())
		if !PositiveFinite(notional) {
			return Target{}, false
		}
	}
	return Target{OrderID: order.ID, Pair: order.Symbol, Strategy: order.Strategy, Timeframe: order.Timeframe,
		Currency: quote, Notional: notional, Quantity: quantity,
		State: fmt.Sprintf("%d/%d/%d/%t/%d/%t", order.TaskID, order.EnterAt, order.Status, order.Short, order.Enter.Status, order.Exit != nil)}, true
}

func TargetWithin(preview, current Target) bool {
	return preview.OrderID == current.OrderID && preview.Pair == current.Pair && preview.Strategy == current.Strategy &&
		preview.Timeframe == current.Timeframe && preview.Currency == current.Currency && preview.State == current.State &&
		current.Notional <= preview.Notional && current.Quantity <= preview.Quantity
}

func PreviewWithin(preview, current Preview) bool {
	if len(preview.Targets) != len(current.Targets) {
		return false
	}
	for i, t := range current.Targets {
		if !TargetWithin(preview.Targets[i], t) {
			return false
		}
	}
	return true
}
