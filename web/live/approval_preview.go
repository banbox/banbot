package live

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
)

func (h *apiHandlers) readApprovalPreview(r approvalRecord) (approvalPreview, *mcp.ToolError) {
	p := approvalPreview{Parameters: r.Command, Targets: []approvalTarget{}, Notional: map[string]float64{}}
	cmd := r.command()
	if !h.remote.CanOperate(r.Account) {
		return p, liveToolError("authorization", "account", "account cannot operate")
	}
	switch cmd.Action {
	case biz.RemoteActionCloseOrder:
		orders, lock := h.openOrders(r.Account)
		if lock == nil {
			return p, liveToolError("execution", "account", "runtime orders unavailable")
		}
		lock.Lock()
		defer lock.Unlock()
		for _, order := range orders {
			if order == nil || order.IOrder == nil || order.Status >= ormo.InOutStatusFullExit || !cmd.All && order.ID != cmd.OrderID {
				continue
			}
			t, ok := h.approvalCloseTarget(order)
			if !ok || len(p.Targets) == approvalMaxTargets {
				return p, liveToolError("validation", "orders", "close targets cannot be priced or exceed the preview limit")
			}
			p.Targets = append(p.Targets, t)
			p.Notional[t.Currency] += t.Notional
		}
		if len(p.Targets) == 0 {
			return p, liveToolError("validation", "orders", "no eligible open orders")
		}
		slices.SortFunc(p.Targets, func(a, b approvalTarget) int { return cmp.Compare(a.OrderID, b.OrderID) })
	case biz.RemoteActionSetEntryPause:
		p.Targets = append(p.Targets, approvalTarget{State: fmt.Sprintf("%d", h.remote.EntryPauseUntil(r.Account))})
	default:
		job, ok := h.remote.MCPApprovalJobState(r.Account, cmd.Job)
		if !ok || cmd.Action == biz.RemoteActionSetJobEnabled && !job.CanToggle ||
			cmd.Action == biz.RemoteActionSetJobParams && !validJobApprovalParams(cmd.Params, job) {
			return p, liveToolError("validation", "job", "strategy task or parameters unavailable")
		}
		until := int64(0)
		if cmd.Action == biz.RemoteActionForceEnter {
			until = h.remote.EntryPauseUntil(r.Account)
			if !job.Enabled || until > h.nowMS() || !positiveFinite(cmd.Entry.Cost) {
				return p, liveToolError("validation", "job", "strategy task or account is paused")
			}
		}
		t, ok := approvalJobTarget(cmd, job, until)
		if !ok {
			return p, liveToolError("validation", "job", "strategy task state unavailable")
		}
		if cmd.Action == biz.RemoteActionForceEnter {
			// The notional is priced with a slippage buffer, and the pair must have a live price to
			// re-check against at dispatch time.
			if h.approvals != nil && h.approvals.real && !positiveFinite(h.price(cmd.Job.Pair)) {
				return p, liveToolError("validation", "job", "no current price for the pair")
			}
			t.Notional *= 1 + h.approvalSlippage()
		}
		if t.Currency != "" {
			p.Notional[t.Currency] = t.Notional
		}
		p.Targets = append(p.Targets, t)
	}
	return p, nil
}

func approvalJobTarget(cmd biz.RemoteCommand, job biz.RemoteJobControl, until int64) (approvalTarget, bool) {
	value, err := json.Marshal(job)
	if err != nil {
		return approvalTarget{}, false
	}
	t := approvalTarget{Pair: cmd.Job.Pair, Strategy: cmd.Job.Strategy, Timeframe: cmd.Job.TF,
		State: fmt.Sprintf("%x", sha256.Sum256(value))}
	if cmd.Action == biz.RemoteActionForceEnter {
		t.State = fmt.Sprintf("%s/%d", t.State, until)
		t.Currency, t.Notional = "legal", cmd.Entry.Cost
	}
	return t, true
}

func validJobApprovalParams(params map[string]float64, job biz.RemoteJobControl) bool {
	if !job.CanEdit || len(params) == 0 || len(params) > 64 {
		return false
	}
	for name, value := range params {
		i := slices.IndexFunc(job.Params, func(def biz.RemoteJobParam) bool { return def.Name == name })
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

// orderQuote reads the quote currency of an order's instrument from the runtime catalog.
func (h *apiHandlers) orderQuote(order *ormo.InOutOrder) string {
	if ins := h.deps.Symbols.BySID(int32(order.Sid)); ins != nil && ins.Symbol == order.Symbol {
		return ins.Quote
	}
	if ins, _ := h.deps.Symbols.Resolve(order.Symbol); ins != nil {
		return ins.Quote
	}
	return ""
}

func (h *apiHandlers) approvalCloseTarget(order *ormo.InOutOrder) (approvalTarget, bool) {
	if order.ID <= 0 || order.Status >= ormo.InOutStatusFullExit || order.Enter == nil {
		return approvalTarget{}, false
	}
	quote := h.orderQuote(order)
	quantity := order.Enter.Filled
	if order.Exit != nil {
		quantity -= order.Exit.Filled
	}
	if quote == "" || math.IsInf(quantity, 0) || math.IsNaN(quantity) || quantity < 0 {
		return approvalTarget{}, false
	}
	notional := 0.0
	if quantity > 0 {
		price := h.priceSid(int32(order.Sid))
		if !positiveFinite(price) {
			return approvalTarget{}, false
		}
		notional = quantity * price * (1 + h.approvalSlippage())
		if !positiveFinite(notional) {
			return approvalTarget{}, false
		}
	}
	return approvalTarget{OrderID: order.ID, Pair: order.Symbol, Strategy: order.Strategy, Timeframe: order.Timeframe,
		Currency: quote, Notional: notional, Quantity: quantity,
		State: fmt.Sprintf("%d/%d/%d/%t/%d/%t", order.TaskID, order.EnterAt, order.Status, order.Short, order.Enter.Status, order.Exit != nil)}, true
}

func approvalTargetWithin(preview, current approvalTarget) bool {
	return preview.OrderID == current.OrderID && preview.Pair == current.Pair && preview.Strategy == current.Strategy &&
		preview.Timeframe == current.Timeframe && preview.Currency == current.Currency && preview.State == current.State &&
		current.Notional <= preview.Notional && current.Quantity <= preview.Quantity
}

func approvalPreviewWithin(preview, current approvalPreview) bool {
	if len(preview.Targets) != len(current.Targets) {
		return false
	}
	for i, t := range current.Targets {
		if !approvalTargetWithin(preview.Targets[i], t) {
			return false
		}
	}
	return true
}
