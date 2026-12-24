package signal

import (
	"fmt"
	"slices"
	"strconv"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// What a rule put on an order outlives the call, the rule and the process: a stop stays on the order after the rule
// is disabled. The ledger remembers which rule did what, so that the close it causes is recorded with its result.

const (
	outcomeLedgerID = "account.outcomes" // rule names cannot contain a dot
	outcomeKeepMS   = 90 * 86400_000
	// ruleStopTag is the exit tag of a stop a rule sets without naming one.
	ruleStopTag = "script_stop"
	guardTag    = "stop_guard"
)

// entryExitTags are the exits the protections of an entry end in (stops and take profits without a tag of their own).
var entryExitTags = []string{core.ExitTagStopLoss, core.ExitTagSLTake, core.ExitTagTakeProfit, core.ExitTagTrailingStop, guardTag}

type ruleOrder struct {
	OrderID int64  `json:"order_id,omitempty"`
	Lot     string `json:"lot,omitempty"`
	Symbol  string `json:"symbol"`
	At      int64  `json:"at"`
	// By names the rule behind each way the order may close: an exit tag, or "" for the entry's own protections.
	By map[string]guardSpec `json:"by"`
}

func (o *ruleOrder) same(id int64, lot string) bool {
	return lot != "" && o.Lot == lot || id != 0 && o.OrderID == id
}

func (r *Runner) editOutcomes(change func([]*ruleOrder) []*ruleOrder) {
	r.lmu.Lock()
	defer r.lmu.Unlock()
	var list []*ruleOrder
	err := r.opt.Ledger.Load(outcomeLedgerID, &list)
	if err == nil {
		err = r.opt.Ledger.Save(outcomeLedgerID, change(list))
	}
	if err != nil {
		log.Error("script signal: update order outcomes fail", zap.Error(err))
	}
}

// ownOrder remembers that spec made the order able to close with tag ("" for the protections of its entry).
func (r *Runner) ownOrder(spec *Spec, id int64, lot, symbol, tag string, now int64) {
	if !r.opt.Managed || id == 0 && lot == "" {
		return
	}
	by := guardSpec{spec.ID, spec.Hash, spec.Meta.Version, spec.Act}
	r.editOutcomes(func(list []*ruleOrder) []*ruleOrder {
		list = slices.DeleteFunc(list, func(o *ruleOrder) bool { return now-o.At > outcomeKeepMS })
		i := slices.IndexFunc(list, func(o *ruleOrder) bool { return o.same(id, lot) })
		if i < 0 {
			i, list = len(list), append(list, &ruleOrder{OrderID: id, Lot: lot, Symbol: symbol, By: map[string]guardSpec{}})
		}
		o := list[i]
		o.At, o.By[tag] = now, by
		if o.Lot == "" {
			o.Lot = lot
		}
		return list
	})
}

// noteClosed records the close of an order when a rule, or the stop guard, is what closed it.
func (r *Runner) noteClosed(ev OrderEvent) {
	od := ev.Order
	var by guardSpec
	found := false
	r.editOutcomes(func(list []*ruleOrder) []*ruleOrder {
		i := slices.IndexFunc(list, func(o *ruleOrder) bool { return o.same(od.ID, od.SharedLot) })
		if i < 0 {
			return list
		}
		if by, found = list[i].By[ev.ExitTag]; !found && slices.Contains(entryExitTags, ev.ExitTag) {
			by, found = list[i].By[""]
		}
		if !found {
			return list // closed for another reason; old entries are pruned by age
		}
		return slices.Delete(list, i, i+1)
	})
	if !found {
		return
	}
	spec := &Spec{ID: by.ID, Hash: by.Hash, Meta: script.Meta{Name: by.ID, Version: by.Version}, Act: by.Act}
	side := sideOf(od.Short)
	text := fmt.Sprintf("closed %s %s #%d (%s)", od.Symbol, side, od.ID, ev.ExitTag)
	detail := map[string]any{"reason": ev.ExitTag, "side": side, "profit": od.Profit}
	if ev.ExitPrice > 0 {
		text += " at " + formatPrice(ev.ExitPrice)
		detail["exit_price"] = ev.ExitPrice
	}
	text += ": result " + strconv.FormatFloat(od.Profit, 'f', -1, 64)
	if od.ProfitRate != nil {
		text += fmt.Sprintf(" (%.2f%%)", *od.ProfitRate*100)
		detail["profit_rate"] = *od.ProfitRate
	}
	r.record(spec, Event{Kind: EventClosed, Level: "warn", Symbol: od.Symbol, OrderID: od.ID, SharedLot: od.SharedLot,
		Message: text, Detail: detail})
	r.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
		Symbol: od.Symbol, Level: "warn", Text: text, TimeMS: r.opt.Clock()})
}

// OnStopEditFailed records a stop or take-profit change that was not applied in the journal of every rule that
// owns the order. It never blocks: the order manager reports it while holding its own lock.
func (r *Runner) OnStopEditFailed(account string, failure core.StopEditFailure) {
	orderID := failure.OrderID
	if !r.opt.Managed || orderID == 0 {
		return
	}
	r.spawn(func() {
		var symbol, lot string
		var owners []guardSpec
		r.editOutcomes(func(list []*ruleOrder) []*ruleOrder {
			if i := slices.IndexFunc(list, func(o *ruleOrder) bool { return o.OrderID == orderID }); i >= 0 {
				symbol, lot = list[i].Symbol, list[i].Lot
				for _, by := range list[i].By {
					if by.Act.Account == account && !slices.ContainsFunc(owners, func(g guardSpec) bool { return g.ID == by.ID }) {
						owners = append(owners, by)
					}
				}
			}
			return list
		})
		for _, by := range owners {
			spec := &Spec{ID: by.ID, Hash: by.Hash, Meta: script.Meta{Name: by.ID, Version: by.Version}, Act: by.Act}
			text := fmt.Sprintf("%s #%d: a stop/take-profit change was not applied; the previous protection stays", symbol, orderID)
			r.record(spec, Event{Kind: EventStopEditFailed, Level: "error", Symbol: symbol, OrderID: orderID, SharedLot: lot,
				Message: text, Detail: map[string]any{"reason": failure.Reason, "action": failure.Action,
					"protective": failure.Protective, "correlation_id": failure.CorrelationID}})
			r.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
				Symbol: symbol, Level: "error", Text: text, TimeMS: r.opt.Clock()})
		}
	})
}

func formatPrice(v float64) string { return strconv.FormatFloat(v, 'g', 10, 64) }
