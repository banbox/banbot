package signal

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The stop guard. An entry that asked for a stop must not stay open without one: after the fill the guard checks
// that the order carries a stop, sets it again when it does not, and closes the order when that keeps failing. It
// also closes an order whose price stayed beyond its stop, which is what a refused stop exit looks like. Guards
// are persisted and outlive the script that opened the order.

const (
	guardEveryMS   = 1000
	guardRetryMS   = 2000
	guardCloseMS   = 10_000
	guardStopTries = 3
	guardWaitMS    = 900_000 // an entry that never shows up is forgotten
	guardBreachMS  = 60_000  // how long the price may stay beyond the stop before the order is closed
	guardBreachPct = 0.003
)

type stopGuard struct {
	Spec    guardSpec `json:"spec"`
	Symbol  string    `json:"symbol"`
	Side    string    `json:"side"`
	Since   int64     `json:"since"`
	Stop    float64   `json:"stop,omitempty"`     // price asked for
	StopPct float64   `json:"stop_pct,omitempty"` // or distance from the entry price
	OrderID int64     `json:"order_id,omitempty"` // the order of the entry once known; never adopted by likeness
	// the entry command, to ask the sink for its order
	Event string `json:"event,omitempty"`
	Seq   int    `json:"seq,omitempty"`
	// per order
	Orders map[string]*guardOrder `json:"orders,omitempty"`
}

type guardSpec struct {
	ID      string     `json:"id"`
	Hash    string     `json:"hash"`
	Version int        `json:"version"`
	Act     Activation `json:"activation"`
}

type guardOrder struct {
	Tries    int   `json:"tries,omitempty"`
	Next     int64 `json:"next,omitempty"`
	BreachAt int64 `json:"breach_at,omitempty"`
}

func (g *stopGuard) spec() *Spec {
	return &Spec{ID: g.Spec.ID, Hash: g.Spec.Hash, Meta: script.Meta{Name: g.Spec.ID, Version: g.Spec.Version}, Act: g.Spec.Act}
}

// guardEntry remembers an entry that carries a stop and returns the key of its guard ("" when there is none). It is
// written before the entry is sent.
func (r *Runner) guardEntry(spec *Spec, call IntentCall, now int64) string {
	stop, _ := number(call.Intent.Args["stopLoss"])
	pct, _ := number(call.Intent.Args["stopLossPct"])
	if stop <= 0 && pct <= 0 {
		return ""
	}
	g := &stopGuard{Spec: guardSpec{spec.ID, spec.Hash, spec.Meta.Version, spec.Act}, Symbol: call.Symbol, Side: call.Intent.Side,
		Since: now, Stop: stop, StopPct: pct, Event: call.Event, Seq: call.Seq}
	r.lmu.Lock()
	defer r.lmu.Unlock()
	list, err := r.loadGuards()
	if err == nil {
		err = r.opt.Ledger.Save(guardLedgerID, append(list, g))
	}
	if err != nil {
		log.Error("script signal: cannot guard the stop of an entry", zap.String("script", spec.ID), zap.Error(err))
		r.record(spec, Event{Kind: EventFailed, Level: "error", Symbol: call.Symbol, Message: "stop guard unavailable: " + err.Error(),
			Detail: failureDetail("stop_guard_unavailable", err)})
		return ""
	}
	return g.key()
}

// key identifies a guard.
func (g *stopGuard) key() string {
	return fmt.Sprintf("%s|%s|%s|%d|%s|%d", g.Spec.ID, g.Spec.Hash, g.Event, g.Seq, g.Symbol, g.Since)
}

// command is the entry command of the guard, as far as its identity goes.
func (g *stopGuard) command(managed bool) IntentCall {
	return IntentCall{Script: g.Spec.ID, Hash: g.Spec.Hash, Event: g.Event, Seq: g.Seq, Symbol: g.Symbol,
		Intent: script.Intent{Action: script.ActionEnter, Symbol: g.Symbol, Side: g.Side}, Act: g.Spec.Act, Managed: managed}
}

func (r *Runner) editGuards(change func([]*stopGuard) []*stopGuard) {
	r.lmu.Lock()
	defer r.lmu.Unlock()
	list, err := r.loadGuards()
	if err == nil {
		err = r.opt.Ledger.Save(guardLedgerID, change(list))
	}
	if err != nil {
		log.Error("script signal: update stop guards fail", zap.Error(err))
	}
}

// dropGuard forgets the guard of an entry that was not placed.
func (r *Runner) dropGuard(key string) {
	if key != "" {
		r.editGuards(func(list []*stopGuard) []*stopGuard {
			return slices.DeleteFunc(list, func(g *stopGuard) bool { return g.key() == key })
		})
	}
}

// guardOrderID names the order of a guarded entry.
func (r *Runner) guardOrderID(key string, id int64) {
	if key != "" {
		r.editGuards(func(list []*stopGuard) []*stopGuard {
			for _, g := range list {
				if g.key() == key {
					g.OrderID = id
				}
			}
			return list
		})
	}
}

func (r *Runner) loadGuards() ([]*stopGuard, error) {
	var list []*stopGuard
	err := r.opt.Ledger.Load(guardLedgerID, &list)
	return list, err
}

func (r *Runner) checkGuardsAsync(now int64) {
	if now < r.nextGuard.Load() || !r.guardBusy.CompareAndSwap(false, true) {
		return
	}
	r.nextGuard.Store(now + guardEveryMS)
	r.spawn(func() {
		defer r.guardBusy.Store(false)
		r.checkGuards(r.ctx, now)
	})
}

// checkGuards runs one round of the stop guard.
func (r *Runner) checkGuards(ctx context.Context, now int64) {
	r.lmu.Lock()
	list, err := r.loadGuards()
	r.lmu.Unlock()
	if err != nil || len(list) == 0 {
		if err != nil {
			log.Error("script signal: read stop guards fail", zap.Error(err))
		}
		return
	}
	drop, checked := map[string]bool{}, map[string]*stopGuard{}
	for _, g := range list {
		if r.checkGuard(ctx, g, now) {
			drop[g.key()] = true
		}
		checked[g.key()] = g
	}
	r.lmu.Lock()
	defer r.lmu.Unlock()
	cur, err := r.loadGuards() // entries submitted or withdrawn meanwhile
	if err != nil {
		return
	}
	var keep []*stopGuard
	for _, g := range cur {
		if drop[g.key()] {
			continue
		}
		if old := checked[g.key()]; old != nil {
			if old.OrderID == 0 {
				old.OrderID = g.OrderID
			}
			g = old
		}
		keep = append(keep, g)
	}
	if err := r.opt.Ledger.Save(guardLedgerID, keep); err != nil {
		log.Error("script signal: save stop guards fail", zap.Error(err))
	}
}

// checkGuard reports whether g is finished.
func (r *Runner) checkGuard(ctx context.Context, g *stopGuard, now int64) bool {
	spec := g.spec()
	if g.OrderID == 0 {
		if res, ok := r.opt.Intents.(EntryResolver); ok {
			if id, lot, found := res.EntryOrder(g.command(r.opt.Managed)); found {
				g.OrderID = id
				r.ownOrder(spec, id, lot, g.Symbol, "", now)
			}
		}
	}
	if g.OrderID == 0 {
		// Never adopt an order by likeness: it may be someone else's.
		if now-g.Since > guardWaitMS {
			r.record(spec, Event{Kind: EventFailed, Level: "error", Symbol: g.Symbol,
				Message: "the order of an entry could not be identified: check that its position has a stop",
				Detail:  map[string]any{"code": "stop_guard_order_unknown"}})
			return true
		}
		return false
	}
	unfiltered := spec.Act
	unfiltered.OrderFilter = nil
	list, err := r.positions(ctx, &Spec{ID: spec.ID, Act: unfiltered})
	if err != nil {
		if r.stopping(err) {
			return false
		}
		r.recordOnce("guard|"+spec.ID, spec, Event{Kind: EventFailed, Level: "error", Symbol: g.Symbol,
			Message: "stop guard cannot read positions: " + err.Error(),
			Detail:  failureDetail("stop_guard_positions_unreadable", err)})
		return false
	}
	list = slices.DeleteFunc(list, func(p script.Position) bool {
		return p.ID != g.OrderID || p.Symbol != g.Symbol || sideOf(p.Short) != g.Side || p.Strategy != g.Spec.Act.Carrier
	})
	if len(list) == 0 {
		return len(g.Orders) > 0 || now-g.Since > guardWaitMS // closed, or never opened
	}
	if r.opt.Paused != nil {
		if why := r.opt.Paused(); why != "" {
			r.recordOnce("guardpause|"+spec.ID, spec, Event{Kind: EventBlocked, Level: "error", Symbol: g.Symbol,
				Message: "stop guard suspended, check the position's stop: " + why,
				Detail:  map[string]any{"code": "stop_guard_suspended", "error": why}})
			return false
		}
	}
	if g.Orders == nil {
		g.Orders = map[string]*guardOrder{}
	}
	for _, p := range list {
		if p.ProfitRate == nil {
			continue // not filled yet
		}
		o := g.Orders[orderKey(p.ID)]
		if o == nil {
			o = &guardOrder{}
			g.Orders[orderKey(p.ID)] = o
			r.ownOrder(spec, p.ID, p.SharedLot, p.Symbol, "", now) // its lot is known now
		}
		if p.StopPrice <= 0 {
			r.guardUnprotected(ctx, g, spec, p, o, now)
		} else {
			r.guardBreach(ctx, g, spec, p, o, now)
		}
	}
	return false
}

func (g *stopGuard) wanted(p script.Position) float64 {
	if g.Stop > 0 {
		return g.Stop
	}
	dir := 1.0
	if p.Short {
		dir = -1
	}
	return p.EnterPrice * (1 - dir*g.StopPct)
}

func (r *Runner) guardIntent(ctx context.Context, g *stopGuard, spec *Spec, p script.Position, in script.Intent, now int64) error {
	if r.opt.Intents == nil {
		return fmt.Errorf("no intent sink bound")
	}
	in.Symbol, in.Side, in.OrderID, in.Tag = p.Symbol, sideOf(p.Short), p.ID, guardTag
	r.ownOrder(spec, p.ID, p.SharedLot, p.Symbol, guardTag, now)
	act := spec.Act
	_, err := r.opt.Intents.SubmitIntent(ctx, IntentCall{Script: spec.ID, Hash: spec.Hash, Event: "guard" + strconv.FormatInt(now, 10),
		Symbol: p.Symbol, Intent: in, Act: act, Env: r.env(act), Managed: r.opt.Managed})
	ev := Event{Kind: EventSubmitted, Level: "warn", Symbol: p.Symbol, OrderID: p.ID, SharedLot: p.SharedLot, Message: "stop guard: " + in.Action,
		Detail: map[string]any{"action": in.Action, "guard": true}}
	if in.Price > 0 {
		ev.Detail["price"] = in.Price
	}
	if err != nil {
		ev.Kind, ev.Level, ev.Message = EventFailed, "error", "stop guard: "+in.Action+" failed: "+err.Error()
	}
	r.record(spec, ev)
	return err
}

func (r *Runner) guardUnprotected(ctx context.Context, g *stopGuard, spec *Spec, p script.Position, o *guardOrder, now int64) {
	if now < o.Next {
		return
	}
	if o.Tries < guardStopTries {
		o.Tries++
		o.Next = now + guardRetryMS
		_ = r.guardIntent(ctx, g, spec, p, script.Intent{Action: script.ActionSetStop, Price: g.wanted(p)}, now)
		return
	}
	o.Next = now + guardCloseMS
	r.guardClose(ctx, g, spec, p, "no stop could be set on the order, closing it", now)
}

func (r *Runner) guardBreach(ctx context.Context, g *stopGuard, spec *Spec, p script.Position, o *guardOrder, now int64) {
	if r.opt.Market == nil {
		return
	}
	t, err := r.opt.Market.Ticker(ctx, script.MarketQuery{Symbol: p.Symbol})
	if err != nil || t.Last <= 0 {
		return
	}
	beyond := t.Last < p.StopPrice*(1-guardBreachPct)
	if p.Short {
		beyond = t.Last > p.StopPrice*(1+guardBreachPct)
	}
	switch {
	case !beyond:
		o.BreachAt = 0
	case o.BreachAt == 0:
		o.BreachAt = now
	case now-o.BreachAt >= guardBreachMS && now >= o.Next:
		o.Next = now + guardCloseMS
		r.guardClose(ctx, g, spec, p, "the price is beyond the stop and the order is still open, closing it", now)
	}
}

func (r *Runner) guardClose(ctx context.Context, g *stopGuard, spec *Spec, p script.Position, why string, now int64) {
	r.record(spec, Event{Kind: EventState, Level: "error", Symbol: p.Symbol, OrderID: p.ID, SharedLot: p.SharedLot, Message: why,
		Detail: map[string]any{"state": "guard_closing", "stop": g.wanted(p)}})
	r.deliver(Message{Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version,
		Symbol: p.Symbol, Level: "error", Text: why, TimeMS: now})
	_ = r.guardIntent(ctx, g, spec, p, script.Intent{Action: script.ActionExit}, now)
}
