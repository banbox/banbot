package signal

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/internal/publictext"

	"go.uber.org/zap"

	"github.com/banbox/banbot/core"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
)

// tradeAllowed decides whether the intents of spec may leave the runner. The
// answer is conservative: real-money accounts need a valid human-created
// pre-authorization rule (Options.PreAuth; per-intent limits are enforced
// again by the sink), read-only/takeover/no-trade accounts never trade, a
// paused runner (kill switch) never trades, and every account needs a
// confirmed activation when the confirmation policy asks for one.
func (r *Runner) env(act Activation) Env {
	if r.opt.EnvFor != nil {
		return r.opt.EnvFor(act)
	}
	return r.opt.Env
}

// realMoney reports whether trading in env needs the operator's pre-authorization.
func (r *Runner) realMoney(env Env) bool { return env.Real && !(r.opt.Managed && env.Testnet) }

// protective marks an exit or stop on the script's own positions (see Protector): it needs no pre-authorization.
func (r *Runner) tradeAllowed(spec Spec, protective ...bool) (bool, string) {
	why := r.tradeRefusal(spec, protective...)
	return why.code == "", why.text
}

// tradeRefusal is why the script may not trade at all; the zero value when it may.
func (r *Runner) tradeRefusal(spec Spec, protective ...bool) refusal {
	env := r.env(spec.Act)
	if !spec.Act.HasCap(script.CapTrade) {
		return deny("no_trade_capability", "trade capability not granted")
	}
	if env.ReadOnly {
		return deny("read_only_account", "read-only, takeover or no-trade account")
	}
	if r.opt.Paused != nil {
		if why := r.opt.Paused(); why != "" {
			return deny("trade_paused", "script trade is paused: "+why)
		}
	}
	real := r.realMoney(env)
	preAuthorized, summary := false, ""
	if real && len(protective) > 0 && protective[0] {
		preAuthorized, summary = true, "closes or protects the script's own position"
	} else if real {
		if r.opt.PreAuth == nil {
			return deny("no_preauthorization", "trade on a real account needs a pre-authorization rule (not wired)")
		}
		if preAuthorized, summary = r.opt.PreAuth(spec); !preAuthorized {
			return deny("no_preauthorization", "no valid pre-authorization rule for this script version on a real account")
		}
	}
	if r.opt.Intents == nil {
		return deny("no_intent_sink", "no intent sink bound")
	}
	if r.opt.Confirm == nil {
		if !spec.Act.Confirmed {
			return deny("not_confirmed", "activation is not confirmed")
		}
		return refusal{}
	}
	d := r.opt.Confirm(script.Operation{
		Kind: "run_effects", Slot: script.SlotSignal, Capabilities: []script.Capability{script.CapTrade},
		LiveAccount: real, DryRunEnv: env.DryRun, PreAuthorized: preAuthorized, PreAuthSummary: summary,
	})
	if d.Blocked {
		return deny("blocked_by_policy", d.BlockedWhy)
	}
	if d.Required && !spec.Act.Confirmed {
		return deny("not_confirmed", "activation is not confirmed")
	}
	return refusal{}
}

// positions are the open orders spec can see (its account, narrowed by order_filter).
func (r *Runner) positions(ctx context.Context, spec *Spec) ([]script.Position, error) {
	q := r.querier(spec.Act)
	if q == nil {
		return nil, fmt.Errorf("positions are unavailable")
	}
	rows, err := q.Positions(ctx, spec.Act.Account)
	if exacct.DegradedError(err) {
		// the order owner could not be reached: not the rule's fault, so it must not count towards disabling it
		return nil, &script.ScriptError{Kind: "data_missing", Message: "positions are unavailable: " + err.Error(), Retry: true}
	}
	if err != nil {
		return nil, err
	}
	out := make([]script.Position, len(rows))
	for i, row := range rows {
		out[i] = positionOf(row)
	}
	return out, nil
}

// evaluation is the state of one call's effects.
type evaluation struct {
	r     *Runner
	e     *entry
	spec  *Spec
	j     job
	now   int64
	rl    ruleLedger
	fired bool // a notice went out
	ok    bool // nothing failed, so state and kv may be kept
	sent  bool // an entry or exit went out (or would have): its state must not be forgotten
	open  bool // an entry counted as a firing
	seq   int
	taken int
	opens map[string]int // entries of this call per symbol and side
}

// applyEffects delivers the notices and intents of one call. It returns false when an intent did not happen, so
// that the caller drops what the script recorded in state and kv.
func (r *Runner) applyEffects(e *entry, spec *Spec, j job, res *script.Result) bool {
	if res == nil || len(res.Notices) == 0 && len(res.Intents) == 0 {
		return true
	}
	v := &evaluation{r: r, e: e, spec: spec, j: j, now: r.opt.Clock(), ok: true}
	if err := r.opt.Ledger.Load(spec.ID, &v.rl); err != nil {
		log.Warn("script signal: read ledger fail", zap.String("script", spec.ID), zap.Error(err))
		r.recordOnce("ledger|"+spec.ID, spec, Event{Kind: EventFailed, Level: "error", Message: "limits unreadable: " + err.Error(),
			Detail: failureDetail("ledger_unreadable", err)})
		return false // without its limits a script must not act
	}
	v.rl.init(spec.Hash + "|" + strconv.FormatBool(spec.Act.DryRun))
	held := v.rl.held(spec.Act.Limits, j.pair, v.now).text
	v.notices(res.Notices, held)
	for seq, in := range res.Intents {
		if e.ctx.Err() != nil {
			return false
		}
		v.seq = seq
		v.intent(in)
	}
	if v.fired {
		if v.open {
			v.rl.Once, v.rl.Last[j.pair] = true, v.now // the entry already counted this firing
		} else {
			v.rl.fired(spec.Act.Limits, j.pair, v.now)
		}
	}
	if err := r.opt.Ledger.Save(spec.ID, &v.rl); err != nil {
		log.Warn("script signal: save ledger fail", zap.String("script", spec.ID), zap.Error(err))
	}
	return v.ok || v.sent
}

var levelRank = map[string]int{"info": 0, "warn": 1, "error": 2}

func (v *evaluation) notices(list []script.Notice, held string) {
	r, spec, e := v.r, v.spec, v.e
	if len(list) == 0 || !spec.Act.HasCap(script.CapNotify) {
		return
	}
	if held != "" {
		e.suppressed.Add(int64(len(list)))
		return
	}
	symbol := v.j.pair
	level, texts, fields := "info", []string{}, map[string]any{}
	for _, n := range list {
		e.notices.Add(1)
		sym := v.j.pair
		if s, ok := n.Fields["symbol"].(string); ok && s != "" {
			sym = s
		}
		if symbol == "" {
			symbol = sym
		}
		if levelRank[n.Level] > levelRank[level] {
			level = n.Level
		}
		texts = append(texts, n.Message)
		for k, x := range n.Fields {
			fields[k] = x
		}
		if r.opt.Notify == nil {
			continue
		}
		ok, sup := r.thr.allow(spec.ID+"|"+sym, v.now)
		if !ok {
			e.suppressed.Add(1)
			continue
		}
		v.fired = true
		r.deliver(Message{
			Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version, Symbol: sym,
			TimeFrame: v.j.tf, Level: n.Level, Text: n.Message, Fields: n.Fields, Suppressed: sup, TimeMS: v.now,
		})
	}
	if r.opt.Journal == nil {
		return
	}
	// without a cooldown the notify interval still keeps a fast trigger from flooding the journal
	if spec.Act.Limits.CooldownSec == 0 {
		if ok, _ := r.thr.allow(spec.ID+"|"+symbol+"|event", v.now); !ok {
			return
		}
	}
	v.fired = true
	detail := map[string]any{"trigger": string(v.j.kind), "tf": v.j.tf}
	if len(fields) > 0 {
		detail["fields"] = fields
	}
	r.record(spec, Event{Kind: EventNotice, Level: level, Symbol: symbol, Message: strings.Join(texts, "\n"), Detail: detail})
}

func (v *evaluation) detail(in script.Intent) map[string]any {
	d := map[string]any{"action": in.Action, "trigger": string(v.j.kind)}
	for k, x := range in.Args {
		d[k] = x
	}
	if in.Side != "" {
		d["side"] = in.Side
	}
	if in.Tag != "" {
		d["tag"] = in.Tag
	}
	if in.Price > 0 {
		d["price"] = in.Price
	}
	return d
}

func (v *evaluation) event(in script.Intent, kind, level, message string) Event {
	return Event{Kind: kind, Level: level, Symbol: in.Symbol, Message: message, Detail: v.detail(in), OrderID: in.OrderID}
}

// refuse records an intent that policy did not let through.
func (v *evaluation) refuse(in script.Intent, why refusal) { v.block(in, "warn", why) }

// hold refuses an entry the rule's own cooldown or fire limit holds back: the rule working as set, not a fault.
func (v *evaluation) hold(in script.Intent, why refusal) { v.block(in, "info", why) }

func (v *evaluation) block(in script.Intent, level string, why refusal) {
	reason := why.text
	v.ok = false
	v.e.blocked.Add(1)
	if level == "warn" && v.r.onRefused != nil {
		v.r.onRefused(in, reason)
	}
	blocked := v.event(in, EventBlocked, level, reason)
	why.fill(blocked.Detail)
	v.r.recordOnce(fmt.Sprintf("blk|%s|%s|%s|%d|%s", v.spec.ID, in.Action, in.Symbol, in.OrderID, reason), v.spec,
		blocked)
	v.r.sendSystem(v.e, v.spec, v.j, level, "trade intent blocked: "+reason, "blocked")
}

// eventID identifies the trigger for command ids and entry de-duplication: the bar, else the fire time.
func (v *evaluation) eventID() string {
	if v.j.kind == triggerBar {
		return strconv.FormatInt(v.j.open, 10)
	}
	return strconv.FormatInt(v.j.end, 10)
}

// bucket is the period one entry or symbol exit is de-duplicated in: the current bar of the script's timeframe,
// else one minute.
func (v *evaluation) bucket() int64 {
	if v.j.kind == triggerBar {
		return v.j.open
	}
	size := int64(60_000)
	if v.j.tf != "" {
		if ms, err := TFMillis(v.j.tf); err == nil {
			size = ms
		}
	}
	return alignTf(v.j.end, size)
}

func (v *evaluation) intent(in script.Intent) {
	in, pos, ok := v.resolve(in)
	if !ok {
		return
	}
	counted := in.Action == script.ActionEnter || in.OrderID == 0
	if why := v.outOfBounds(in, pos, counted); why.code != "" {
		v.refuse(in, why)
		return
	}
	key, ttl, ok := v.dedupKey(in, pos)
	if !ok || v.rl.done(key, v.now, ttl) {
		return // nothing to change, or already done
	}
	cost, release := 0.0, func() {}
	if in.Action == script.ActionEnter {
		if v.spec.ExitsOnly {
			v.refuse(in, deny("exits_only_version", "the new version was rejected: the previous one only closes and protects"))
			return
		}
		// checked per entry: an earlier one of this call has already fired
		if held := v.rl.held(v.spec.Act.Limits, in.Symbol, v.now); held.code != "" {
			v.hold(in, held)
			return
		}
		cost = v.spec.Act.MaxCost
		if x, ok := number(in.Args["cost"]); ok && x > 0 {
			cost = math.Min(x, cost)
		}
		var why refusal
		if release, why = v.r.reserve(v.spec, cost, v.now); why.code != "" {
			v.refuse(in, why)
			return
		}
	}
	if counted {
		v.taken++
	}
	if v.spec.Act.DryRun {
		v.rehearse(in, pos, key, cost)
		return
	}
	v.submit(in, pos, key, cost, release)
}

// recordEntry counts an entry and writes it down before it is sent, so that neither a crash nor a failing disk can
// send it twice. undo takes it back when the entry was definitely not placed.
func (v *evaluation) recordEntry(in script.Intent, key string) (undo func(), err error) {
	before := v.rl.snapshot()
	v.rl.mark(key, v.now)
	v.rl.fired(v.spec.Act.Limits, in.Symbol, v.now)
	if err = v.r.opt.Ledger.Save(v.spec.ID, &v.rl); err != nil {
		v.rl.restore(before)
		return nil, err
	}
	return func() {
		v.rl.restore(before)
		if serr := v.r.opt.Ledger.Save(v.spec.ID, &v.rl); serr != nil {
			log.Warn("script signal: save ledger fail", zap.String("script", v.spec.ID), zap.Error(serr))
		}
	}, nil
}

// resolve completes an intent with the order it addresses, which must be visible to the script.
func (v *evaluation) resolve(in script.Intent) (script.Intent, *script.Position, bool) {
	if in.OrderID == 0 {
		if in.Symbol == "" {
			in.Symbol = v.j.pair
		}
		return in, nil, true
	}
	list, err := v.r.positions(v.e.ctx, v.spec)
	if err != nil {
		v.refuse(in, deny("positions_unreadable", "cannot read positions: "+err.Error()))
		return in, nil, false
	}
	i := slices.IndexFunc(list, func(p script.Position) bool { return p.ID == in.OrderID })
	if i < 0 {
		v.refuse(in, deny("order_not_visible", "no open order with this id is visible to the script"))
		return in, nil, false
	}
	pos := &list[i]
	if in.Symbol != "" && in.Symbol != pos.Symbol || in.Side != "" && (in.Side == "short") != pos.Short {
		v.refuse(in, deny("order_mismatch", "symbol or side differ from those of the order"))
		return in, nil, false
	}
	in.Symbol, in.Side = pos.Symbol, sideOf(pos.Short)
	return in, pos, true
}

// outOfBounds is why the activation does not allow the intent; the zero value when it does.
func (v *evaluation) outOfBounds(in script.Intent, pos *script.Position, counted bool) refusal {
	act := v.spec.Act
	positionsScope := len(act.Pairs) == 1 && act.Pairs[0] == PairsPositions
	switch {
	case in.Action != script.ActionEnter && in.Action != script.ActionExit && in.Action != script.ActionSetStop:
		return deny("unsupported_action", "unsupported action "+in.Action)
	case in.Action == script.ActionEnter && v.r.opt.Managed && leverageOf(in) > math.Max(1, act.Limits.MaxLeverage):
		return overLimit("max_leverage", fmt.Sprintf("leverage %v exceeds the rule's max_leverage %v", leverageOf(in), math.Max(1, act.Limits.MaxLeverage)),
			"max_leverage", math.Max(1, act.Limits.MaxLeverage), leverageOf(in))
	case in.Action == script.ActionSetStop && pos == nil:
		return deny("stop_needs_order", "set_stop needs an order id")
	case in.Symbol == "":
		return deny("no_symbol", "intent has no symbol")
	case positionsScope && in.Action == script.ActionEnter:
		return deny("positions_scope_no_entry", "a script scoped to $positions cannot open")
	case !positionsScope && len(act.Pairs) > 0 && !contains(act.Pairs, in.Symbol):
		return deny("symbol_outside_pairs", "symbol "+in.Symbol+" is outside the activated pairs")
	case in.Action == script.ActionExit && pos == nil && act.OrderFilter != nil:
		return deny("exit_needs_order_id", "with an order_filter ctx.exit needs an orderId")
	case in.Action == script.ActionEnter && v.r.opt.Managed && (act.Carrier == "" || act.MaxCost <= 0):
		return deny("entry_needs_carrier", "an entry needs a carrier strategy and max_cost")
	case counted && v.taken >= v.r.opt.MaxIntentsPerRun:
		return overLimit("max_intents_per_run", fmt.Sprintf("more than %d intents in one run", v.r.opt.MaxIntentsPerRun),
			"max_intents_per_run", v.r.opt.MaxIntentsPerRun, v.taken+1)
	}
	return refusal{}
}

// leverageOf is the leverage an entry asks for; 0 when it names none.
func leverageOf(in script.Intent) float64 {
	v, _ := number(in.Args["leverage"])
	return v
}

// dedupKey names what the intent does and how long that stays done (0: for good). ok is false for a stop that
// would not tighten: it is left as it is.
func (v *evaluation) dedupKey(in script.Intent, pos *script.Position) (key string, ttl int64, ok bool) {
	dry := v.spec.Act.DryRun
	switch {
	case in.Action == script.ActionSetStop:
		if !tightens(pos.Short, pos.StopPrice, in.Price) || dry && !tightens(pos.Short, v.rl.Stops[orderKey(in.OrderID)], in.Price) {
			return "", 0, false
		}
		return fmt.Sprintf("stop|%d|%g", in.OrderID, in.Price), exitRetryMS, true
	case in.Action == script.ActionEnter:
		if v.opens == nil {
			v.opens = map[string]int{}
		}
		n := v.opens[in.Symbol+"|"+in.Side]
		v.opens[in.Symbol+"|"+in.Side] = n + 1
		return fmt.Sprintf("enter|%s|%s|%d|%d", in.Symbol, in.Side, v.bucket(), n), 0, true
	case pos != nil:
		if !dry {
			ttl = exitRetryMS // still open a minute after the exit was submitted: try again
		}
		return "exit|" + orderKey(in.OrderID), ttl, true
	}
	return fmt.Sprintf("exit|%s|%s|%d", in.Symbol, in.Side, v.bucket()), 0, true
}

// stopMoved records a stop worth reporting.
func (v *evaluation) stopMoved(in script.Intent) bool {
	if !movedEnough(v.rl.Stops[orderKey(in.OrderID)], in.Price) {
		return false
	}
	v.rl.Stops[orderKey(in.OrderID)] = in.Price
	return true
}

// rehearse records what a dry run would have done.
func (v *evaluation) rehearse(in script.Intent, pos *script.Position, key string, cost float64) {
	if v.r.onWould != nil {
		v.r.onWould(in)
	}
	v.rl.mark(key, v.now)
	v.e.intents.Add(1)
	v.sent = v.sent || in.Action != script.ActionSetStop
	kind := EventWouldExit
	switch in.Action {
	case script.ActionEnter:
		kind, v.open = EventWouldEnter, true
		v.rl.fired(v.spec.Act.Limits, in.Symbol, v.now)
	case script.ActionSetStop:
		if !v.stopMoved(in) {
			return
		}
		kind = EventWouldSetStop
	}
	text, price := "dry run: "+in.Action+" "+in.Symbol, in.Price
	if price <= 0 && v.r.opt.Market != nil {
		if t, err := v.r.opt.Market.Ticker(v.e.ctx, script.MarketQuery{Symbol: in.Symbol}); err == nil {
			price = t.Last
		}
	}
	if price > 0 {
		text += " at " + formatPrice(price)
	}
	ev := v.event(in, kind, "info", text)
	if pos != nil {
		ev.SharedLot = pos.SharedLot
	}
	if cost > 0 {
		ev.Detail["cost"] = cost
	}
	v.r.record(v.spec, ev)
}

func (v *evaluation) submit(in script.Intent, pos *script.Position, key string, cost float64, release func()) {
	r, spec := v.r, v.spec
	refused := func(why refusal) {
		release()
		v.refuse(in, why)
	}
	if v.e.ctx.Err() != nil {
		release()
		v.ok = false
		return
	}
	call := IntentCall{
		Script: spec.ID, Hash: spec.Hash, Event: v.eventID(), Seq: v.seq, Symbol: in.Symbol, TimeFrame: v.j.tf,
		Intent: in, Act: spec.Act, Env: r.env(spec.Act), Managed: r.opt.Managed,
	}
	if r.opt.Managed && in.Action == script.ActionSetStop && in.Tag == "" {
		in.Tag, call.Intent.Tag = ruleStopTag, ruleStopTag
	}
	protective := false
	if p, ok := r.opt.Intents.(Protector); ok && in.Action != script.ActionEnter {
		protective = p.Protects(call)
	}
	if why := r.tradeRefusal(*spec, protective); why.code != "" {
		refused(why)
		return
	}
	entry := in.Action == script.ActionEnter
	undo, guard := func() {}, ""
	if entry {
		var err error
		if undo, err = v.recordEntry(in, key); err != nil {
			refused(deny("limits_unwritable", "limits unwritable: "+err.Error()))
			return
		}
		guard = r.guardEntry(spec, call, v.now) // before sending: the stop is watched even if we die now
	} else if pos != nil {
		// before sending: the order may close before this returns
		r.ownOrder(spec, pos.ID, pos.SharedLot, pos.Symbol, cmp.Or(in.Tag, core.ExitTagUserExit), v.now)
	}
	res, err := r.opt.Intents.SubmitIntent(v.e.ctx, call)
	if err == nil && entry && !res.Submitted {
		err = fmt.Errorf("the entry was not submitted")
	}
	if err != nil && !(entry && res.Submitted) {
		undo()
		release()
		r.dropGuard(guard)
		v.failed(in, call.CommandID(), err)
		return
	}
	v.e.intents.Add(1)
	v.sent = v.sent || in.Action != script.ActionSetStop
	var orderID int64
	lot := ""
	if len(res.OrderIDs) > 0 {
		orderID = res.OrderIDs[0]
	}
	if len(res.SharedLots) > 0 {
		lot = res.SharedLots[0]
	}
	if pos != nil {
		orderID, lot = pos.ID, pos.SharedLot
	}
	if entry {
		v.open = true
		if orderID != 0 {
			v.rl.opened(orderID, v.now)
			r.guardOrderID(guard, orderID)
		}
		r.ownOrder(spec, orderID, lot, in.Symbol, "", v.now)
		if err != nil {
			// The engine took the entry and then reported a failure: it stays recorded and is not sent again.
			v.failed(in, call.CommandID(), err)
			return
		}
	} else {
		v.rl.mark(key, v.now)
	}
	if in.Action == script.ActionSetStop && !v.stopMoved(in) {
		return
	}
	ev := v.event(in, EventSubmitted, "info", in.Action+" "+in.Symbol)
	ev.SharedLot = lot
	if cost > 0 {
		ev.Detail["cost"] = cost
	}
	if len(res.OrderIDs) > 0 {
		ev.Detail["order_ids"] = res.OrderIDs
	}
	if ev.OrderID == 0 {
		ev.OrderID = orderID
	}
	r.record(spec, ev)
}

func (v *evaluation) failed(in script.Intent, commandID string, err error) {
	r, spec := v.r, v.spec
	v.e.blocked.Add(1)
	log.Warn("script signal: submit intent fail", zap.String("script", spec.ID), zap.String("id", commandID), zap.Error(err))
	failed := v.event(in, EventFailed, "error", err.Error())
	failed.Detail["code"], failed.Detail["error"] = intentCode(err), err.Error()
	r.recordOnce(fmt.Sprintf("sub|%s|%s|%s|%d|%s", spec.ID, in.Action, in.Symbol, in.OrderID, err.Error()), spec, failed)
	r.sendSystem(v.e, spec, v.j, "warn", "trade intent rejected: "+err.Error(), "blocked")
	// A refused stop does not drop the state: the script asks again on the next trigger, and what it tracks
	// (a high-water mark) must not be lost meanwhile.
	if in.Action != script.ActionSetStop {
		v.ok = false
	}
}

func orderKey(id int64) string { return strconv.FormatInt(id, 10) }

func sideOf(short bool) string {
	if short {
		return "short"
	}
	return "long"
}

// tightens reports whether moving a stop from cur (0: none) to next reduces the risk.
func tightens(short bool, cur, next float64) bool {
	if cur <= 0 {
		return true
	}
	if short {
		return next < cur
	}
	return next > cur
}

// movedEnough limits stop events to moves of at least 0.1%.
func movedEnough(last, next float64) bool { return last <= 0 || math.Abs(next-last) >= last*0.001 }

// reserve counts an entry against the per-account daily limits.
func (r *Runner) reserve(spec *Spec, cost float64, now int64) (release func(), refused refusal) {
	release = func() {}
	r.lmu.Lock()
	limits := r.opt.AccountLimits
	r.lmu.Unlock()
	if limits == nil {
		return release, refusal{}
	}
	lim := *limits
	maxCost := spec.Act.MaxCost
	for _, e := range r.list() {
		if s := e.spec.Load(); s != nil && s.Act.Account == spec.Act.Account {
			maxCost = math.Max(maxCost, s.Act.MaxCost)
		}
	}
	id := accountLedgerID
	if spec.Act.DryRun {
		id += ".dry" // rehearsals never use up the quota of real orders
	}
	r.lmu.Lock()
	defer r.lmu.Unlock()
	var a accountLedger
	if err := r.opt.Ledger.Load(id, &a); err != nil {
		return release, deny("limits_unreadable", "account limits unreadable: "+err.Error())
	}
	if why := a.reserve(lim, maxCost, cost, now); why.code != "" {
		return release, why
	}
	if err := r.opt.Ledger.Save(id, &a); err != nil {
		return release, deny("limits_unwritable", "account limits unwritable: "+err.Error())
	}
	return func() {
		r.lmu.Lock()
		defer r.lmu.Unlock()
		var cur accountLedger
		if r.opt.Ledger.Load(id, &cur) == nil {
			cur.release(cost)
			_ = r.opt.Ledger.Save(id, &cur)
		}
	}, refusal{}
}

// record appends one event of spec to the journal.
func (r *Runner) record(spec *Spec, ev Event) {
	if r.opt.Journal == nil {
		return
	}
	ev.TS, ev.Rule, ev.Version, ev.Hash, ev.Account = r.opt.Clock(), spec.ID, spec.Meta.Version, spec.Hash, spec.Act.Account
	if _, err := r.opt.Journal.Append(publicEvent(ev)); err != nil {
		log.Error("script signal: append event fail", zap.String("script", spec.ID), zap.String("kind", ev.Kind), zap.Error(err))
	}
}

const eventRepeatMS = 600_000

// recordOnce records ev unless the same key was recorded within ten minutes.
func (r *Runner) recordOnce(key string, spec *Spec, ev Event) {
	now := r.opt.Clock()
	r.lmu.Lock()
	last, ok := r.recent[key]
	if !ok || now-last >= eventRepeatMS {
		if len(r.recent) > 1000 {
			clear(r.recent)
		}
		r.recent[key] = now
	}
	r.lmu.Unlock()
	if !ok || now-last >= eventRepeatMS {
		r.record(spec, ev)
	}
}

func (r *Runner) setAccountLimits(lim AccountLimits) {
	r.lmu.Lock()
	defer r.lmu.Unlock()
	r.opt.AccountLimits = &lim
}

func contains(list []string, s string) bool { return slices.Contains(list, s) }

func (r *Runner) deliver(m Message) {
	if r.opt.Notify != nil {
		m.Text, m.Fields = publictext.Text(m.Text), publictext.Map(m.Fields)
		r.opt.Notify(m)
	}
}

// sendSystem emits a runner-originated notice (failure, blocked intent) under
// its own throttle key so it cannot starve or be starved by script notices.
func (r *Runner) sendSystem(e *entry, spec *Spec, j job, level, text, kind string) {
	now := r.opt.Clock()
	ok, sup := r.thr.allow(spec.ID+"|"+j.pair+"|"+kind, now)
	if !ok {
		e.suppressed.Add(1)
		return
	}
	r.deliver(Message{
		Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version, Symbol: j.pair, TimeFrame: j.tf,
		Level: level, Text: text, Suppressed: sup, TimeMS: now,
	})
}
