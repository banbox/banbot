package scriptsignal

import (
	"fmt"
	"strconv"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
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

func (r *Runner) tradeAllowed(spec Spec) (bool, string) {
	env := r.env(spec.Act)
	if !spec.Act.HasCap(script.CapTrade) {
		return false, "trade capability not granted"
	}
	if env.ReadOnly {
		return false, "read-only, takeover or no-trade account"
	}
	if r.opt.Paused != nil {
		if why := r.opt.Paused(); why != "" {
			return false, "script trade is paused: " + why
		}
	}
	preAuthorized, summary := false, ""
	if env.Real {
		if r.opt.PreAuth == nil {
			return false, "trade on a real account needs a pre-authorization rule (not wired)"
		}
		if preAuthorized, summary = r.opt.PreAuth(spec); !preAuthorized {
			return false, "no valid pre-authorization rule for this script version on a real account"
		}
	}
	if r.opt.Intents == nil {
		return false, "no intent sink bound"
	}
	if r.opt.Confirm == nil {
		if !spec.Act.Confirmed {
			return false, "activation is not confirmed"
		}
		return true, ""
	}
	d := r.opt.Confirm(script.Operation{
		Kind: "run_effects", Slot: script.SlotSignal, Capabilities: []script.Capability{script.CapTrade},
		LiveAccount: env.Real, DryRunEnv: env.DryRun, PreAuthorized: preAuthorized, PreAuthSummary: summary,
	})
	if d.Blocked {
		return false, d.BlockedWhy
	}
	if d.Required && !spec.Act.Confirmed {
		return false, "activation is not confirmed"
	}
	return true, ""
}

func (r *Runner) applyEffects(e *entry, spec *Spec, j job, res *script.Result) {
	if res == nil {
		return
	}
	now := r.opt.Clock()
	if spec.Act.HasCap(script.CapNotify) {
		for _, n := range res.Notices {
			e.notices.Add(1)
			sym := j.pair
			if s, ok := n.Fields["symbol"].(string); ok && s != "" {
				sym = s
			}
			ok, sup := r.thr.allow(spec.ID+"|"+sym, now)
			if !ok {
				e.suppressed.Add(1)
				continue
			}
			r.deliver(Message{
				Account: spec.Act.Account, Script: spec.ID, Hash: spec.Hash, Version: spec.Meta.Version, Symbol: sym, TimeFrame: j.tf,
				Level: n.Level, Text: n.Message, Fields: n.Fields, Suppressed: sup, TimeMS: now,
			})
		}
	}
	if len(res.Intents) == 0 {
		return
	}
	allowed, why := r.tradeAllowed(*spec)
	event := strconv.FormatInt(j.end, 10)
	if j.kind == triggerBar {
		event = strconv.FormatInt(j.open, 10)
	}
	taken := 0
	for seq, in := range res.Intents {
		sym := in.Symbol
		if sym == "" {
			sym = j.pair
		}
		reason := why
		switch {
		case !allowed:
		case in.Action != "enter" && in.Action != "exit":
			reason = "unsupported action " + in.Action
		case sym == "":
			reason = "intent has no symbol"
		case len(spec.Act.Pairs) > 0 && !contains(spec.Act.Pairs, sym):
			reason = "symbol " + sym + " is outside the activated pairs"
		case taken >= r.opt.MaxIntentsPerRun:
			reason = fmt.Sprintf("more than %d intents in one run", r.opt.MaxIntentsPerRun)
		default:
			reason = ""
		}
		if reason != "" {
			e.blocked.Add(1)
			r.sendSystem(e, spec, j, "warn", "trade intent blocked: "+reason, "blocked")
			continue
		}
		taken++
		in.Symbol = sym
		call := IntentCall{
			Script: spec.ID, Hash: spec.Hash, Event: event, Seq: seq, Symbol: sym, TimeFrame: j.tf,
			Intent: in, Act: spec.Act, Env: r.env(spec.Act),
		}
		if err := r.opt.Intents.SubmitIntent(e.ctx, call); err != nil {
			log.Warn("script signal: submit intent fail", zap.String("script", spec.ID), zap.String("id", call.CommandID()), zap.Error(err))
			e.blocked.Add(1)
			r.sendSystem(e, spec, j, "warn", "trade intent rejected: "+err.Error(), "blocked")
			continue
		}
		e.intents.Add(1)
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

func (r *Runner) deliver(m Message) {
	if r.opt.Notify != nil {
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
