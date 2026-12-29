package runtime

import (
	"cmp"
	"context"
	"errors"
	"path/filepath"
	"regexp"
	"sync/atomic"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/strat"
)

// ruleRunner serves the site-managed rules of one runtime's account (control.RuleController). It shares the sink,
// data and notification wiring of the script runner and nothing else: its own runner, stores and journal.
type ruleRunner struct {
	*scriptsignal.RuleHost
	account string
	parts   scriptSignalParts
	unbind  func()
	// replaying holds the one replay a trading robot runs at a time.
	replaying atomic.Bool
}

var unsafeDirName = regexp.MustCompile(`[^A-Za-z0-9._-]`)

func (s *ScriptSignal) startRules(dir string, base scriptsignal.Options, p scriptSignalParts) error {
	opt := base
	opt.Clock, opt.EnvFor, opt.Reader, opt.NewData = p.clock, s.envFor, p.reader, p.newData
	opt.QueryFor = func(a scriptsignal.Activation) script.Querier { return scriptAccountQuerier(s.deps, s.accountOf(a)) }
	opt.Indicators, opt.Market, opt.Scheduler = stratjs.BarsTA, p.market, p.scheduler
	opt.Notify, opt.Intents, opt.Confirm = s.notify, scriptIntentSink{s}, script.Confirm
	if opt.PreAuth == nil {
		opt.PreAuth = s.preAuthorized
	}
	if opt.Paused == nil {
		opt.Paused = func() string { return control.ScriptPreAuthOf(s.deps.Trading).KillSwitchPaused() }
	}
	name := unsafeDirName.ReplaceAllString(s.account, "_")
	if name == "" || name == "." || name == ".." {
		name = "_"
	}
	opt.History = p.history
	if opt.Unavailable == nil {
		// a rule that fails while the account's Hub is away is suspended, not switched off
		opt.Unavailable = func() bool {
			hub, ok := biz.GetOdMgr(s.deps.Trading, s.account).(interface{ HubLost() bool })
			return ok && hub.HubLost()
		}
	}
	host, err := scriptsignal.OpenRuleHost(s.account, filepath.Join(dir, "rules", name), opt)
	if err != nil {
		return err
	}
	r := &ruleRunner{RuleHost: host, account: s.account, parts: p}
	if s.deps.Strategies != nil {
		s.deps.Strategies.AddOdSub(s.account, r.onOrder)
		s.deps.Strategies.AddStopEditFailSub(s.account, r.OnStopEditFailed)
	}
	r.unbind = control.BindRuleController(s.deps.Trading, r)
	s.rules = r
	return nil
}

func (r *ruleRunner) stop() {
	r.unbind()
	r.Stop()
}

// onOrder offers fills and rejected entries to the onOrder rules. It never blocks the order manager; a stopped host
// has no rules left.
func (r *ruleRunner) onOrder(_ string, od *ormo.InOutOrder, evt int) {
	if od == nil || od.IOrder == nil {
		return
	}
	if ev, ok := orderEvent(r.account, od, evt); ok {
		r.OnOrder(ev)
	}
}

// orderEvent is the order callback as the rule host takes it; an exit fill says why the order closed, at what price
// and with what realised result.
func orderEvent(account string, od *ormo.InOutOrder, evt int) (scriptsignal.OrderEvent, bool) {
	change, pos := orderChange(od, evt)
	if change == "" {
		return scriptsignal.OrderEvent{}, false
	}
	ev := scriptsignal.OrderEvent{Account: account, Change: change, Order: pos}
	if change == scriptsignal.OrderExitFill {
		ev.ExitTag = od.ExitTag
		if od.Exit != nil {
			ev.ExitPrice = od.Exit.Average
		}
		rate := od.ProfitRate // the position view has no rate once nothing is held
		ev.Order.ProfitRate = &rate
	}
	return ev, true
}

// orderChange is what an order callback means to a script; "" for the callbacks scripts do not hear of. An exit of
// an entry that never filled is the end of that entry, not an exit fill.
func orderChange(od *ormo.InOutOrder, evt int) (string, script.Position) {
	switch evt {
	case strat.OdChgEnterFill:
		return scriptsignal.OrderEnterFill, scriptPosition(od)
	case strat.OdChgExitFill:
		pos := scriptPosition(od)
		if od.Enter != nil && od.Enter.Filled > 0 {
			return scriptsignal.OrderExitFill, pos
		}
		pos.Amount = 0
		pos.Reason = cmp.Or(od.GetInfoString("reject_code"), od.GetInfoString(ormo.KeyStatusMsg), od.ExitTag)
		return scriptsignal.OrderEnterRejected, pos
	}
	return "", script.Position{}
}

func (r *ruleRunner) Account() string { return r.account }

// Replay evaluates a rule, running or not, over recorded history without any effect.
func (r *ruleRunner) Replay(ctx context.Context, req scriptsignal.ReplayRequest) (*scriptsignal.ReplayResult, error) {
	if !r.replaying.CompareAndSwap(false, true) {
		return nil, errors.New("another replay is running on this robot; try again when it has finished")
	}
	defer r.replaying.Store(false)
	spec, err := scriptsignal.CompileRule(r.account, req.Rule)
	if err != nil {
		return nil, err
	}
	bars := r.parts.history
	if bars == nil {
		bars = r.parts.reader
	}
	return scriptsignal.Replay(ctx, scriptsignal.ReplayInput{Spec: spec, Bars: bars, Indicators: stratjs.BarsTA,
		FromMS: req.FromMS, ToMS: req.ToMS, Position: req.Position, MaxEvaluations: req.MaxEvaluations, Data: r.parts.newData})
}

var _ control.RuleController = (*ruleRunner)(nil)
