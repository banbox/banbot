package runtime

import (
	"context"
	"path/filepath"
	"regexp"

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
	host, err := scriptsignal.OpenRuleHost(s.account, filepath.Join(dir, "rules", name), opt)
	if err != nil {
		return err
	}
	r := &ruleRunner{RuleHost: host, account: s.account, parts: p}
	if s.deps.Strategies != nil {
		s.deps.Strategies.AddOdSub(s.account, r.onOrder)
	}
	r.unbind = control.BindRuleController(s.deps.Trading, r)
	s.rules = r
	return nil
}

func (r *ruleRunner) stop() {
	r.unbind()
	r.Stop()
}

// onOrder offers fills to the onOrder rules. It never blocks the order manager; a stopped host has no rules left.
func (r *ruleRunner) onOrder(_ string, od *ormo.InOutOrder, evt int) {
	var change string
	switch evt {
	case strat.OdChgEnterFill:
		change = scriptsignal.OrderEnterFill
	case strat.OdChgExitFill:
		change = scriptsignal.OrderExitFill
	default:
		return
	}
	if od != nil && od.IOrder != nil {
		r.OnOrder(scriptsignal.OrderEvent{Account: r.account, Change: change, Order: scriptPosition(od)})
	}
}

func (r *ruleRunner) Account() string { return r.account }

// Replay evaluates a rule, running or not, over recorded history without any effect.
func (r *ruleRunner) Replay(ctx context.Context, req scriptsignal.ReplayRequest) (*scriptsignal.ReplayResult, error) {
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
