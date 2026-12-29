package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/banbox/banbot/biz/aientry"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/llm"
	"github.com/banbox/banbot/llm/advice"
)

// proposingGate is the port of a run that also answers proposals: the entry gate and the proposer.
type proposingGate struct {
	*adviceGate
	*aientry.Proposer
}

const proposeSchemaName = "entry_proposal"

// proposeWait is how often a question waits for a posture round to end.
const proposeWait = 20 * time.Millisecond

// newAdviceProposer builds the proposer of a supervisor whose store is open. Its goroutines are those of the
// supervisor and end with it. It asks the model of ai_advice.propose, under the daily budget of propose.budget.
func newAdviceProposer(s *adviceSupervisor, rt *Runtime, cfg *config.Config, backend advice.Backend) (*aientry.Proposer, error) {
	if rt.Core.IsReal() || core.RealEnv(cfg.Env) {
		return nil, errors.New("never used on a real or testnet account")
	}
	a := cfg.AIAdvice
	deadline, err := a.ProposeDeadline()
	if err != nil {
		return nil, err
	}
	name := a.ProposeModel()
	model, err := cfg.GetLLMModel(name)
	if err != nil {
		return nil, err
	}
	if backend == nil {
		caller, err := llm.NewStructuredCaller(model)
		if err != nil {
			return nil, err
		}
		backend = adviceModel{caller, model, proposeSchemaName}
	}
	prompt, known := advice.PromptFor(advice.KindPropose)
	if !known {
		return nil, errors.New("the entry proposal prompt is missing")
	}
	limits, usd := a.Propose.Limits(), 0.0
	priced := model.PriceIn != nil && model.PriceOut != nil
	if priced {
		usd = limits.USD
	}
	o := advice.Options{Mode: advice.ModePaper, Identity: s.identity, Backend: backend, Store: s.store, ModelEntry: name, PostureTTL: s.ttl,
		Budget:  advice.Budget{CallsPerDay: limits.CallsPerDay, TokensPerDay: limits.TokensPerDay, USDPerDay: usd},
		Secrets: []string{model.APIKey}, Clock: func() time.Time { return time.UnixMilli(s.clock()) }}
	if s.mode == config.AdviceShadow {
		o.Mode = advice.ModeShadow
	}
	if priced {
		o.PriceInUSD, o.PriceOutUSD = *model.PriceIn, *model.PriceOut
	}
	engine, err := advice.NewEngine(s.ctx, o)
	if err != nil {
		return nil, err
	}
	return aientry.NewProposer(s.ctx, aientry.Options{Engine: engine, Store: s.store, Prompt: prompt, Account: s.account,
		ShareAmounts: a.ShareAccountData, Shadow: s.mode == config.AdviceShadow, Deadline: deadline, Clock: s.clock,
		CallsPerRun: a.Propose.CallsPerRun, USDPerRun: a.Propose.USDPerRun, Spawn: s.spawn,
		Ready: s.proposeReady, Guard: s.guardPropose, Answered: s.noteQuota})
}

// proposeReady waits for a posture round to end, as postures come first. Any other trouble of the postures declines
// the question.
func (s *adviceSupervisor) proposeReady(ctx context.Context, _ int64) string {
	for {
		switch s.postureTrouble(s.clock()) {
		case "":
			return ""
		case reviewStandRound:
		default:
			return aientry.CodePosturePriority
		}
		select {
		case <-ctx.Done():
			return aientry.CodePosturePriority
		case <-time.After(proposeWait):
		}
	}
}

func (s *adviceSupervisor) guardPropose(ctx context.Context, call func(context.Context)) {
	s.guarded(ctx, call)
}
