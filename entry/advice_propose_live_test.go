package entry

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg/errs"
)

// Every live start goes through runLive: with AI-proposed entries switched on it refuses a real and a testnet
// account before anything is opened, whatever the mode says.
func TestRunLiveRefusesProposalsOffPaper(t *testing.T) {
	reached := errors.New("the start-up went on to open the robot")
	start := func(env, mode string) error {
		body := "env: " + env + "\nname: probe\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\n" +
			"accounts: {default: {}}\npairs: ['ASSET1/USD:USD']\nwallet_amounts: {USD: 1000}\nstake_amount: 200\n" +
			"llm_models: {advisor: {name: m, base_url: 'http://127.0.0.1:1/v1'}}\n" +
			"run_policy:\n  - name: 'examples:ai_entry'\n    run_timeframes: [1m]\n" +
			"ai_advice:\n  mode: " + mode + "\n  posture: {source: off}\n  propose: {enabled: true, model: advisor}\n"
		spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}), false)
		if err != nil {
			t.Fatal(err)
		}
		live := timeSeriesEngine{}
		plan, planErr := live.Plan(spec, CommandTrade)
		if planErr != nil {
			t.Fatal(planErr)
		}
		open := func(context.Context, *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
			return nil, nil, errs.New(errs.CodeRunTime, reached)
		}
		return runLive(context.Background(), &LiveEnv{Spec: spec, Plan: plan, engine: live, openRobot: open,
			hubSeams: &inProcessHubSeams{Session: open}})
	}
	for _, env := range []string{"prod", "test"} {
		for _, mode := range []string{"paper", "shadow", "off"} {
			err := start(env, mode)
			if err == nil || !strings.Contains(err.Error(), "propose.enabled") {
				t.Errorf("env %s mode %s: %v", env, mode, err)
			}
		}
	}
	// the same file starts on paper money
	if err := start("dry_run", "paper"); err == nil || !strings.Contains(err.Error(), reached.Error()) {
		t.Errorf("dry_run: %v", err)
	}
}

// The same for ai_advice.review.apply: a real and a testnet account refuse to start whatever the mode says.
func TestRunLiveRefusesReviewApplyOffPaper(t *testing.T) {
	reached := errors.New("the start-up went on to open the robot")
	start := func(env, mode string) error {
		body := "env: " + env + "\nname: probe\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USD\n" +
			"accounts: {default: {}}\npairs: ['ASSET1/USD:USD']\nwallet_amounts: {USD: 1000}\nstake_amount: 200\n" +
			"llm_models: {advisor: {name: m, base_url: 'http://127.0.0.1:1/v1'}}\n" +
			"run_policy:\n  - name: 'examples:ai_entry'\n    run_timeframes: [1m]\n" +
			"ai_advice:\n  mode: " + mode + "\n  model: advisor\n  posture: {source: off}\n  review: {entries: true, apply: true}\n"
		spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}), false)
		if err != nil {
			t.Fatal(err)
		}
		live := timeSeriesEngine{}
		plan, planErr := live.Plan(spec, CommandTrade)
		if planErr != nil {
			t.Fatal(planErr)
		}
		open := func(context.Context, *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
			return nil, nil, errs.New(errs.CodeRunTime, reached)
		}
		return runLive(context.Background(), &LiveEnv{Spec: spec, Plan: plan, engine: live, openRobot: open,
			hubSeams: &inProcessHubSeams{Session: open}})
	}
	for _, env := range []string{"prod", "test"} {
		for _, mode := range []string{"paper", "shadow", "off"} {
			if err := start(env, mode); err == nil || !strings.Contains(err.Error(), "ai_advice.review.apply") {
				t.Errorf("env %s mode %s: %v", env, mode, err)
			}
		}
	}
	for _, mode := range []string{"paper", "shadow"} {
		if err := start("dry_run", mode); err == nil || !strings.Contains(err.Error(), reached.Error()) {
			t.Errorf("dry_run %s: %v", mode, err)
		}
	}
}
