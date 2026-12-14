package engine

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
)

var tfScoreRuns int

// tfScoreRun loads the jobs of policy over the fixture's two pairs, both scored 0.3 on 1h (below the default
// min_tf_score of 0.75), and returns the jobs and the score report.
func tfScoreRun(t *testing.T, name string, mutate func(*config.Config, *config.RunPolicyConfig)) ([]string, TfScoreReport) {
	t.Helper()
	tfScoreRuns++
	name = fmt.Sprintf("%s_%d", name, tfScoreRuns)
	strat.RegisterStrategy(name, func(*config.RunPolicyConfig) *strat.TradeStrat {
		return &strat.TradeStrat{Spec: strat.Spec{RunTimeFrames: []string{"1h"}}}
	})
	t.Cleanup(func() { UnregisterStrategy(name) })
	f := newMarketsJobsFixture(t)
	pol := &config.RunPolicyConfig{Name: name}
	cfg := f.config(pol)
	mutate(cfg, pol)
	state := NewStateWithEnv(&rtenv.Env{Core: f.core, Clock: f.clock, Config: config.WrapSpec(cfg, ""), Symbols: f.symbols, Markets: f.markets})
	orders := ormo.NewOrderState()
	state.BindRuntimeOrders(orders)
	pairs := f.pairs(t, marketsJobsPairA, marketsJobsPairB)
	scores := map[int32]map[string]float64{1: {"1h": 0.3}, 2: {"1h": 0.3, "4h": 0.5}}
	if _, _, err := state.LoadJobs(pairs, scores, orders); err != nil {
		t.Fatalf("LoadJobs: %v", err)
	}
	return marketsJobKeys(state, []string{"accA", "accB"}, pairs), state.TfScoreReport()
}

// A fixed pool with one candidate timeframe keeps every pair: the score has nothing to choose, and the report says
// which pairs ran below the threshold.
func TestFixedPoolSingleTimeframeKeepsPairsBelowMinTfScore(t *testing.T) {
	jobs, rep := tfScoreRun(t, "tfscore_fixed", func(*config.Config, *config.RunPolicyConfig) {})
	if len(jobs) != 2 || rep.Dropped() != 0 || len(rep.Misses) != 2 {
		t.Fatalf("jobs %v report %+v", jobs, rep)
	}
	for _, m := range rep.Misses {
		if m.Action != TfScoreKept || m.MinTfScore != 0.75 || m.Scores["1h"] != 0.3 {
			t.Fatalf("miss = %+v", m)
		}
	}
}

// Every other pool is still scored: the removed pairs and their scores are in the report and, when nothing is
// left, in a typed error.
func TestScoreStillRemovesPairsOutsideAFixedSingleTimeframePool(t *testing.T) {
	cases := map[string]func(*config.Config, *config.RunPolicyConfig){
		"bt_compat v0.9 keeps the old scoring": func(c *config.Config, _ *config.RunPolicyConfig) { c.BTCompat = config.BtCompatV09 },
		"bt_legacy_tf_score":                   func(c *config.Config, _ *config.RunPolicyConfig) { c.BTLegacyTfScore = true },
		"pairlists select the pool": func(c *config.Config, _ *config.RunPolicyConfig) {
			c.PairFilters = []*config.CommonPairFilter{{Name: "OffsetFilter", Items: map[string]interface{}{"disable": true}}}
		},
		"policy filters select the pool": func(_ *config.Config, p *config.RunPolicyConfig) {
			p.Filters = []*config.CommonPairFilter{{Name: "OffsetFilter", Items: map[string]interface{}{"disable": true}}}
		},
		"several candidate timeframes": func(c *config.Config, p *config.RunPolicyConfig) {
			p.RunTimeframes, c.RunTimeframes = []string{"1h", "4h"}, []string{"1h", "4h"}
		},
	}
	for name, mutate := range cases {
		jobs, rep := tfScoreRun(t, "tfscore_scored", mutate)
		if len(jobs) != 0 || rep.Dropped() != 2 || rep.Admitted != 0 {
			t.Errorf("%s: jobs %v report %+v", name, jobs, rep)
			continue
		}
		rep.Loads = 1
		err := rep.Error()
		if !rep.NoPairsToRun() || err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "min_tf_score 0.75") ||
			!strings.Contains(err.Short(), marketsJobsPairA+": 1h=0.300") || !strings.Contains(err.Short(), "1h=0.300 4h=0.500") {
			t.Errorf("%s: error = %v", name, err)
		}
	}
	// an explicit min_tf_score keeps the pairs, as before
	zero := 0.0
	jobs, rep := tfScoreRun(t, "tfscore_zero", func(_ *config.Config, p *config.RunPolicyConfig) { p.MinTfScore = &zero })
	if len(jobs) != 2 || len(rep.Misses) != 0 {
		t.Fatalf("min_tf_score 0: jobs %v report %+v", jobs, rep)
	}
}

// The standalone configs under testdata/bt_legacy_tf_score differ in exactly the one switch.
func TestBtLegacyTfScoreStandaloneConfigs(t *testing.T) {
	load := func(name string) *config.Config {
		raw, err := os.ReadFile("testdata/bt_legacy_tf_score/" + name)
		if err != nil {
			t.Fatal(err)
		}
		spec, _, perr := config.ParseStored(raw, name, config.EnvExpandAll())
		if perr != nil {
			t.Fatalf("%s: %v", name, perr)
		}
		return spec.View()
	}
	def, legacy := load("default.yml"), load("legacy.yml")
	if def.BTLegacyTfScore || !legacy.BTLegacyTfScore || len(def.Policies) != 1 || len(def.Policies[0].Pairs) != 2 {
		t.Fatalf("default=%v legacy=%v policies=%+v", def.BTLegacyTfScore, legacy.BTLegacyTfScore, def.Policies)
	}
}
