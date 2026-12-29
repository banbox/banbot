package config

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
)

func adviceConfig(change func(*Config)) *Config {
	price := 3.0
	c := &Config{Name: "bot", Env: core.RunEnvDryRun, Policies: []*RunPolicyConfig{{Name: "a", Engine: EngineTimeSeries}, {Name: "a", Engine: EngineTimeSeries}},
		LLMModels: map[string]*LLMModelConfig{
			"claude": {APIType: "anthropic", APIKey: "k", PriceIn: &price, PriceOut: &price},
			"nokey":  {APIType: "anthropic"}, "local": {BaseURL: "http://127.0.0.1:1/v1"},
		},
		AIAdvice: &AIAdviceConfig{Mode: AdvicePaper, Model: "claude"}}
	if change != nil {
		change(c)
	}
	return c
}

// A configuration that does not switch ai_advice on passes both start-up hooks whatever else it holds.
func TestAdviceOffNeverFails(t *testing.T) {
	junk := &AIAdviceConfig{Mode: AdviceOff, Model: "none", Policies: []string{"none"}, Posture: AIAdvicePosture{Every: "soon", TTL: "x"},
		Review: AIAdviceReview{Entries: true}, Budget: AIAdviceBudget{USDPerDay: 5}}
	for _, env := range []string{"", core.RunEnvProd, core.RunEnvTest, core.RunEnvDryRun} {
		for _, section := range []*AIAdviceConfig{nil, {}, {Mode: AdviceOff}, junk} {
			c := &Config{Env: env, AIAdvice: section}
			if c.AdviceMode() != AdviceOff {
				t.Fatalf("mode %s", c.AdviceMode())
			}
			for name, check := range map[string]func() error{"sections": c.validateSections, "live": c.ValidateAdviceLive, "policies": c.ValidateAdvicePolicies} {
				if err := check(); err != nil {
					t.Errorf("env %q, %+v, %s: %v", env, section, name, err)
				}
			}
		}
	}
	files, err := filepath.Glob("testdata/upgrade/golden/*.yml")
	if err != nil || len(files) == 0 {
		t.Fatal("no sample configurations", err)
	}
	for _, file := range append(files, "../doc/config.yml") {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		spec, loadErr := ParseSpec(data, file, EnvPolicy{})
		if loadErr != nil {
			continue // a sample that needs its environment
		}
		c := spec.View()
		if c.AIAdvice != nil || c.ValidateAdviceLive() != nil {
			t.Errorf("%s: %+v %v", file, c.AIAdvice, c.ValidateAdviceLive())
		}
		if out, err := c.SnapshotYAML(); err != nil || strings.Contains(string(out), "ai_advice") {
			t.Errorf("%s: the section shows up in the snapshot (%v)", file, err)
		}
	}
}

func TestValidateAdviceLive(t *testing.T) {
	for _, tc := range []struct {
		name, want string // want "" = everything is there
		change     func(*Config)
	}{
		{"complete", "", nil},
		{"shadow", "", func(c *Config) { c.AIAdvice.Mode = AdviceShadow }},
		{"env omitted is dry_run", "", func(c *Config) { c.Env = "" }},
		{"second policy", "", func(c *Config) { c.AIAdvice.Policies = []string{"a_2"} }},
		{"pushed postures need no model", "", func(c *Config) { c.AIAdvice.Model, c.AIAdvice.Posture.Source = "", PosturePush }},
		{"local endpoint without a key", "", func(c *Config) { c.AIAdvice.Model = "local" }},
		{"cost limit", "", func(c *Config) { c.AIAdvice.Budget.USDPerDay = 1 }},
		{"prod", "env prod", func(c *Config) { c.Env = core.RunEnvProd }},
		{"prod shadow", "env prod", func(c *Config) { c.Env, c.AIAdvice.Mode = core.RunEnvProd, AdviceShadow }},
		{"prod replay", "env prod", func(c *Config) { c.Env, c.AIAdvice.Mode = core.RunEnvProd, AdviceReplay }},
		{"testnet", "env test", func(c *Config) { c.Env = core.RunEnvTest }},
		{"replay", "for backtests only", func(c *Config) { c.AIAdvice.Mode = AdviceReplay }},
		{"unknown mode", "ai_advice.mode", func(c *Config) { c.AIAdvice.Mode = "on" }},
		{"no model", "ai_advice.model", func(c *Config) { c.AIAdvice.Model = "" }},
		{"unknown model", `no entry "gpt"`, func(c *Config) { c.AIAdvice.Model = "gpt" }},
		{"no key", "llm_models.nokey has no api_key", func(c *Config) { c.AIAdvice.Model = "nokey" }},
		{"cost limit without prices", "price_in", func(c *Config) { c.AIAdvice.Model, c.AIAdvice.Budget.USDPerDay = "local", 1 }},
		{"no source", "posture.source", func(c *Config) { c.AIAdvice.Posture.Source = PostureOff }},
		{"unknown policy", "policies[0]", func(c *Config) { c.AIAdvice.Policies = []string{"a_3"} }},
		{"no time_series policy", "time_series", func(c *Config) { c.Policies = []*RunPolicyConfig{{Name: "f", Engine: EngineFactor}} }},
		{"often", "posture.every", func(c *Config) { c.AIAdvice.Posture.Every = "1m" }},
		{"bad ttl", "posture.ttl", func(c *Config) { c.AIAdvice.Posture.TTL = "-2h" }},
		{"long ttl", "posture.ttl", func(c *Config) { c.AIAdvice.Posture.TTL = "25h" }},
		{"ttl shorter than every", "posture.every", func(c *Config) { c.AIAdvice.Posture.Every, c.AIAdvice.Posture.TTL = "2h", "1h" }},
		{"relay", "relay_sim_unfinish", func(c *Config) { c.RelaySimUnFinish = true }},
		{"shadow relay", "relay_sim_unfinish", func(c *Config) { c.RelaySimUnFinish, c.AIAdvice.Mode = true, AdviceShadow }},
		{"negative retention", "ai_advice.outcome_days", func(c *Config) { c.AIAdvice.OutcomeDays = -1 }},
		{"calls run out", "288 questions", func(c *Config) { c.AIAdvice.Policies, c.AIAdvice.Posture.Every = []string{"a"}, "5m" }},
		{"calls last with room to spare", "", func(c *Config) {
			c.AIAdvice.Policies, c.AIAdvice.Posture.Every, c.AIAdvice.Budget.CallsPerDay = []string{"a"}, "5m", 363
		}},
		{"calls run out over policies", "budget.calls_per_day", func(c *Config) { c.AIAdvice.Policies, c.AIAdvice.Budget.CallsPerDay = []string{"a", "a_2"}, 65 }},
		{"calls without room for a failure", "need 33", func(c *Config) { c.AIAdvice.Policies, c.AIAdvice.Budget.CallsPerDay = []string{"a"}, 24 }},
		{"one call short", "same data directory", func(c *Config) { c.AIAdvice.Policies, c.AIAdvice.Budget.CallsPerDay = []string{"a"}, 32 }},
		{"room for failures", "", func(c *Config) { c.AIAdvice.Policies, c.AIAdvice.Budget.CallsPerDay = []string{"a"}, 33 }},
		{"no name", "name", func(c *Config) { c.Name = " " }},
		{"no name with pushed postures", "name", func(c *Config) { c.Name, c.AIAdvice.Posture.Source = "", PosturePush }},
		{"shadow without a name only warns", "", func(c *Config) { c.Name, c.AIAdvice.Mode = "", AdviceShadow }},
		{"calls run out over accounts", "72 questions", func(c *Config) {
			c.Accounts = map[string]*AccountConfig{"x": {}, "y": {}, "z": {}, "data": {NoTrade: true}}
			c.AIAdvice.Policies, c.AIAdvice.Budget.CallsPerDay = []string{"a"}, 98
		}},
		{"shadow only warns", "", func(c *Config) { c.AIAdvice.Mode, c.AIAdvice.Budget.CallsPerDay = AdviceShadow, 1 }},
		{"pushed postures need no calls", "", func(c *Config) { c.AIAdvice.Posture.Source, c.AIAdvice.Budget.CallsPerDay = PosturePush, 1 }},
		{"review", "", func(c *Config) { c.AIAdvice.Review.Entries, c.AIAdvice.Review.ExitsEvery = true, "4h" }},
		{"review in replay is for nothing but loads", "for backtests only", func(c *Config) { c.AIAdvice.Mode, c.AIAdvice.Review.Entries = AdviceReplay, true }},
		{"review on prod", "env prod", func(c *Config) { c.Env, c.AIAdvice.Review.Entries = core.RunEnvProd, true }},
		{"review on testnet", "env test", func(c *Config) { c.Env, c.AIAdvice.Review.Entries = core.RunEnvTest, true }},
		{"review often", "review.exits_every", func(c *Config) { c.AIAdvice.Review.ExitsEvery = "10m" }},
		{"review seldom", "review.exits_every", func(c *Config) { c.AIAdvice.Review.ExitsEvery = "25h" }},
		{"review deadline short", "review.deadline", func(c *Config) { c.AIAdvice.Review.Entries, c.AIAdvice.Review.Deadline = true, "4s" }},
		{"review deadline long", "review.deadline", func(c *Config) { c.AIAdvice.Review.Entries, c.AIAdvice.Review.Deadline = true, "2m" }},
		{"review negative budget", "review.budget", func(c *Config) { c.AIAdvice.Review.Entries, c.AIAdvice.Review.Budget.CallsPerDay = true, -1 }},
		{"review needs a model with pushed postures", "ai_advice.model", func(c *Config) {
			c.AIAdvice.Model, c.AIAdvice.Posture.Source, c.AIAdvice.Review.Entries = "", PosturePush, true
		}},
		{"review cost limit without prices", "price_in", func(c *Config) {
			one := 1.0
			c.AIAdvice.Model, c.AIAdvice.Review.Entries, c.AIAdvice.Review.Budget.USDPerDay = "local", true, &one
		}},
		{"review needs a name in shadow", "name", func(c *Config) { c.Name, c.AIAdvice.Mode, c.AIAdvice.Review.Entries = "", AdviceShadow, true }},
	} {
		c := adviceConfig(tc.change)
		err := c.ValidateAdviceLive()
		if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestAdviceSectionLoads(t *testing.T) {
	const head = "config_version: 2\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\n"
	load := func(section string) (*Config, error) {
		spec, err := ParseSpec([]byte(head+section), "advice.yml", EnvPolicy{})
		if err != nil {
			return nil, err
		}
		return spec.View(), nil
	}
	c, err := load("ai_advice: {mode: replay, replay: {file: $rec.jsonl}}\n")
	if err != nil {
		t.Fatal(err)
	}
	every, ttl, err := c.AIAdvice.PostureTimes()
	if err != nil || every != time.Hour || ttl != 2*time.Hour || c.AIAdvice.PostureSource() != PostureBuiltin || c.AIAdvice.MissAction() != AdviceMissError {
		t.Fatalf("%v %v %v %+v", every, ttl, err, c.AIAdvice)
	}
	if c.ValidateAdviceReplay() != nil {
		t.Fatal(c.ValidateAdviceReplay())
	}
	// a paper configuration without its model loads: a backtest runs it as off
	if _, err = load("ai_advice: {mode: paper}\n"); err != nil {
		t.Fatal(err)
	}
	for section, want := range map[string]string{
		"ai_advice: {mode: on}\n":                                    "mode",
		"ai_advice: {mode: replay}\n":                                "replay.file",
		"ai_advice: {mode: paper, review: {deadline: 1s}}\n":         "review.deadline",
		"ai_advice: {mode: paper, posture: {every: 1m}}\n":           "posture.every",
		"ai_advice: {mode: paper, sizing: big}\n":                    "sizing",
		"ai_advice: {mode: replay, replay: {file: x, on_miss: y}}\n": "on_miss",
		"ai_advice: {mode: paper, budget: {usd_per_day: -1}}\n":      "usd_per_day",
	} {
		if _, err = load(section); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v", section, err)
		}
	}
}

func TestNarrowAdvice(t *testing.T) {
	c := adviceConfig(func(c *Config) {
		c.Policies = append(c.Policies, &RunPolicyConfig{Name: "b", Engine: EngineTimeSeries})
		c.AIAdvice.Mode, c.AIAdvice.Policies = AdviceReplay, []string{"a_2", "b"}
	})
	if err := c.NormalizeRunPolicies(); err != nil { // numbers the repeated names, as every run does before it is split
		t.Fatal(err)
	}
	if err := c.ValidateAdvicePolicies(); err != nil {
		t.Fatal(err)
	}
	covered := map[string]bool{"a": false, "a_2": true, "b": true}
	for _, p := range c.TimeSeriesPolicies() {
		one := *c
		one.Policies = []*RunPolicyConfig{p.Clone()}
		one.NarrowAdvice()
		want, known := covered[p.ID()]
		if !known || (one.AIAdvice != nil) != want || want && !slices.Equal(one.AIAdvice.Policies, []string{p.ID()}) {
			t.Errorf("%s: %+v", p.ID(), one.AIAdvice)
		}
		if err := one.ValidateAdvicePolicies(); err != nil {
			t.Errorf("%s: %v", p.ID(), err)
		}
	}
	if len(c.AIAdvice.Policies) != 2 {
		t.Fatal("the full configuration changed")
	}
}

func TestAIAdviceReviewModelAndCostDefault(t *testing.T) {
	r := AIAdviceReview{Entries: true}
	if got := r.Limits(); got != (ReviewLimits{150, 400_000, 4}) {
		t.Fatalf("%+v", got)
	}
	zero := 0.0
	r.Budget.USDPerDay = &zero
	if got := r.Limits(); got.USD != 0 {
		t.Fatalf("an explicit 0 is no limit: %+v", got)
	}
	a := &AIAdviceConfig{Model: "main"}
	if a.ReviewModel() != "main" {
		t.Fatal(a.ReviewModel())
	}
	a.Review.Model = "other"
	if a.ReviewModel() != "other" {
		t.Fatal(a.ReviewModel())
	}
}

// What a result, a stored task or a page keeps of a configuration names no model endpoint: an expanded base_url may be a
// private gateway. Loading it again takes the endpoint from the local configuration.
func TestModelEndpointIsNotKept(t *testing.T) {
	t.Setenv("ADVICE_TEST_URL", "https://gateway.internal.example/v1")
	t.Setenv("ADVICE_TEST_KEY", "k-very-private")
	const text = "config_version: 2\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\n" +
		"llm_models: {advisor: {name: m, api_key: '${ADVICE_TEST_KEY}', base_url: '${ADVICE_TEST_URL}', price_in: 1}}\n"
	spec, loadErr := ParseSpec([]byte(text), "x.yml", EnvExpandAll())
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if spec.View().LLMModels["advisor"].BaseURL != "https://gateway.internal.example/v1" {
		t.Fatal("not expanded")
	}
	full, err := spec.EffectiveYAML(false)
	if err != nil {
		t.Fatal(err)
	}
	stored, changed, err := SnapshotText(full)
	if err != nil || !changed {
		t.Fatal(changed, err)
	}
	snapshot, snapErr := spec.View().SnapshotYAML()
	public, publicErr := spec.View().PublicYAML()
	effective, effErr := spec.EffectiveYAML(true)
	if snapErr != nil || publicErr != nil || effErr != nil {
		t.Fatal(snapErr, publicErr, effErr)
	}
	for name, kept := range map[string][]byte{"result": snapshot, "page": public, "effective": effective, "task": stored} {
		if strings.Contains(string(kept), "gateway") || strings.Contains(string(kept), "very-private") || !strings.Contains(string(kept), "price_in") {
			t.Errorf("%s: %s", name, kept)
		}
	}
	restored, err := RestoreSecrets(stored, full)
	if err != nil || !strings.Contains(string(restored), "gateway.internal") {
		t.Errorf("%v: %s", err, restored)
	}
	if shown := RedactConfigText(text); !strings.Contains(shown, "${ADVICE_TEST_URL}") {
		t.Errorf("a reference reveals nothing and stays: %s", shown)
	}
}

// A posture that lasts less than two rounds leaves little time to ask again after a failure.
func TestAdviceShortPosture(t *testing.T) {
	for _, tc := range []struct {
		every, ttl, source string
		short              bool
	}{{"", "", "", false}, {"33m", "33m", "", true}, {"1h", "1h59m", "", true}, {"1h", "2h", "", false}, {"1h", "1h", PosturePush, false}} {
		a := &AIAdviceConfig{Mode: AdvicePaper, Posture: AIAdvicePosture{Every: tc.every, TTL: tc.ttl, Source: tc.source}}
		if note := a.ShortPosture(); (note != "") != tc.short {
			t.Errorf("%+v: %q", tc, note)
		}
	}
}
