package tool

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	_ "github.com/banbox/banbot/strat/examples" // the built-in strategy the samples run
)

var yamlFence = regexp.MustCompile("(?ms)^```ya?ml[^\n]*\n(.*?)^```")

// Every YAML sample of the AI pages is copied by users: a complete one passes the checks `trade` makes at
// startup, and a fragment merges into the paper sample without an unknown key.
func TestAIDocSamplesValidate(t *testing.T) {
	env := config.EnvLookup(func(name string) (string, bool) {
		switch name {
		case "BOT_DATABASE_URL":
			return "postgresql://u:p@127.0.0.1:5432/x", true
		case "BOT_JWT_SECRET":
			return strings.Repeat("s", 40), true
		case "ADVISOR_BASE_URL":
			return "https://example.com/v1", true
		}
		return "placeholder", true
	})
	for _, lang := range []string{"en-US", "zh-CN"} {
		blocks := map[string][]string{}
		var base string
		for _, page := range []string{"guide/ai_advice.md", "advanced/mcp.md", "advanced/ai.md", "advanced/ai_operate.md"} {
			raw, err := os.ReadFile(filepath.Join("..", "..", "bandoc", lang, page))
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range yamlFence.FindAllStringSubmatch(string(raw), -1) {
				blocks[page] = append(blocks[page], m[1])
				if page == "advanced/mcp.md" && strings.Contains(m[1], "run_policy:") {
					base = m[1]
				}
			}
		}
		if base == "" || len(blocks["guide/ai_advice.md"]) == 0 {
			t.Fatalf("%s: samples not found", lang)
		}
		complete := 0
		for page, list := range blocks {
			for i, body := range list {
				dir := t.TempDir()
				load := config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: body, Env: env}
				purpose := ValidateForLive
				if strings.Contains(body, "run_policy:") {
					complete++
				} else {
					path := filepath.Join(dir, "base.yml")
					if err := os.WriteFile(path, []byte(base), 0o600); err != nil {
						t.Fatal(err)
					}
					load.Configs, purpose = config.ArrString{path}, ValidateForConfig
				}
				res := ValidateConfigFor(&load, purpose, false)
				if !res.OK {
					t.Errorf("%s %s sample %d: %+v", lang, page, i+1, res.Problems)
				}
				for _, p := range res.Problems {
					if p.Code == config.CodeUnknownKey {
						t.Errorf("%s %s sample %d: %s", lang, page, i+1, p.Message)
					}
				}
				checkSampleRules(t, lang+" "+page, load)
			}
		}
		if complete < 2 {
			t.Errorf("%s: %d complete samples", lang, complete)
		}
	}
}

// checkSampleRules holds the approval rules of a complete sample to what the same sample trades.
func checkSampleRules(t *testing.T, where string, load config.LoadOptions) {
	if !strings.Contains(load.ConfigData, "run_policy:") {
		return
	}
	load.TimeRangeOptional = true
	spec, err := config.LoadSpec(&load, false)
	if err != nil {
		t.Errorf("%s: %v", where, err)
		return
	}
	cfg := spec.View()
	if cfg.APIServer == nil {
		return
	}
	var names []string
	for _, policy := range cfg.Policies {
		names = append(names, policy.Name)
	}
	for _, rule := range cfg.APIServer.MCP.Approvals.Rules {
		if cfg.Accounts[rule.Account] == nil {
			t.Errorf("%s: rule account %q is not configured", where, rule.Account)
		}
		for _, pair := range rule.Pairs {
			if !slices.Contains(cfg.Pairs, pair) {
				t.Errorf("%s: rule pair %q is not traded", where, pair)
			}
		}
		for _, name := range rule.Strategies {
			if !slices.Contains(names, name) {
				t.Errorf("%s: rule strategy %q does not run", where, name)
			}
		}
	}
}
