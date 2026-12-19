package migrate

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// ruleFixtures exercise the rules the corpus and the sample strategies do not contain: each source is a minimal
// old-API file and must make its rule fire.
var ruleFixtures = map[string]string{
	"engine-types": `package p
import "github.com/banbox/banbot/strat"
var st *strat.State
var _ = strat.NewState
`,
	"engine-methods": `package p
import "github.com/banbox/banbot/strat"
func f(s *strat.StratJob) { _ = s.JobKey(); s.SetData(0) }
`,
	"sdk-helpers": `package p
import "github.com/banbox/banbot/strat"
func f(s *strat.StratJob) { _ = s.BarHistory() }
`,
	"job-flag-writes": `package p
import "github.com/banbox/banbot/strat"
func f(s *strat.StratJob) { s.ExgStopLoss = true }
`,
	"factor-moves": `package p
import (
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/runner"
)
var _ = runner.RegisterFactor
var _ *factor.Node
`,
	"stop-from-param": `package p
import "github.com/banbox/banbot/strat"
var _ = &strat.TradeStrat{Name: "x"}
var _ = &strat.EnterReq{StopLoss: -0.05}
`,
	"on-strat-exit": `package p
import "github.com/banbox/banbot/strat"
var _ = &strat.TradeStrat{OnStratExit: func(s *strat.StratJob) {}}
`,
}

// rulesNotCovered lists rules that may fire nowhere in the corpus, the samples or the fixtures, with the reason.
// The list only shrinks: a rule that is dead (never fires on any input) is a bug, not an entry.
var rulesNotCovered = map[string]string{}

// firedRules runs the migrator over the corpus, the sample strategies and the rule fixtures and counts, per rule,
// the applied rewrites and the reported sites.
func firedRules(t *testing.T) map[string]int {
	t.Helper()
	count := map[string]int{}
	add := func(name string, src []byte) {
		_, res, err := MigrateSource(name, src)
		if err != nil {
			return
		}
		for _, list := range [][]Item{res.Applied, res.Skipped, res.Review} {
			for _, it := range list {
				count[it.Rule]++
			}
		}
	}
	for _, pattern := range []string{"testdata/corpus/old/*/*.go.txt", "testdata/old/*/*.go.txt"} {
		paths, _ := filepath.Glob(pattern)
		for _, p := range paths {
			src, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			add(p, src)
		}
	}
	for rule, src := range ruleFixtures {
		before := count[rule]
		add(rule+".go", []byte(src))
		if count[rule] == before {
			t.Errorf("fixture of rule %s does not make it fire", rule)
		}
	}
	return count
}

// Every rule of Rules() fires at least once over the corpus, the samples and the fixtures, or is listed in
// rulesNotCovered with a reason; no rule is dead.
func TestEveryRuleFires(t *testing.T) {
	count := firedRules(t)
	known := map[string]bool{}
	for _, r := range Rules() {
		known[r.ID] = true
		reason, listed := rulesNotCovered[r.ID]
		switch {
		case count[r.ID] == 0 && !listed:
			t.Errorf("rule %s never fires: add a corpus sample or a ruleFixtures entry, or list it in rulesNotCovered with a reason", r.ID)
		case count[r.ID] > 0 && listed:
			t.Errorf("rule %s fires %d times but is listed as not covered (%s)", r.ID, count[r.ID], reason)
		case listed && strings.TrimSpace(reason) == "":
			t.Errorf("rule %s is listed without a reason", r.ID)
		}
	}
	for id := range count {
		if !known[id] {
			t.Errorf("a rule %q fired that Rules() does not list", id)
		}
	}
	for id := range rulesNotCovered {
		if !slices.ContainsFunc(Rules(), func(r RuleInfo) bool { return r.ID == id }) {
			t.Errorf("rulesNotCovered lists unknown rule %s", id)
		}
	}
}

// Rewrites that replaced a manual site: each source is migrated and must contain every wanted fragment and no
// reported site.
func TestMechanicalRewrites(t *testing.T) {
	cases := []struct {
		name, src string
		want      []string
	}{
		{"infos-variable", `package p
import "github.com/banbox/banbot/strat"
func f(s *strat.StratJob, infos map[string]string) {
	s.OpenOrder(&strat.EnterReq{Tag: "x", Infos: infos})
}
`, []string{`enterOpts := []strat.Opt{strat.Tag("x"), strat.Quiet()}`, `for k, v := range infos {`,
			`enterOpts = append(enterOpts, strat.Info(k, v))`, `s.Enter(strat.Long, enterOpts...)`}},
		{"on-pair-infos-nil", `package p
import "github.com/banbox/banbot/strat"
var _ = &strat.TradeStrat{OnBar: func(s *strat.StratJob) {}, OnPairInfos: nil}
`, []string{`OnBar:`}},
		{"ws-subs-string-kind", `package p
import "github.com/banbox/banbot/strat"
var _ = &strat.TradeStrat{WarmupNum: 2, WsSubs: map[string]string{"depth": ""}, OnBar: func(s *strat.StratJob) {}}
`, []string{`s.Feeds().Ws(strat.WsDepth, "")`}},
		{"datasub-elided", `package p
import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)
func f(ins *orm.Instrument) []*strat.DataSub { return []*strat.DataSub{{ExSymbol: ins}} }
`, []string{`{{Ins: ins}}`}},
		{"live-mode", `package p
import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
)
func f(s *strat.StratJob) bool { return core.LiveMode }
`, []string{`return s.IsLive()`}},
	}
	for _, c := range cases {
		out, res, err := MigrateSource(c.name+".go", []byte(c.src))
		if err != nil || len(res.Skipped) > 0 {
			t.Errorf("%s: err %v skipped %+v\n%s", c.name, err, res.Skipped, out)
			continue
		}
		for _, w := range c.want {
			if !strings.Contains(string(out), w) {
				t.Errorf("%s: output lacks %s:\n%s", c.name, w, out)
			}
		}
		if strings.Contains(string(out), "OnPairInfos") || strings.Contains(string(out), "WsSubs:") || strings.Contains(string(out), "ExSymbol:") || strings.Contains(string(out), "core.LiveMode") {
			t.Errorf("%s: an old identifier is left:\n%s", c.name, out)
		}
	}
}
