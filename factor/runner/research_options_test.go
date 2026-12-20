package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"reflect"

	"github.com/banbox/banbot/factor/backtest"
	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

const testHour int64 = 3600000

// seenEvaluation is what one settleLabels call handed to research.Evaluate.
type seenEvaluation struct {
	decision int64
	asOf     int64
	values   string // the frame columns of the decision, rendered
	spec     research.EvaluationSpec
}

func renderColumns(columns map[string]map[int32]fcore.Numeric) string {
	b, _ := json.Marshal(columns) // map keys marshal sorted
	return string(b)
}

// captureEvaluations runs cfg with research.Evaluate wrapped, returning what the runner passed per decision.
func captureEvaluations(t *testing.T, cfg Config) ([]seenEvaluation, []research.Report) {
	t.Helper()
	var seen []seenEvaluation
	prev := evaluate
	evaluate = func(frame fcore.Frame, u fcore.Universe, labels []research.Label, spec research.EvaluationSpec) (research.Report, error) {
		seen = append(seen, seenEvaluation{decision: frame.DecisionTime, asOf: spec.AsOf, values: renderColumns(frame.Values), spec: spec})
		return prev(frame, u, labels, spec)
	}
	t.Cleanup(func() { evaluate = prev })
	out := &Capture{Targets: map[int64]map[int32]float64{}}
	if _, err := Run(context.Background(), cfg, nil, out); err != nil {
		t.Fatal(err)
	}
	if len(seen) < 8 {
		t.Fatalf("only %d evaluations", len(seen))
	}
	return seen, out.reports
}

func TestResearchQuantilesReachReports(t *testing.T) {
	cfg := ArchiveConfig(t, false)
	cfg.ResearchQuantiles = 7
	seen, reports := captureEvaluations(t, cfg)
	for _, s := range seen {
		if s.spec.Quantiles != 7 {
			t.Fatalf("spec quantiles %d", s.spec.Quantiles)
		}
	}
	checked := 0
	for _, r := range reports {
		for _, col := range r.Columns {
			for _, lm := range col.Labels {
				if len(lm.QuintileReturns) != 7 {
					t.Fatalf("report has %d quantile returns, want 7", len(lm.QuintileReturns))
				}
				checked++
			}
		}
	}
	if checked == 0 {
		t.Fatal("no label metrics")
	}
	// the default is untouched
	seen, _ = captureEvaluations(t, ArchiveConfig(t, false))
	if seen[0].spec.Quantiles != 0 || seen[0].spec.Lagged != nil || seen[0].spec.Groups != nil || seen[0].spec.Layers == nil {
		t.Fatalf("unconfigured spec %+v", seen[0].spec)
	}
}

func TestResearchLagsAreTheFramesOfEarlierDecisions(t *testing.T) {
	cfg := ArchiveConfig(t, false)
	cfg.ResearchLags = []int{3, 1} // given unsorted
	seen, _ := captureEvaluations(t, cfg)
	frames := map[int64]string{}
	for _, s := range seen {
		frames[s.decision] = s.values
	}
	order := make([]int64, 0, len(seen))
	for _, s := range seen {
		order = append(order, s.decision)
	}
	withLag3 := 0
	for i, s := range seen {
		var lags []int
		for _, l := range s.spec.Lagged {
			lags = append(lags, l.Lag)
			// decisions are one hour apart and consecutive, so the frame L decisions earlier is L hours earlier
			want, ok := frames[s.decision-int64(l.Lag)*testHour]
			if !ok || renderColumns(l.Columns) != want {
				t.Fatalf("decision %d lag %d: columns are not the frame %d decisions earlier", s.decision, l.Lag, l.Lag)
			}
			if order[i-l.Lag] != s.decision-int64(l.Lag)*testHour {
				t.Fatalf("decision order is not consecutive")
			}
		}
		// exactly the lags that have that many earlier decisions
		want := []int{}
		for _, l := range []int{1, 3} {
			if i >= l {
				want = append(want, l)
			}
		}
		if fmt.Sprint(lags) != fmt.Sprint(want) && !(len(lags) == 0 && len(want) == 0) {
			t.Fatalf("decision %d (index %d): lags %v, want %v", s.decision, i, lags, want)
		}
		if len(lags) == 2 {
			withLag3++
		}
	}
	if withLag3 == 0 {
		t.Fatal("lag 3 never reached")
	}
}

func TestResearchGroupsAreReadAtDecisionTime(t *testing.T) {
	cfg := ArchiveConfig(t, false)
	// kline.custom is the bar number, so it changes every bar: a read at settle time would show a later value
	cfg.ResearchGroup = &ResearchGroup{Source: "kline", Field: "custom"}
	seen, _ := captureEvaluations(t, cfg)
	for _, s := range seen {
		if s.asOf <= s.decision {
			t.Fatalf("label matured at %d, not after decision %d", s.asOf, s.decision)
		}
		if len(s.spec.Groups) == 0 {
			t.Fatalf("decision %d has no groups", s.decision)
		}
		for sid, name := range s.spec.Groups {
			if want := fmt.Sprint(s.decision / testHour); name != want {
				t.Fatalf("decision %d sid %d group %q, want %q (the value visible at the decision)", s.decision, sid, name, want)
			}
		}
	}
	// NULL stays absent
	cfg.ResearchGroup = &ResearchGroup{Source: "kline", Field: "nullable"}
	seen, _ = captureEvaluations(t, cfg)
	for _, s := range seen {
		if len(s.spec.Groups) != 0 {
			t.Fatalf("NULL group present: %v", s.spec.Groups)
		}
	}
}

func TestResearchGroupNames(t *testing.T) {
	for _, tc := range []struct {
		in   any
		want string
		ok   bool
	}{{"tech", "tech", true}, {int64(7), "7", true}, {int32(7), "7", true}, {2.5, "2.5", true}, {3.0, "3", true}, {true, "true", true}, {nil, "", false}, {"", "", false}} {
		got, ok := groupName(tc.in)
		if got != tc.want || ok != tc.ok {
			t.Errorf("groupName(%#v) = %q,%v want %q,%v", tc.in, got, ok, tc.want, tc.ok)
		}
	}
}

func TestResearchOptionsAreValidated(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*Config)
		want string
	}{
		{"quantiles-one", func(c *Config) { c.ResearchQuantiles = 1 }, "quantiles"},
		{"quantiles-many", func(c *Config) { c.ResearchQuantiles = research.MaxAnalysisQuantiles + 1 }, "quantiles"},
		{"lag-zero", func(c *Config) { c.ResearchLags = []int{0} }, "lag"},
		{"lag-negative", func(c *Config) { c.ResearchLags = []int{2, -1} }, "lag"},
		{"lag-huge", func(c *Config) { c.ResearchLags = []int{MaxResearchLag + 1} }, "lag"},
		{"too-many-lags", func(c *Config) {
			for i := 1; i <= MaxResearchLags+1; i++ {
				c.ResearchLags = append(c.ResearchLags, i)
			}
		}, "at most"},
		{"group-no-field", func(c *Config) { c.ResearchGroup = &ResearchGroup{Source: "kline"} }, "source and field"},
		{"group-no-source", func(c *Config) { c.ResearchGroup = &ResearchGroup{Field: "sector"} }, "source and field"},
	} {
		c := ArchiveConfig(t, false)
		tc.set(&c)
		if err := ValidateReplayConfig(c, false); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	c := ArchiveConfig(t, false)
	c.ResearchQuantiles, c.ResearchLags, c.ResearchGroup = 10, []int{3, 1, 3}, &ResearchGroup{Source: "kline", Field: "custom"}
	if err := ValidateReplayConfig(c, false); err != nil {
		t.Fatal(err)
	}
	if got := NormalizeLags(c.ResearchLags); fmt.Sprint(got) != "[1 3]" {
		t.Fatalf("normalized %v", got)
	}
}

// The settings change the report only: a run that sets them keeps the strategy identity and the run assumptions
// of one that does not, and the configuration clone owns its lists.
func TestResearchOptionsKeepIdentity(t *testing.T) {
	base := ArchiveConfig(t, false)
	set := base // the same archive: its content digest is part of the manifest
	set.ResearchQuantiles, set.ResearchLags, set.ResearchGroup = 10, []int{1, 2}, &ResearchGroup{Source: "kline", Field: "custom"}
	a, err := Run(context.Background(), base, nil, &Capture{Targets: map[int64]map[int32]float64{}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := Run(context.Background(), set, nil, &Capture{Targets: map[int64]map[int32]float64{}})
	if err != nil {
		t.Fatal(err)
	}
	if a.StrategyHash == "" || a.StrategyHash != b.StrategyHash || a.ManifestID != b.ManifestID {
		t.Fatalf("identity changed: %s/%s vs %s/%s", a.StrategyHash, a.ManifestID, b.StrategyHash, b.ManifestID)
	}
	ha, _ := runAssumptions(base)
	hb, _ := runAssumptions(set)
	if ha != hb {
		t.Fatal("run assumptions changed")
	}
	raw, _ := json.Marshal(base)
	if strings.Contains(string(raw), "ResearchQuantiles") || strings.Contains(string(raw), "ResearchLags") || strings.Contains(string(raw), "ResearchGroup") {
		t.Fatalf("unset options leak into the serialized config: %s", raw)
	}
	cloned, err := CloneConfig(set)
	if err != nil {
		t.Fatal(err)
	}
	cloned.ResearchLags[0], cloned.ResearchGroup.Field = 99, "x"
	if set.ResearchLags[0] != 1 || set.ResearchGroup.Field != "custom" {
		t.Fatal("clone shares the lag list or the group")
	}
}

func TestResearchInputsSubscribeGroupStream(t *testing.T) {
	c := ArchiveConfig(t, false)
	plan, _, err := CompileDefinition(c)
	if err != nil {
		t.Fatal(err)
	}
	base := len(ResearchInputs(c, plan))
	c.ResearchGroup = &ResearchGroup{Source: "sector_feed", Field: "sector"}
	inputs := ResearchInputs(c, plan)
	if len(inputs) != base+1 {
		t.Fatalf("group stream not added: %d -> %d", base, len(inputs))
	}
	last := inputs[len(inputs)-1]
	if last.Source != "sector_feed" || last.TimeFrame != plan.TimeFrame() || !last.AsOfLatest || !last.AllAssets || len(last.Fields) != 1 || last.Fields[0] != "sector" {
		t.Fatalf("group input %+v", last)
	}
	// a stream the plan already reads only gains the field
	c.ResearchGroup = &ResearchGroup{Source: inputs[0].Source, Field: "zz_group"}
	merged := ResearchInputs(c, plan)
	if len(merged) != base || !strings.Contains(strings.Join(merged[0].Fields, ","), "zz_group") {
		t.Fatalf("merged %+v", merged)
	}
}

// The research group is report-only: whatever its rows look like, a run decides, trades and marks exactly as the
// run without it, and the unlabeled instruments are simply absent from the map.
func TestResearchGroupNeverChangesDecisions(t *testing.T) {
	type runOut struct {
		result  Result
		targets map[int64]map[int32]float64
		lines   []string // decision/executed/panel lines of the output, evaluation lines excluded
		groups  []map[int32]string
	}
	run := func(cfg Config) runOut {
		var buf strings.Builder
		cap := &Capture{Targets: map[int64]map[int32]float64{}}
		var seenGroups []map[int32]string
		prev := evaluate
		evaluate = func(f fcore.Frame, u fcore.Universe, l []research.Label, spec research.EvaluationSpec) (research.Report, error) {
			seenGroups = append(seenGroups, spec.Groups)
			return prev(f, u, l, spec)
		}
		defer func() { evaluate = prev }()
		res, err := Run(context.Background(), cfg, nil, &teeOutput{cap, &JSONOutput{Writer: &buf, SIDs: cfg.Snapshot.Universe.Investable}})
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for _, l := range strings.Split(buf.String(), "\n") {
			if l != "" && !strings.HasPrefix(l, `{"Kind":"evaluation"`) {
				lines = append(lines, l)
			}
		}
		res.MaxRawRecords = 0 // more data was read: the only legitimate difference besides identities
		return runOut{res, cap.Targets, lines, seenGroups}
	}
	cases := map[string]func(put func(source, freq string, sid int32, at, available int64, values map[string]any)){
		"never-exists": nil,
		"some-instruments": func(put func(string, string, int32, int64, int64, map[string]any)) {
			for sid := int32(1); sid <= 12; sid++ {
				for bar := int64(1); bar <= 28; bar++ {
					put("groups", "1h", sid, bar*testHour, bar*testHour, map[string]any{"sector": fmt.Sprint("s", sid%3)})
				}
			}
		},
		"late-rows": func(put func(string, string, int32, int64, int64, map[string]any)) {
			for sid := int32(1); sid <= 24; sid++ {
				for bar := int64(1); bar <= 28; bar++ {
					put("groups", "1h", sid, bar*testHour, bar*testHour+5*testHour, map[string]any{"sector": "late"})
				}
			}
		},
		"starts-late": func(put func(string, string, int32, int64, int64, map[string]any)) {
			for sid := int32(1); sid <= 24; sid++ {
				put("groups", "1h", sid, 20*testHour, 20*testHour, map[string]any{"sector": "x"})
			}
		},
	}
	for name, extra := range cases {
		archiveExtra = extra
		base := ArchiveConfig(t, false)
		base.Snapshot.Schemas = map[string]string{"kline": "s1", "tick": "s1", "funding": "s1", "groups": "s1"}
		base.Snapshot.SourceVersions = map[string]string{"kline": "v1", "tick": "v1", "funding": "v1", "groups": "v1"}
		with := base // same declared sources, so even the snapshot IDs must match
		with.ResearchGroup = &ResearchGroup{Source: "groups", Field: "sector"}
		want, got := run(base), run(with)
		archiveExtra = nil
		if want.result.TargetsAccepted == 0 {
			t.Fatalf("%s: baseline not exercised: %+v", name, want.result)
		}
		if !reflect.DeepEqual(want.targets, got.targets) || !reflect.DeepEqual(want.lines, got.lines) {
			t.Errorf("%s: decisions, targets, executions or panel rows differ", name)
			for i := 0; i < min(len(want.lines), len(got.lines)); i++ {
				if want.lines[i] != got.lines[i] {
					t.Logf("first difference at line %d:\n%.600s\n%.600s", i, want.lines[i], got.lines[i])
					break
				}
			}
			t.Logf("lines %d vs %d, targets equal %v", len(want.lines), len(got.lines), reflect.DeepEqual(want.targets, got.targets))
		}
		a, b := want.result, got.result
		a.ManifestID, b.ManifestID = "", ""
		a.Manifest, b.Manifest = research.ManifestSpec{}, research.ManifestSpec{}
		ja, _ := json.Marshal(a)
		jb, _ := json.Marshal(b)
		if string(ja) != string(jb) {
			t.Errorf("%s: result differs:\n%s\n%s", name, ja, jb)
		}
		if name == "late-rows" || name == "some-instruments" {
			labeled := 0
			for _, g := range got.groups {
				labeled += len(g)
				for sid, v := range g {
					if name == "some-instruments" && (sid > 12 || v != fmt.Sprint("s", sid%3)) {
						t.Errorf("%s: sid %d group %q", name, sid, v)
					}
				}
			}
			if labeled == 0 {
				t.Errorf("%s: nothing labeled", name)
			}
		}
		if name == "never-exists" {
			for _, g := range got.groups {
				if len(g) != 0 {
					t.Errorf("never-exists: groups %v", g)
				}
			}
		}
	}
}

// teeOutput sends every event to both outputs.
type teeOutput struct{ a, b Output }

func (o *teeOutput) Decision(f fcore.Frame, p *fportfolio.TargetPortfolio, d []fportfolio.Diagnostic) error {
	if err := o.a.Decision(f, p, d); err != nil {
		return err
	}
	return o.b.Decision(f, p, d)
}
func (o *teeOutput) Evaluation(r research.Report) error {
	if err := o.a.Evaluation(r); err != nil {
		return err
	}
	return o.b.Evaluation(r)
}
func (o *teeOutput) Executed(p *fportfolio.TargetPortfolio, s backtest.State, at int64) error {
	if err := o.a.Executed(p, s, at); err != nil {
		return err
	}
	return o.b.Executed(p, s, at)
}
