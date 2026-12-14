package research

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

const workbenchTestConfig = `# retained comment
extra_root: {keep: true}
run_policy:
  - name: unrelated
    extra_policy: preserved
  - name: trial
    engine: factor
    factor:
      archive: fixture.gob
      portfolio:
        k: 10
        extra_portfolio: keep
      expressions:
        schema_version: 1
        timeframe: 1h
        outputs: {score: "1"}
        extra_expression: retained
`

func TestFactorWorkbenchDraftRoundTrip(t *testing.T) {
	index, k := 1, "4"
	draft, err := EditDraft(DraftRequest{
		Config: workbenchTestConfig, Index: &index, Changes: map[string]*string{"portfolio.k": &k},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(draft.Policies) != 1 || draft.Policies[0].Index != 1 || draft.Policies[0].Fields["portfolio.k"] != "4" {
		t.Fatalf("unexpected form data: %+v", draft.Policies)
	}
	for _, want := range []string{"# retained comment", "extra_root: {keep: true}", "extra_portfolio: keep",
		"archive: fixture.gob", "extra_policy: preserved", "extra_expression: retained"} {
		if !strings.Contains(draft.Config, want) {
			t.Errorf("round trip lost %q", want)
		}
	}
	newSpec := strings.ReplaceAll(draft.Policies[0].Fields["expressions"], "1h", "2h")
	draft, err = EditDraft(DraftRequest{Config: draft.Config, Index: &index,
		Changes: map[string]*string{"expressions": &newSpec, "portfolio.k": nil}})
	if err != nil || !strings.Contains(draft.Config, "timeframe: 2h") ||
		!strings.Contains(draft.Config, "extra_expression: retained") || strings.Contains(draft.Config, "k: 4") {
		t.Fatalf("expression edit or clear failed: %+v %v", draft, err)
	}
}

func TestFactorResearchArchiveAndCommandBoundary(t *testing.T) {
	dataDir := t.TempDir()
	archives := filepath.Join(dataDir, "factor-archives")
	if err := os.Mkdir(archives, 0700); err != nil {
		t.Fatal(err)
	}
	sample := "archive with spaces; touch injected.gob"
	if err := os.WriteFile(filepath.Join(archives, sample), []byte("archive"), 0600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(dataDir, "outside.gob")
	if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(archives, "escape.gob")); err != nil {
		t.Fatal(err)
	}
	makeConfig := func(name string) string {
		return fmt.Sprintf("database: {url: hidden}\nrun_policy:\n  - {name: momentum-vol, engine: factor, archive: %q}\n", name)
	}
	for _, name := range []string{outside, "../outside.gob", "sub/../" + sample, "escape.gob", "${HOME}/private"} {
		if err := prepareFactorResearch(dataDir, t.TempDir(), makeConfig(name)); err == nil {
			t.Fatalf("accepted unsafe path %q", name)
		}
	}
	for _, scope := range []string{"execution: {store: private}\n", "accounts: {live: {}}\n"} {
		if err := prepareFactorResearch(dataDir, t.TempDir(), scope+makeConfig(sample)); err == nil {
			t.Fatalf("accepted external account settings %q", scope)
		}
	}
	dir := t.TempDir()
	if err := prepareFactorResearch(dataDir, dir, "execution: {funding_policy: explicit-zero}\n"+makeConfig(sample)); err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(dir, "config.yml"))
	if err != nil || !strings.Contains(string(body), "archive-0.gob") || !strings.Contains(string(body), "funding_policy: explicit-zero") ||
		strings.Contains(string(body), "touch injected") || strings.Contains(string(body), "hidden") {
		t.Fatalf("unexpected private config: %s, %v", body, err)
	}
	jobs := NewFactorJobs(true, FactorDeps{})
	cmd := jobs.command(context.Background(), "/bin/banbot", dir)
	expected := []string{"/bin/banbot", "research", "--no-default", "--net-off", "--level", "error",
		"--datadir", dir, "--config", filepath.Join(dir, "config.yml")}
	if !reflect.DeepEqual(cmd.Args, expected) || cmd.Dir != dir || len(cmd.Env) != 3 {
		t.Fatalf("unexpected invocation: %q, dir %q, env %q", cmd.Args, cmd.Dir, cmd.Env)
	}
}

func TestFactorArtifactPaging(t *testing.T) {
	stream := "diagnostic\n" + strings.Repeat("{\"Kind\":\"evaluation\",\"Report\":{}}\n", 26) +
		"{\"Kind\":\"decision\"}\n{\"Column\":\"score\"}\n[{\"ManifestID\":\"sample\"}]\n"
	page, err := readFactorArtifact(strings.NewReader(stream), "evaluation", 0)
	if err != nil || len(page.Rows) != 25 || page.Next != 25 {
		t.Fatalf("incorrect first page: %+v %v", page, err)
	}
	page, err = readFactorArtifact(strings.NewReader(stream), "evaluation", page.Next)
	if err != nil || len(page.Rows) != 1 || page.Next != 0 {
		t.Fatalf("incorrect last page: %+v %v", page, err)
	}
	for _, kind := range []string{"summary", "portfolio", "panel"} {
		page, err = readFactorArtifact(strings.NewReader(stream), kind, 0)
		if err != nil || len(page.Rows) != 1 {
			t.Fatalf("missing %s: %+v %v", kind, page, err)
		}
	}
}

func TestFactorDraftEditsEffectivePolicyWithoutMaterializingDefaults(t *testing.T) {
	raw := `# Keep this comment
run_policy:
  - {name: other, engine: time_series, capital_weight: 0.5}
  - name: named-run
    engine: factor
    capital_weight: 0.5
    params: {window: 30, k: 3}
    factor:
      definition: momentum-vol
      research: {panel: all}
`
	args := &ParamsArgs{
		Configs: map[string]string{
			"@config.yml":       "run_policy: [{name: another}]",
			"@config.local.yml": raw,
			"@extra.yml":        "wallet_amounts: {USD: 10000}",
		},
		Paths: []string{"@config.yml", "@config.local.yml", "@extra.yml"},
	}
	draft, err := EditParams(args)
	if err != nil || draft.Path != "@config.local.yml" || len(draft.Policies) != 1 || draft.Config != "" {
		t.Fatalf("draft = %+v, %v", draft, err)
	}
	item := draft.Policies[0]
	if item.Index != 1 || item.Values["window"] != 30 || item.Values["k"] != 3 || item.Values["source_event_decisions"] != false {
		t.Fatalf("wrong policy values: %+v", item)
	}
	args.Index = &item.Index
	args.Changes = map[string]json.RawMessage{"k": json.RawMessage("5"), "panel": json.RawMessage(`"none"`), "source_event_decisions": json.RawMessage("false")}
	edited, err := EditParams(args)
	if err != nil || args.Configs[draft.Path] != raw || !strings.Contains(edited.Config, "# Keep this comment") {
		t.Fatalf("edit = %+v, %v", edited, err)
	}
	unified, parseErr := config.ParseSpec([]byte(edited.Config), edited.Path, config.EnvExpandAll())
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	policy := unified.View().Policies[1]
	if unified.View().Policies[0].Name != "other" || policy.Name != "named-run" || policy.Params["window"] != 30 ||
		policy.Params["k"] != 5 || policy.Factor["research"].(map[string]any)["panel"] != "none" ||
		policy.Factor["decision"].(map[string]any)["source_event_decisions"] != false || policy.Factor["portfolio"] != nil {
		t.Fatalf("CLI YAML did not preserve policy: %+v", policy)
	}
	args.Changes = map[string]json.RawMessage{"window": json.RawMessage("1.5")}
	if _, err := EditParams(args); err == nil {
		t.Fatal("accepted fractional integer")
	}
	args.Changes = map[string]json.RawMessage{"unknown": json.RawMessage("1")}
	if _, err := EditParams(args); err == nil {
		t.Fatal("accepted undeclared field")
	}
}

func TestFactorDraftClearsOptionalDecisionFields(t *testing.T) {
	const raw = `run_policy:
  - name: MomentumVol
    engine: factor
    decision: {source_event_decisions: true, source: kline, timeframe: 1h, delay_ms: 0}
`
	index := 0
	args := &ParamsArgs{
		Configs: map[string]string{"@config.yml": raw},
		Index:   &index,
		Changes: map[string]json.RawMessage{
			"source_event_decisions": json.RawMessage("false"),
			"source":                 json.RawMessage("null"),
			"timeframe":              json.RawMessage("null"),
		},
	}
	result, err := EditParams(args)
	if err != nil {
		t.Fatal(err)
	}
	spec, parseErr := config.ParseSpec([]byte(result.Config), result.Path, config.EnvExpandAll())
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	decision := spec.View().Policies[0].Factor["decision"].(map[string]any)
	if !reflect.DeepEqual(decision, map[string]any{"source_event_decisions": false, "delay_ms": 0}) {
		t.Fatalf("decision = %+v", decision)
	}
}
