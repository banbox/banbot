package dev

import (
	"encoding/json"
	"github.com/banbox/banbot/web/op"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

func TestFactorCatalogAndMCPMatch(t *testing.T) {
	catalog := strategyCatalog().FactorStrategies
	if len(catalog) == 0 {
		t.Fatal("missing factor strategies")
	}
	registry := (&DevServer{}).MCPRegistry()
	for _, want := range catalog {
		for _, args := range []mcpStrategyArgs{{Name: want.ID}, {Name: want.Name, Engine: config.EngineFactor}} {
			got := callMCP(t, registry, mcp.Read, "get_strategy_params", args)
			wantJSON, _ := json.Marshal(want)
			var wantAny any
			_ = json.Unmarshal(wantJSON, &wantAny)
			if got.Error != nil || !reflect.DeepEqual(got.Data, wantAny) {
				t.Fatalf("get_strategy_params(%+v) = %+v, want %+v", args, got, want)
			}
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
	args := &factorDraftArgs{preflightArgs: preflightArgs{
		Configs: map[string]string{
			"@config.yml":       "run_policy: [{name: another}]",
			"@config.local.yml": raw,
			"@extra.yml":        "wallet_amounts: {USD: 10000}",
		},
		Paths: []string{"@config.yml", "@config.local.yml", "@extra.yml"},
	}}
	draft, err := editFactorDraft(args)
	if err != nil || draft.Path != "@config.local.yml" || len(draft.Policies) != 1 || draft.Config != "" {
		t.Fatalf("draft = %+v, %v", draft, err)
	}
	item := draft.Policies[0]
	if item.Index != 1 || item.Values["window"] != 30 || item.Values["k"] != 3 || item.Values["source_event_decisions"] != false {
		t.Fatalf("wrong policy values: %+v", item)
	}
	args.Index = &item.Index
	args.Changes = map[string]json.RawMessage{"k": json.RawMessage("5"), "panel": json.RawMessage(`"none"`), "source_event_decisions": json.RawMessage("false")}
	edited, err := editFactorDraft(args)
	if err != nil || args.Configs[draft.Path] != raw || !strings.Contains(edited.Config, "# Keep this comment") {
		t.Fatalf("edit = %+v, %v", edited, err)
	}
	unified, parseErr := config.ParseUnifiedYAML([]byte(edited.Config), edited.Path)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	policy := unified.RunPolicy[1]
	if unified.RunPolicy[0].Name != "other" || policy.Name != "named-run" || policy.Params["window"] != 30 ||
		policy.Params["k"] != 5 || policy.Factor["research"].(map[string]any)["panel"] != "none" ||
		policy.Factor["decision"].(map[string]any)["source_event_decisions"] != false || policy.Factor["portfolio"] != nil {
		t.Fatalf("CLI YAML did not preserve policy: %+v", policy)
	}
	args.Changes = map[string]json.RawMessage{"window": json.RawMessage("1.5")}
	if _, err := editFactorDraft(args); err == nil {
		t.Fatal("accepted fractional integer")
	}
	args.Changes = map[string]json.RawMessage{"unknown": json.RawMessage("1")}
	if _, err := editFactorDraft(args); err == nil {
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
	args := &factorDraftArgs{
		preflightArgs: preflightArgs{Configs: map[string]string{"@config.yml": raw}},
		Index:         &index,
		Changes: map[string]json.RawMessage{
			"source_event_decisions": json.RawMessage("false"),
			"source":                 json.RawMessage("null"),
			"timeframe":              json.RawMessage("null"),
		},
	}
	result, err := editFactorDraft(args)
	if err != nil {
		t.Fatal(err)
	}
	spec, parseErr := config.ParseUnifiedYAML([]byte(result.Config), result.Path)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	decision := spec.RunPolicy[0].Factor["decision"].(map[string]any)
	if !reflect.DeepEqual(decision, map[string]any{"source_event_decisions": false, "delay_ms": 0}) {
		t.Fatalf("decision = %+v", decision)
	}
}

func TestFactorDraftHTTPAddsPolicyAndRespectsClearedOverlay(t *testing.T) {
	app := fiber.New()
	op.Fiber(app, op.FiberOptions{}, (&DevServer{}).factorParamsOp())
	body := map[string]any{
		"configs": map[string]string{
			"@config.yml":       "run_policy: [{engine: factor, name: momentum-vol}]",
			"@config.local.yml": "run_policy: null",
		},
		"definition": "momentum-vol",
		"paths":      []string{"@config.yml", "@config.local.yml"},
	}
	status, result, err := editorRequest(app, http.MethodPost, "/factor_params_draft", body)
	if err != nil || status != http.StatusOK {
		t.Fatalf("status=%d result=%v err=%v", status, result, err)
	}
	data := result
	if data["path"] != "@config.local.yml" || len(data["policies"].([]any)) != 1 {
		t.Fatalf("wrong configuration layer: %v", data)
	}
	if text := data["config"].(string); !strings.Contains(text, "name: momentum-vol") || strings.Contains(text, "params:") {
		t.Fatalf("defaults were written to the YAML: %s", text)
	}
}
