package dev

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
)

func TestMCPStrategyResearchGuide(t *testing.T) {
	registry := mcp.NewRegistry("test", "UTC")
	op.MCP(registry, devapi.StrategyResearchGuideOp())
	tools := registry.List(mcp.Read)
	if len(tools) != 1 || tools[0].Name != "get_strategy_research_guide" ||
		tools[0].InputSchema.Properties["reference"] == nil || slices.Contains(tools[0].InputSchema.Required, "reference") {
		t.Fatalf("unexpected read tool schema: %#v", tools)
	}
	references := research.References()
	description := tools[0].InputSchema.Properties["reference"].Description
	for _, name := range references {
		if !strings.Contains(description, name) {
			t.Errorf("reference %q is missing from the parameter description", name)
		}
	}
	for args, want := range map[string]string{`{}`: "name: strategy-research", `{"reference":"audit.md"}`: "UPI"} {
		result := registry.Call(t.Context(), mcp.Read, tools[0].Name, json.RawMessage(args))
		var data map[string]any
		if result.Error == nil {
			data = wireData(t, result)
		}
		content, _ := data["content"].(string)
		var names []string
		list, _ := data["references"].([]any)
		for _, name := range list {
			names = append(names, name.(string))
		}
		if result.Error != nil || !strings.Contains(content, want) ||
			data["skill"] != research.Skill || !slices.Equal(names, references) {
			t.Errorf("guide %s returned %#v", args, result)
		}
		if args == "{}" {
			for _, name := range []string{"research_check", "verify_fills.py", "coverage.py", "random_entry_baseline.py"} {
				if !strings.Contains(content, name) {
					t.Errorf("guide does not mention %q", name)
				}
			}
		}
	}
	for _, args := range []string{`{"path":"audit.md"}`, `{"reference":1}`, `{"reference":"../SKILL.md"}`} {
		if result := registry.Call(t.Context(), mcp.Read, tools[0].Name, json.RawMessage(args)); result.Error == nil {
			t.Errorf("accepted invalid arguments %s", args)
		}
	}
	result := registry.Call(t.Context(), mcp.Read, tools[0].Name, json.RawMessage(`{"reference":"missing.md"}`))
	if result.Error == nil || result.Error.Code != mcp.CodeNotFound ||
		!strings.Contains(result.Error.Reason, strings.Join(references, ", ")) {
		t.Errorf("invalid reference returned %#v", result)
	}
}
