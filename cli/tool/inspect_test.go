package tool

import (
	"testing"

	"github.com/banbox/banbot/config"
)

func TestInspectSummaryRequiresExplicitModelOptIn(t *testing.T) {
	cfg := &config.Config{LLMModels: map[string]*config.LLMModelConfig{
		"parent": {AgentShareTradingData: true},
		"child":  {Extend: "parent"},
	}}
	summary, err := inspectSummarizer(cfg, "", config.EnvExpandAll())
	if summary != nil || err != nil {
		t.Fatal("empty model must disable summaries")
	}
	summary, err = inspectSummarizer(cfg, "child", config.EnvExpandAll())
	if summary != nil || err == nil {
		t.Fatal("child model must explicitly opt in")
	}
}
