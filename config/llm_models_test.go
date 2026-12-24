package config

import "testing"

func TestLLMModelPricingAndCutoff(t *testing.T) {
	price, free := 3.0, 0.0
	models := map[string]*LLMModelConfig{
		"base":  {PriceIn: &price, PriceOut: &price, PriceCacheRead: &price, KnowledgeCutoff: "2026-01-31"},
		"child": {Extend: "base", PriceOut: &free},
	}
	if err := ResolveLLMModels(models); err != nil {
		t.Fatal(err)
	}
	child := models["child"]
	if *child.PriceIn != 3 || *child.PriceOut != 0 || *child.PriceCacheRead != 3 || child.KnowledgeCutoff != "2026-01-31" {
		t.Fatalf("inheritance: %+v", child)
	}
	negative := -1.0
	for _, bad := range []*LLMModelConfig{{PriceIn: &negative}, {KnowledgeCutoff: "2026-1-1"}} {
		if err := ResolveLLMModels(map[string]*LLMModelConfig{"bad": bad}); err == nil {
			t.Errorf("%+v: want error", bad)
		}
	}
}
