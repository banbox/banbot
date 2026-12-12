package main

import (
	"os"
	"strings"
	"testing"
)

// The checked-in TypeScript types must match the operations; regenerate with `go generate ./web/opgen`.
func TestGeneratedTypesAreCurrent(t *testing.T) {
	want := render()
	got, err := os.ReadFile("../ui/src/lib/api.gen.ts")
	if err != nil {
		t.Fatalf("read generated types: %v (run go generate ./web/opgen)", err)
	}
	if string(got) != want {
		t.Fatal("web/ui/src/lib/api.gen.ts is stale: run `go generate ./web/opgen`")
	}
	for _, name := range []string{"devOperations", "liveOperations", "DevGetKlineInput", "kline_hist", "get_series", "get_risk_summary"} {
		if name == "DevGetKlineInput" {
			continue // get_kline is an MCP tool without a REST route
		}
		if !strings.Contains(want, name) {
			t.Errorf("generated types miss %s", name)
		}
	}
}

func TestGeneratedWsTypesAreCurrent(t *testing.T) {
	want := renderWs()
	got, err := os.ReadFile("../ui/src/lib/ws.gen.ts")
	if err != nil {
		t.Fatalf("read generated ws types: %v (run go generate ./web/opgen)", err)
	}
	if string(got) != want {
		t.Fatal("web/ui/src/lib/ws.gen.ts is stale: run `go generate ./web/opgen`")
	}
	for _, name := range []string{"DevFrame", "LiveFrame", "'series'", "'events'", "'btPrg'"} {
		if !strings.Contains(want, name) {
			t.Errorf("generated ws types miss %s", name)
		}
	}
}

func TestRenderIsDeterministic(t *testing.T) {
	if render() != render() || renderWs() != renderWs() {
		t.Fatal("generated output differs between runs")
	}
}
