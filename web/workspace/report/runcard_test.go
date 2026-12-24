package report

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	ormu "github.com/banbox/banbot/orm/ormu"
)

// The report detail (served to the UI and to the MCP backtest summary) carries the run card as written.
func TestDetailCarriesRunCard(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "task")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	svc := NewService(Deps{Layout: func() Layout { return Layout{BacktestDir: root, DataDir: root} },
		Task: func(context.Context, int64) (*ormu.Task, error) {
			return &ormu.Task{ID: 1, Path: "task", Status: ormu.BtStatusDone}, nil
		}})
	for _, c := range []struct {
		body string
		want bool
	}{{"", false}, {`{"schema_version":2}`, false}, {`not json`, false}, {`{"schema_version":1,"config_hash":"h"}`, true}} {
		if c.body != "" {
			if err := os.WriteFile(filepath.Join(dir, "run_card.json"), []byte(c.body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		out, err := svc.Detail(context.Background(), 1, false)
		if err != nil {
			t.Fatal(err)
		}
		card, ok := out["run_card"].(json.RawMessage)
		if ok != c.want || (ok && string(card) != c.body) {
			t.Fatalf("body %q: run_card=%s present=%v", c.body, card, ok)
		}
	}
}
