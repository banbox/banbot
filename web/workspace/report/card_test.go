package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	optreport "github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormu"
)

func TestLoadTaskCardPrefersCardAndCachesLegacyAssets(t *testing.T) {
	dir := t.TempDir()
	html := "<script>\nvar chartData = {\"labels\":[],\"datasets\":[{\"label\":\"Real\",\"data\":[1,2,3]},{\"label\":\"Available\",\"data\":[4,5,6]}]}\n</script>"
	if err := os.WriteFile(filepath.Join(dir, "assets.html"), []byte(html), 0o644); err != nil {
		t.Fatal(err)
	}
	reals, used := LoadCard([]string{dir})
	if len(reals) != 3 || len(used) != 3 {
		t.Fatalf("legacy parse = %v %v", reals, used)
	}
	if _, err := optreport.ReadCard(dir); err != nil {
		t.Fatalf("legacy parse must be cached as card.json: %v", err)
	}
	// Once cached the HTML is not needed (reports pruned of assets.html keep their card).
	if err := os.Remove(filepath.Join(dir, "assets.html")); err != nil {
		t.Fatal(err)
	}
	reals, _ = LoadCard([]string{dir})
	if len(reals) != 3 || reals[2] != 3 {
		t.Fatalf("card read = %v", reals)
	}
	if r, u := LoadCard([]string{t.TempDir()}); r != nil || u != nil {
		t.Fatal("report without chart must yield no card")
	}
	if !strings.HasSuffix(optreport.CardFile, ".json") {
		t.Fatal("card file name")
	}
}

func TestAppendCardUsesValidatedSeparateReport(t *testing.T) {
	dataDir := t.TempDir()
	svc := NewService(Deps{Layout: func() Layout { return Layout{BacktestDir: filepath.Join(dataDir, "backtest"), DataDir: dataDir} }})
	dir := filepath.Join(dataDir, "backtest", "abc", "policy_1")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	html := "chartData = {\"labels\":[],\"datasets\":[{\"label\":\"Real\",\"data\":[1,2]}]}\n"
	if err := os.WriteFile(filepath.Join(dir, "assets.html"), []byte(html), 0644); err != nil {
		t.Fatal(err)
	}
	task := &ormu.Task{Path: "abc", Status: ormu.BtStatusDone, Info: `{"separate":true,"reportPaths":["abc/policy_1"]}`}
	row := make(map[string]any)
	svc.appendCard(task, row)
	if len(row["reals"].([]float64)) != 2 {
		t.Fatalf("assets were not loaded from separate report: %#v", row)
	}
}

func TestLoadCardReadsLegacyCardWithoutSchemaVersion(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, optreport.CardFile), []byte(`{"reals":[1,2,3]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	reals, used := LoadCard([]string{dir})
	if len(reals) != 3 || len(used) != 0 {
		t.Fatalf("legacy card = %v %v", reals, used)
	}
}
