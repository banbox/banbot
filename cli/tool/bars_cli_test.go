package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

// TestBarsPayloadGolden pins the JSON shape of `tool bars` in every mode: field names, nesting, empty lists
// (never null) and the schema_version.
func TestBarsPayloadGolden(t *testing.T) {
	bar := readmodel.Bar{TimeMs: 1767576600000, EndMs: 1767576660000, Values: map[string]any{"open": 10.5, "close": 11.0, "volume": 3.0, "limit_up": nil, "p51_ext": 4.0}}
	payloads := map[string]any{
		"bars": BarsPayload{SchemaVersion: 1, Backend: "timescale", Sid: 7, Symbol: "600519.SH", Timeframe: "1m", Adjust: "pre", AnchorMs: 1767663000000,
			Columns: []string{"open", "close", "volume", "limit_up", "p51_ext"}, Items: []readmodel.Bar{bar}, Next: "v1.1767576660000"},
		"bars_empty": BarsPayload{SchemaVersion: 1, Backend: "questdb", Sid: 7, Symbol: "600519.SH", Timeframe: "1d", Adjust: "none", Columns: []string{"open"}, Items: []readmodel.Bar{}},
		"unfinished": UnfinishedPayload{SchemaVersion: 1, Backend: "questdb", Sid: 7, Timeframe: "5m", Unfinished: &readmodel.UnfinishedBar{
			Bar:    ormtestRow(1767576600000, 1767576900000, map[string]any{"open": 1.5, "high": 2.5, "low": 1.25, "close": 2.0, "volume": 7.0}),
			StopMs: 1767576800000, ExpireMs: 1767576840000, Fresh: false}},
		"unfinished_none": UnfinishedPayload{SchemaVersion: 1, Backend: "timescale", Sid: 7, Timeframe: "1h"},
		"coverage": BarCoveragePayload{SchemaVersion: 1, Backend: "timescale", BarCoverage: &readmodel.BarCoverage{Sid: 7, Timeframe: "1m",
			StartMs: 100, EndMs: 1100, Covered: []readmodel.Span{{StartMs: 100, StopMs: 400}}, Empty: []readmodel.Span{{StartMs: 400, StopMs: 450}},
			Gaps: []readmodel.Span{{StartMs: 450, StopMs: 1100}}}},
		"factors":       FactorsPayload{SchemaVersion: 1, Backend: "questdb", Sid: 7, Points: []readmodel.AdjustPoint{{StartMs: 1767663000000, Factor: 2, Share: 1}}},
		"factors_empty": FactorsPayload{SchemaVersion: 1, Backend: "questdb", Sid: 7, Points: []readmodel.AdjustPoint{}},
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payloads), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "bars_payloads.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != string(raw) {
		t.Fatalf("the bars JSON shape changed; review and run go test ./cli/tool -run TestBarsPayloadGolden -update\n%s", raw)
	}
}

func TestBarsRejectsBadArguments(t *testing.T) {
	for name, args := range map[string][]string{
		"no sid":         {"--timeframe", "1m"},
		"no timeframe":   {"--sid", "7"},
		"two modes":      {"--sid", "7", "--timeframe", "1m", "--coverage", "--unfinished"},
		"factors + bars": {"--sid", "7", "--factors", "--unfinished"},
	} {
		cmd := NewBars()
		e := runJSON(t, cmd, append(args, "--json"))
		if e.Error == nil || e.Error.Code != "invalid_arguments" {
			t.Errorf("%s: %+v exit %q", name, e.Error, e.exit)
		}
	}
}

func TestRealDBQuestBarsCommand(t *testing.T) {
	realDBBarsCommand(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleBarsCommand(t *testing.T) {
	realDBBarsCommand(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBBarsCommand runs `tool bars --json` against a seeded real database through a configuration file.
func realDBBarsCommand(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	bars := readmodeltest.SeedBars(ctx, t, st, seed)
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\n", os.Getenv(env), dbType)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	sid := fmt.Sprint(bars.Sid)
	run := func(args ...string) json.RawMessage {
		t.Helper()
		e := runJSON(t, NewBars(), append(args, "--json", "--no-default", "--config", cfgPath, "--sid", sid))
		if e.Error != nil || e.exit != "" || e.Version != cmdkit.SchemaVersion {
			t.Fatalf("%v: error %+v exit %q version %d", args, e.Error, e.exit, e.Version)
		}
		return e.Data
	}
	var page struct {
		SchemaVersion int    `json:"schema_version"`
		Backend       string `json:"backend"`
		Symbol        string `json:"symbol"`
		Adjust        string `json:"adjust"`
		Next          string `json:"next"`
		Items         []struct {
			TimeMs int64          `json:"time_ms"`
			EndMs  int64          `json:"end_ms"`
			Values map[string]any `json:"values"`
		} `json:"items"`
	}
	eventually := func(what string, check func() error) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			err := check()
			if err == nil {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	eventually("bars", func() error {
		page.Items = nil
		if err := json.Unmarshal(run("--timeframe", "1m", "--limit", "70", "--fields", "close,"+bars.Ext), &page); err != nil {
			return err
		}
		if len(page.Items) != 70 {
			return fmt.Errorf("%d rows", len(page.Items))
		}
		return nil
	})
	if page.SchemaVersion != readmodel.SchemaVersion || page.Backend != map[string]string{"questdb": "questdb", "timescale": "timescale"}[dbType] ||
		page.Symbol != "600519.SH" || page.Adjust != "none" || page.Next == "" || page.Items[0].TimeMs != bars.Times[0] || len(page.Items[0].Values) != 2 {
		t.Fatalf("bars page = %+v", page)
	}
	if _, ok := page.Items[0].Values[bars.Ext]; !ok {
		t.Fatalf("extension column missing: %+v", page.Items[0].Values)
	}
	var next struct {
		Items []struct {
			TimeMs int64 `json:"time_ms"`
		} `json:"items"`
	}
	if err := json.Unmarshal(run("--timeframe", "1m", "--limit", "70", "--cursor", page.Next), &next); err != nil || len(next.Items) != 70 || next.Items[0].TimeMs != bars.Times[70] {
		t.Fatalf("second page = %+v err=%v", next, err)
	}
	var post struct {
		Adjust string `json:"adjust"`
	}
	if err := json.Unmarshal(run("--timeframe", "1m", "--limit", "2", "--adjust", "post"), &post); err != nil || post.Adjust != "post" {
		t.Fatalf("post = %+v err=%v", post, err)
	}
	var un struct {
		Unfinished *struct {
			Bar struct {
				TimeMs int64          `json:"time_ms"`
				Values map[string]any `json:"values"`
			} `json:"bar"`
		} `json:"unfinished"`
	}
	eventually("unfinished", func() error {
		un.Unfinished = nil
		if err := json.Unmarshal(run("--timeframe", "5m", "--unfinished"), &un); err != nil {
			return err
		}
		if un.Unfinished == nil {
			return fmt.Errorf("no cached bar")
		}
		return nil
	})
	if un.Unfinished.Bar.TimeMs != bars.Unfinished.Time || un.Unfinished.Bar.Values["close"] != bars.Unfinished.Close {
		t.Fatalf("unfinished = %+v", un.Unfinished)
	}
	var cov struct {
		Covered []readmodel.Span `json:"covered"`
		Gaps    []readmodel.Span `json:"gaps"`
	}
	eventually("coverage", func() error {
		cov.Covered = nil
		if err := json.Unmarshal(run("--timeframe", "1m", "--coverage", "--start-ms", fmt.Sprint(bars.DayStarts[0]-3_600_000), "--end-ms", fmt.Sprint(bars.DayStarts[2]+7_200_000)), &cov); err != nil {
			return err
		}
		if len(cov.Covered) == 0 {
			return fmt.Errorf("no covered span yet")
		}
		return nil
	})
	if len(cov.Gaps) == 0 {
		t.Fatalf("coverage = %+v", cov)
	}
	var factors struct {
		Points []readmodel.AdjustPoint `json:"points"`
	}
	if err := json.Unmarshal(run("--factors"), &factors); err != nil || len(factors.Points) != 1 || factors.Points[0].Factor != bars.Factor {
		t.Fatalf("factors = %+v err=%v", factors, err)
	}
	// a bad argument of the read model is invalid_arguments, not a database failure
	e := runJSON(t, NewBars(), []string{"--json", "--no-default", "--config", cfgPath, "--sid", sid, "--timeframe", "7x"})
	if e.Error == nil || e.Error.Code != "invalid_arguments" {
		t.Fatalf("bad timeframe: %+v exit %q", e.Error, e.exit)
	}
}

func ormtestRow(timeMs, endMs int64, values map[string]any) *orm.DataSeries {
	return &orm.DataSeries{TimeMS: timeMs, EndMS: endMs, Values: values}
}
