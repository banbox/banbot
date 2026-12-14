package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/refdata"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage/storagetest"
)

// TestFXRatesPayloadGolden pins the JSON shape of `tool fx-rates` in both modes.
func TestFXRatesPayloadGolden(t *testing.T) {
	rate := 7.25
	payloads := map[string]any{
		"rates": FXRatesPayload{SchemaVersion: 1, Backend: "timescale", FXRatesPage: &readmodel.FXRatesPage{Pair: "USD/CNY", Base: "USD", Quote: "CNY", Sid: 12,
			Stored: true, Items: []readmodel.FXRateRow{{TimeMs: 1767571200000, KnownMs: 1767657600000, Rate: 7.25, Usable: true}}, Next: "v1.1767657600000"}},
		"rates_not_stored": FXRatesPayload{SchemaVersion: 1, Backend: "questdb", FXRatesPage: &readmodel.FXRatesPage{Pair: "CNY/USD", Base: "CNY", Quote: "USD",
			InverseStored: true, Items: []readmodel.FXRateRow{}}},
		"quotes": FXQuotesPayload{SchemaVersion: 1, Backend: "questdb", FXQuotesPage: &readmodel.FXQuotesPage{From: "CNY", To: "EUR", Base: "USD", Items: []readmodel.FXQuote{
			{AtMs: 1767657600000, OK: true, Rate: &rate, Source: readmodel.FXSourceStored, Legs: []refdata.FXLeg{
				{Pair: "USD/CNY", Inverse: true, Stored: 7.25, KnownMS: 1767657600000, Used: 1 / 7.25, From: "CNY", To: "USD"},
				{Pair: "EUR/USD", Inverse: true, Stored: 1.1, KnownMS: 1767657600000, Used: 1 / 1.1, From: "USD", To: "EUR"}}},
			{AtMs: 1767571199999, OK: false, Source: readmodel.FXSourceUnavailable, Legs: []refdata.FXLeg{}}}}},
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payloads), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "fx_payloads.golden.json")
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
		t.Fatalf("the fx-rates JSON shape changed; review and run go test ./cli/tool -run TestFXRatesPayloadGolden -update\n%s", raw)
	}
}

func TestFXRatesRejectsBadArguments(t *testing.T) {
	for name, args := range map[string][]string{
		"no pair":             {},
		"no quote":            {"--base", "USD"},
		"engine flag in raw":  {"--base", "USD", "--quote", "CNY", "--at-ms", "5"},
		"via without engine":  {"--base", "USD", "--quote", "CNY", "--via", "EUR"},
		"step without engine": {"--base", "USD", "--quote", "CNY", "--step-ms", "5"},
	} {
		e := runJSON(t, NewFXRates(), append(args, "--json"))
		if e.Error == nil || e.Error.Code != "invalid_arguments" {
			t.Errorf("%s: %+v exit %q", name, e.Error, e.exit)
		}
	}
}

func TestRealDBQuestFXRatesCommand(t *testing.T) {
	realDBFXRatesCommand(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleFXRatesCommand(t *testing.T) {
	realDBFXRatesCommand(t, ormtest.RealDBPgEnv, "timescale")
}

func realDBFXRatesCommand(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	run := strings.ToUpper(ormtest.RealDBRunID())
	a, b, c := "A"+run, "B"+run, "C"+run
	const day = int64(86_400_000)
	d0 := int64(19_000) * day
	pair := refdata.FXInstrument(a, b)
	if err := seed.Catalog.EnsureInstruments(ctx, []*orm.Instrument{pair}); err != nil {
		t.Fatal(err)
	}
	ins := seed.Catalog.Get(orm.ScopeCustom, pair.Symbol)
	var recs []*orm.DataRecord
	for i, rate := range []float64{2, 4} {
		ts := d0 + int64(i)*day
		recs = append(recs, &orm.DataRecord{Sid: ins.ID, TimeMS: ts, EndMS: ts + day, Closed: true, Values: map[string]any{refdata.FieldFXRate: rate}})
	}
	if err := series.NewSeriesStore(series.NewSeriesRepo(st)).WriteBatch(ctx, refdata.NewFXRateSeriesInfo(), ins, recs); err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\nbase_currency: %s\nfx_rates:\n  %s/%s: 3\n", os.Getenv(env), dbType, b, b, c)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	run2 := func(args ...string) json.RawMessage {
		t.Helper()
		e := runJSON(t, NewFXRates(), append(args, "--json", "--no-default", "--config", cfgPath))
		if e.Error != nil || e.exit != "" {
			t.Fatalf("%v: error %+v exit %q", args, e.Error, e.exit)
		}
		return e.Data
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		var raw struct {
			SchemaVersion int `json:"schema_version"`
			Items         []struct {
				Rate float64 `json:"rate"`
			} `json:"items"`
		}
		if err := json.Unmarshal(run2("--base", a, "--quote", b), &raw); err != nil {
			t.Fatal(err)
		}
		if len(raw.Items) == 2 {
			if raw.SchemaVersion != readmodel.SchemaVersion || raw.Items[1].Rate != 4 {
				t.Fatalf("raw = %+v", raw)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rows never visible: %+v", raw)
		}
		time.Sleep(100 * time.Millisecond)
	}
	var quotes struct {
		Base  string `json:"base"`
		Items []struct {
			OK     bool     `json:"ok"`
			Rate   *float64 `json:"rate"`
			Source string   `json:"source"`
		} `json:"items"`
	}
	// base_currency of the configuration is the currency to convert through; a fixed rate only answers its own
	// pair (it is no leg of a triangulation), so a->c is unavailable although a->b is stored and b->c is fixed
	if err := json.Unmarshal(run2("--engine", "--base", a, "--quote", c, "--at-ms", fmt.Sprint(d0+2*day)), &quotes); err != nil {
		t.Fatal(err)
	}
	if quotes.Base != b || len(quotes.Items) != 1 || quotes.Items[0].OK || quotes.Items[0].Source != "unavailable" {
		t.Fatalf("a->c = %+v", quotes)
	}
	if err := json.Unmarshal(run2("--engine", "--base", a, "--quote", b, "--at-ms", fmt.Sprint(d0+2*day)), &quotes); err != nil {
		t.Fatal(err)
	}
	if !quotes.Items[0].OK || quotes.Items[0].Source != "stored" || *quotes.Items[0].Rate != 4 {
		t.Fatalf("a->b = %+v", quotes)
	}
	if err := json.Unmarshal(run2("--engine", "--base", b, "--quote", c, "--start-ms", fmt.Sprint(d0), "--end-ms", fmt.Sprint(d0+2*day)), &quotes); err != nil {
		t.Fatal(err)
	}
	if len(quotes.Items) != 2 || quotes.Items[0].Source != "fixed" || *quotes.Items[1].Rate != 3 {
		t.Fatalf("fixed grid = %+v", quotes)
	}
}
