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
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/banbox/banbot/orm/readmodel/readmodeltest"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/spf13/cobra"
)

func TestRealDBQuestSuggestAndMarketBlock(t *testing.T) {
	realDBSuggestAndBlock(t, ormtest.RealDBQuestEnv, "questdb")
}

func TestRealDBTimescaleSuggestAndMarketBlock(t *testing.T) {
	realDBSuggestAndBlock(t, ormtest.RealDBPgEnv, "timescale")
}

// realDBSuggestAndBlock runs tool suggest-values on a stored future through the command line and feeds the item
// `tool markets` reports to `tool market-block`, against the real backend.
func realDBSuggestAndBlock(t *testing.T, env, dbType string) {
	st, dataDir := storagetest.RealDBOpen(t, env, dbType)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	seed := readmodeltest.Seed(ctx, t, st, dataDir)
	fut := readmodeltest.SeedFutureBars(ctx, t, st, seed)
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	yml := fmt.Sprintf("database:\n  url: %q\n  db_type: %s\nmarkets:\n  cn_future:\n    venue: %s\n    profile: cn_future\n    asset: [future]\n", os.Getenv(env), dbType, seed.Scope)
	if err := os.WriteFile(cfgPath, []byte(yml), 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"--json", "--no-default", "--config", cfgPath}
	run := func(cmd *cobra.Command, args ...string) envelope {
		return runJSON(t, cmd, append(args, base...))
	}

	var got struct {
		SchemaVersion int    `json:"schema_version"`
		Backend       string `json:"backend"`
		Note          string `json:"note"`
		Inputs        struct {
			Price      float64 `json:"price"`
			Multiplier float64 `json:"multiplier"`
			AsOfMs     int64   `json:"as_of_ms"`
		} `json:"inputs"`
		Items []struct {
			Name   string   `json:"name"`
			Value  *float64 `json:"value"`
			Reason string   `json:"reason"`
		} `json:"items"`
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		e := run(NewSuggestValues(), "--sid", fmt.Sprint(fut.Sid), "--market", "cn_future")
		if e.Error != nil {
			t.Fatalf("%+v", e.Error)
		}
		got.Inputs.Price = 0
		if err := json.Unmarshal(e.Data, &got); err != nil {
			t.Fatal(err)
		}
		if got.Inputs.Price == fut.Closes[2] || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if got.SchemaVersion != 1 || got.Backend != map[string]string{"questdb": "questdb", "timescale": "timescale"}[dbType] || got.Note == "" ||
		got.Inputs.Price != 3900 || got.Inputs.Multiplier != 10 || got.Inputs.AsOfMs != fut.Times[2]+86_400_000 {
		t.Fatalf("suggest-values = %+v", got)
	}
	if len(got.Items) != 5 || got.Items[0].Name != "lot_notional" || got.Items[0].Value == nil || *got.Items[0].Value != 39000 {
		t.Fatalf("items = %+v", got.Items)
	}
	for name, c := range map[string]struct {
		args []string
		code string
	}{
		"unknown sid":     {[]string{"--sid", "2000000000", "--profile", "cn_future"}, "not_found"},
		"unknown market":  {[]string{"--sid", fmt.Sprint(fut.Sid), "--market", "nope"}, "invalid_arguments"},
		"unknown profile": {[]string{"--sid", fmt.Sprint(fut.Sid), "--profile", "nope"}, "invalid_arguments"},
		"both":            {[]string{"--sid", fmt.Sprint(fut.Sid), "--profile", "cn_future", "--market", "cn_future"}, "invalid_arguments"},
		"no sid":          {[]string{"--profile", "cn_future"}, "invalid_arguments"},
	} {
		if e := run(NewSuggestValues(), c.args...); e.Error == nil || e.Error.Code != c.code {
			t.Errorf("%s: %+v, want %s", name, e, c.code)
		}
	}

	// the item `tool markets` lists generates a block that loads back to the same market
	e := run(NewMarkets())
	var markets struct {
		Markets []json.RawMessage `json:"markets"`
	}
	if e.Error != nil || json.Unmarshal(e.Data, &markets) != nil || len(markets.Markets) != 1 {
		t.Fatalf("markets = %+v %s", e.Error, e.Data)
	}
	// the seeded scope is a test venue the registry does not know: a real data venue stands in, and the block of the
	// unknown one is a typed rejection
	var asMap map[string]any
	_ = json.Unmarshal(markets.Markets[0], &asMap)
	unknown, _ := json.Marshal(asMap)
	bad := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(bad, unknown, 0o600); err != nil {
		t.Fatal(err)
	}
	if e := runJSON(t, NewMarketBlock(), []string{"--item", bad, "--json"}); e.Error == nil || e.Error.Code != "invalid_market" {
		t.Fatalf("unregistered venue: %+v", e)
	}
	asMap["data_venue"] = "tushare"
	asMap["trade_venue"] = ""
	markets.Markets[0], _ = json.Marshal(asMap)
	itemFile := filepath.Join(t.TempDir(), "item.json")
	if err := os.WriteFile(itemFile, markets.Markets[0], 0o600); err != nil {
		t.Fatal(err)
	}
	e = runJSON(t, NewMarketBlock(), []string{"--item", itemFile, "--json"})
	var block MarketBlockPayload
	if e.Error != nil || json.Unmarshal(e.Data, &block) != nil || block.Item.Label != "cn_future" || block.Item.DataVenue != "tushare" {
		t.Fatalf("market-block = %+v %s", e.Error, e.Data)
	}
	var listed config.MarketCatalogItem
	_ = json.Unmarshal(markets.Markets[0], &listed)
	listed.DataVenue = "tushare"
	if block.Item.Profile != listed.Profile || block.Item.Assets[0] != "future" {
		t.Fatalf("round trip: %+v vs %+v", block.Item, listed)
	}
}

func TestSuggestPayloadGolden(t *testing.T) {
	v := func(x float64) *float64 { return &x }
	payload := SuggestPayload{SchemaVersion: 1, Backend: "timescale", Note: suggestNote, Suggestions: &readmodel.Suggestions{
		Sid: 7, Symbol: "rb2601", Profile: "cn_future", Kind: "future", Quote: "CNY", Settle: "CNY", Lots: 10,
		Inputs: readmodel.SuggestInputs{Multiplier: 10, LotQty: 1, MinQty: 1, MarginRate: 0.13, Price: 3900, PriceBarMs: 1768003200000, PriceTimeframe: "1d", AsOfMs: 1768089600000},
		Items: []readmodel.Suggestion{
			{Name: "lot_notional", Value: v(39000), Currency: "CNY", Formula: "lot_qty x multiplier x price"},
			{Name: "lot_margin", Value: nil, Currency: "CNY", Formula: "InitMargin of one lot", Reason: "missing_margin"},
		}}}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payload), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "suggest_values.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(raw) {
		t.Fatalf("the suggest-values JSON shape changed (go test ./cli/tool -run TestSuggestPayloadGolden -update): %v\n%s", err, raw)
	}
}
