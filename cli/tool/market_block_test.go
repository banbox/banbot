package tool

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
)

func TestMarketBlockPayloadGolden(t *testing.T) {
	env := runJSON(t, NewMarketBlock(), []string{"--label", "us_stock", "--data", "eodhd", "--broker", "longbridge", "--asset", "stock,etf", "--quote", "usd", "--json"})
	if env.Error != nil {
		t.Fatalf("%+v", env.Error)
	}
	var payload any
	if err := json.Unmarshal(env.Data, &payload); err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(payload), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "market_block.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(raw) {
		t.Fatalf("the market-block JSON shape changed (go test ./cli/tool -run TestMarketBlockPayloadGolden -update): %v\n%s", err, raw)
	}
}

func TestMarketBlockCommandAcceptsAMarketsItemAndRejectsBadOnes(t *testing.T) {
	file := filepath.Join(t.TempDir(), "item.json")
	if err := os.WriteFile(file, []byte(`{"label":"cn_stock","profile":"cn_stock","data_venue":"tushare","trade_venue":"","type":"","assets":["stock"],"instruments":3}`), 0o600); err != nil {
		t.Fatal(err)
	}
	env := runJSON(t, NewMarketBlock(), []string{"--item", file, "--json"})
	if env.Error != nil || !strings.Contains(string(env.Data), "data: tushare") {
		t.Fatalf("%+v %s", env.Error, env.Data)
	}
	for name, args := range map[string][]string{
		"no label":      {},
		"unknown venue": {"--label", "crypto", "--data", "nope"},
		"item+flags":    {"--item", file, "--label", "x"},
		"missing file":  {"--item", filepath.Join(t.TempDir(), "none.json")},
	} {
		env := runJSON(t, NewMarketBlock(), append(args, "--json"))
		if env.Error == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	env = runJSON(t, NewMarketBlock(), []string{"--label", "crypto", "--data", "nope", "--json"})
	if env.Error == nil || env.Error.Code != "invalid_market" {
		t.Fatalf("%+v", env.Error)
	}
}
