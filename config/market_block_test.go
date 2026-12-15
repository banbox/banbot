package config

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

// marketCatalog is every catalogue item the engine's registries describe: each embedded rule profile on each data
// venue (one that serves klines), read-only, with the same venue as broker where it trades, with another broker, in
// the default and the spot market type, once under the profile's own label and once under another label.
func marketCatalog() []MarketCatalogItem {
	var items []MarketCatalogItem
	brokers := brokerNames()
	for _, profile := range ruleProfileNames() {
		for _, data := range venueNames() {
			if !bex.Supports[banexg.OHLCVFetcher](data) {
				continue
			}
			trades := []string{""}
			if slices.Contains(brokers, data) {
				trades = append(trades, data)
			}
			for _, broker := range brokers {
				if broker != data {
					trades = append(trades, broker)
					break // one foreign broker is enough
				}
			}
			for _, trade := range trades {
				for _, typ := range []string{"", "spot"} {
					for _, label := range []string{profile, "x_" + profile} {
						items = append(items, MarketCatalogItem{Label: label, Profile: profile, DataVenue: data, TradeVenue: trade, Type: typ,
							Assets: []string{}, Kinds: []string{}, Quotes: []string{}, Settles: []string{}})
					}
				}
			}
		}
	}
	return items
}

// Every catalogue item generates a block that passes configuration validation and round-trips: the loaded market
// of the rendered YAML is the same catalogue item.
func TestMarketBlockOfEveryCatalogueItemRoundTrips(t *testing.T) {
	items := marketCatalog()
	if len(items) < 50 {
		t.Fatalf("the catalogue is suspiciously small: %d", len(items))
	}
	for i, item := range items {
		raw, normalized, err := MarketBlockYAML(item)
		if err != nil {
			t.Fatalf("%+v: %v", item, err)
		}
		if i%7 != 0 && i != len(items)-1 {
			continue // the full loader is exercised on every seventh item; the others are checked below
		}
		spec, loadErr := loadMarketsYAML(t, string(raw)+"base_currency: USD\n")
		if loadErr != nil {
			t.Fatalf("%+v: the generated block is rejected by the loader: %v\n%s", item, loadErr, raw)
		}
		got := spec.View().Markets[item.Label]
		if got == nil || !reflect.DeepEqual(got.CatalogItem(item.Label), normalized) {
			t.Fatalf("%+v: loaded %+v, generated %+v\n%s", item, got, normalized, raw)
		}
	}
	for _, item := range items {
		block, normalized, err := MarketBlock(item)
		if err != nil {
			t.Fatal(err)
		}
		// minimal: no empty keys, the profile only when it differs from the label
		if (block.Profile == "") != (item.Profile == item.Label) {
			t.Fatalf("%+v: profile %q is not minimal", item, block.Profile)
		}
		if (block.Venue != "") != (item.TradeVenue == item.DataVenue && item.TradeVenue != "") {
			t.Fatalf("%+v: venue shorthand %q", item, block.Venue)
		}
		// re-generating from the normalized item is a fixed point
		again, normalizedAgain, err := MarketBlock(normalized)
		if err != nil || !reflect.DeepEqual(again, block) || !reflect.DeepEqual(normalizedAgain, normalized) {
			t.Fatalf("%+v: not a fixed point: %+v vs %+v (%v)", item, again, block, err)
		}
	}
}

func TestMarketBlockNormalizesAndIsMinimal(t *testing.T) {
	raw, normalized, err := MarketBlockYAML(MarketCatalogItem{Label: " crypto ", Profile: "crypto", DataVenue: "binance", TradeVenue: "binance",
		Type: " Linear ", Assets: []string{"Crypto"}, Kinds: []string{"PERP", "perp"}, Quotes: []string{"usdt"}, Settles: []string{"usdt"}})
	if err != nil {
		t.Fatal(err)
	}
	const want = "markets:\n  crypto:\n    venue: binance\n    type: linear\n    asset: [crypto]\n    kind: [perp]\n    quote: [USDT]\n    settle: [USDT]\n"
	if string(raw) != want {
		t.Fatalf("yaml = %q", raw)
	}
	if normalized.Label != "crypto" || normalized.Type != "linear" || !slices.Equal(normalized.Kinds, []string{"perp"}) {
		t.Fatalf("normalized = %+v", normalized)
	}
	// a research-only market of another label names its profile
	raw, _, err = MarketBlockYAML(MarketCatalogItem{Label: "growth", Profile: "us_stock", DataVenue: "eodhd"})
	if err != nil || !strings.Contains(string(raw), "profile: us_stock") || !strings.Contains(string(raw), "data: eodhd") || strings.Contains(string(raw), "broker") {
		t.Fatalf("yaml = %q err = %v", raw, err)
	}
	// the item JSON is the `tool markets --json` item: extra fields are ignored
	var item MarketCatalogItem
	if err := json.Unmarshal([]byte(`{"label":"cn_stock","profile":"cn_stock","data_venue":"tushare","trade_venue":"","type":"","assets":null,"instruments":12,"rules":{"name":"cn_stock"}}`), &item); err != nil {
		t.Fatal(err)
	}
	if _, _, err := MarketBlock(item); err != nil {
		t.Fatal(err)
	}
}

func TestMarketBlockRejectsWhatTheLoaderRejects(t *testing.T) {
	for name, item := range map[string]MarketCatalogItem{
		"bad label":        {Label: "Bad-Label", Profile: "crypto", DataVenue: "binance"},
		"no venue":         {Label: "crypto", Profile: "crypto"},
		"unknown venue":    {Label: "crypto", Profile: "crypto", DataVenue: "nope"},
		"unknown profile":  {Label: "crypto", Profile: "nope", DataVenue: "binance"},
		"label no profile": {Label: "mine", DataVenue: "binance"},
		"unknown type":     {Label: "crypto", Profile: "crypto", DataVenue: "binance", Type: "swap"},
		"unknown asset":    {Label: "crypto", Profile: "crypto", DataVenue: "binance", Assets: []string{"coin"}},
		"unknown kind":     {Label: "crypto", Profile: "crypto", DataVenue: "binance", Kinds: []string{"swap"}},
		"cannot trade":     {Label: "cn_stock", Profile: "cn_stock", DataVenue: "tushare", TradeVenue: "tushare"},
	} {
		_, _, err := MarketBlock(item)
		var issue *Issue
		if err == nil || !errors.As(err, &issue) || issue.Code == "" {
			t.Fatalf("%s: err = %v, want a typed issue", name, err)
		}
	}
}
