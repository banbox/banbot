package config

import (
	"bytes"
	"fmt"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// MarketCatalogItemSchemaVersion is the schema_version of the JSON of `tool market-block`. Adding a field does not bump it.
const MarketCatalogItemSchemaVersion = 1

// MarketCatalogItem is one market of the engine's catalogue: the facts of a `markets.<label>` block. Its JSON is
// the item shape of `tool markets --json` (readmodel.MarketSummary; other fields of that item are ignored), so a
// listed market can be written back as a block.
type MarketCatalogItem struct {
	Label     string `json:"label"`
	Profile   string `json:"profile"`
	DataVenue string `json:"data_venue"`
	// TradeVenue is the venue orders go to; "" = research and backtest only.
	TradeVenue string   `json:"trade_venue"`
	Type       string   `json:"type"`
	Assets     []string `json:"assets"`
	Kinds      []string `json:"kinds"`
	Quotes     []string `json:"quotes"`
	Settles    []string `json:"settles"`
}

// CatalogItem is the catalogue item of a normalized market block (every list is non-nil).
func (m *MarketConfig) CatalogItem(label string) MarketCatalogItem {
	return MarketCatalogItem{
		Label: label, Profile: m.Profile, DataVenue: m.DataVenue(), TradeVenue: m.TradeVenue(), Type: m.Type,
		Assets: nonNilStrings(m.Asset), Kinds: nonNilStrings(m.Kind), Quotes: nonNilStrings(m.Quote), Settles: nonNilStrings(m.Settle),
	}
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}
	return slices.Clone(in)
}

// MarketBlock builds the minimal valid `markets.<label>` block of a catalogue item and validates it with the rules
// the configuration loader applies (venues against the registry, profile, type, asset, kind, quote and settle).
// The block is minimal: `venue` when data and broker are the same venue, else `data` and `broker`; `profile` only
// when it differs from the label (the loader defaults it to the label of an embedded profile); empty filters and
// an empty type are left out. It returns the block and the normalized catalogue item it stands for (lower-case type,
// asset and kind, upper-case quote and settle codes, the profile resolved), or the first problem as a typed Issue.
func MarketBlock(item MarketCatalogItem) (*MarketConfig, MarketCatalogItem, error) {
	label := strings.TrimSpace(item.Label)
	block := &MarketConfig{
		Type: item.Type, Asset: slices.Clone(item.Assets), Kind: slices.Clone(item.Kinds),
		Quote: slices.Clone(item.Quotes), Settle: slices.Clone(item.Settles),
	}
	data, broker, profile := strings.TrimSpace(item.DataVenue), strings.TrimSpace(item.TradeVenue), strings.TrimSpace(item.Profile)
	if data != "" && data == broker {
		block.Venue = data
	} else {
		block.Data, block.Broker = data, broker
	}
	block.Profile = profile
	if err := normalizeMarket(label, block, ruleProfileNames()); err != nil {
		return nil, MarketCatalogItem{}, err
	}
	normalized := block.CatalogItem(label)
	if block.Profile == label {
		block.Profile = "" // the loader resolves an omitted profile to the label of an embedded profile
	}
	return block, normalized, nil
}

// MarketBlockYAML renders the block of a catalogue item as a `markets:` document that can be merged into a
// configuration, with the normalized catalogue item it stands for.
func MarketBlockYAML(item MarketCatalogItem) ([]byte, MarketCatalogItem, error) {
	block, normalized, err := MarketBlock(item)
	if err != nil {
		return nil, MarketCatalogItem{}, err
	}
	var out bytes.Buffer
	encoder := yaml.NewEncoder(&out)
	encoder.SetIndent(2)
	if err := encoder.Encode(map[string]any{"markets": map[string]*MarketConfig{normalized.Label: block}}); err != nil {
		return nil, MarketCatalogItem{}, fmt.Errorf("market block %s: %w", normalized.Label, err)
	}
	if err := encoder.Close(); err != nil {
		return nil, MarketCatalogItem{}, fmt.Errorf("market block %s: %w", normalized.Label, err)
	}
	return out.Bytes(), normalized, nil
}
