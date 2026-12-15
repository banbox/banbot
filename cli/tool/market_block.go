package tool

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"gopkg.in/yaml.v3"
)

// MarketBlockPayload is the payload of `tool market-block`: the minimal valid `markets.<label>` block of a market
// catalogue item, as YAML and as a tree, with the normalized item it stands for.
type MarketBlockPayload struct {
	SchemaVersion int                      `json:"schema_version"`
	Item          config.MarketCatalogItem `json:"item"`
	Block         map[string]any           `json:"block"`
	YAML          string                   `json:"yaml"`
}

// NewMarketBlock is `tool market-block`: it generates the `markets.<label>` block of a market catalogue item, the
// facts `tool markets --json` reports (label, profile, data and trade venue, type and the asset, kind, quote and
// settle filters), through the rules the configuration loader applies, so the block cannot drift from what the
// engine accepts. It reads no configuration and no database.
func NewMarketBlock() *cobra.Command {
	var item config.MarketCatalogItem
	var file string
	cmd := &cobra.Command{Use: "market-block", Short: "generate the minimal valid markets.<label> block of a market catalogue item", Args: cobra.NoArgs}
	f := cmd.Flags()
	f.StringVar(&file, "item", "", "catalogue item as JSON (a `tool markets --json` item), a file or - for stdin; replaces the flags below")
	f.StringVar(&item.Label, "label", "", "market label (lower-case letters, digits, _)")
	f.StringVar(&item.Profile, "profile", "", "rule profile (default: the label when it is an embedded profile)")
	f.StringVar(&item.DataVenue, "data", "", "venue the klines and reference data come from")
	f.StringVar(&item.TradeVenue, "broker", "", "venue orders go to (empty: research and backtest only; the same venue as --data writes the `venue` shorthand)")
	f.StringVar(&item.Type, "type", "", "venue market type: spot margin linear inverse option (empty: the venue default)")
	f.StringSliceVar(&item.Assets, "asset", nil, "asset class filter")
	f.StringSliceVar(&item.Kinds, "kind", nil, "contract form filter: spot perp future option")
	f.StringSliceVar(&item.Quotes, "quote", nil, "quote currency filter")
	f.StringSliceVar(&item.Settles, "settle", nil, "settlement currency filter")
	build := func(cmd *cobra.Command) (*MarketBlockPayload, []byte, error) {
		if file != "" {
			itemFlags := 0
			cmd.Flags().Visit(func(f *pflag.Flag) {
				if f.Name != "item" && f.Name != "json" {
					itemFlags++
				}
			})
			if itemFlags > 0 {
				return nil, nil, cmdkit.Fail("invalid_arguments", "Use --item alone, or the flags without it.")
			}
			var raw []byte
			var err error
			if file == "-" {
				raw, err = io.ReadAll(io.LimitReader(cmd.InOrStdin(), 1<<20))
			} else {
				raw, err = os.ReadFile(file)
			}
			if err != nil {
				return nil, nil, cmdkit.Fail("invalid_arguments", "Could not read the item.")
			}
			item = config.MarketCatalogItem{}
			if err := json.Unmarshal(raw, &item); err != nil {
				return nil, nil, cmdkit.Fail("invalid_arguments", "The item is not valid JSON of a catalogue item.")
			}
		}
		if item.Label == "" {
			return nil, nil, cmdkit.Fail("invalid_arguments", "Specify --label (or --item).")
		}
		raw, normalized, err := config.MarketBlockYAML(item)
		if err != nil {
			details := map[string]any{"issues": config.IssuesOf(err)}
			return nil, nil, cmdkit.FailWith("invalid_market", fmt.Sprintf("The market item is not valid: %v", err), details)
		}
		var doc struct {
			Markets map[string]map[string]any `yaml:"markets"`
		}
		if err := yaml.NewDecoder(bytes.NewReader(raw)).Decode(&doc); err != nil {
			return nil, nil, err
		}
		return &MarketBlockPayload{SchemaVersion: config.MarketCatalogItemSchemaVersion, Item: normalized, Block: doc.Markets[normalized.Label], YAML: string(raw)}, raw, nil
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		_, raw, err := build(cmd)
		if err != nil {
			return err
		}
		_, err = cmd.OutOrStdout().Write(raw)
		return err
	}
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		payload, _, err := build(cmd)
		if err != nil {
			return nil, err
		}
		return payload, nil
	})
	return cmd
}
