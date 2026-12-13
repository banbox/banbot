package tool

import (
	"context"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// SymbolsOptions are the flags of `tool symbols`.
type SymbolsOptions struct {
	cmdkit.ConfigSourceFlags
	Exchange string
	Kind     string
	Match    string
	After    int32
	Limit    int
}

func (o *SymbolsOptions) Bind(fs *pflag.FlagSet) {
	o.ConfigSourceFlags.Bind(fs)
	fs.StringVar(&o.Exchange, "exchange", "", "exchange identifier")
	fs.StringVar(&o.Kind, "kind", "", "filter by contract form: spot, perp, future or option")
	fs.StringVar(&o.Match, "symbol", "", "filter by case-insensitive symbol substring")
	fs.Int32Var(&o.After, "after-id", 0, "return SIDs greater than this cursor")
	fs.IntVar(&o.Limit, "limit", 100, "maximum rows (1 to 500)")
}

func (o *SymbolsOptions) Validate() error {
	if strings.TrimSpace(o.Exchange) == "" || o.After < 0 || o.Limit < 1 || o.Limit > 500 {
		return cmdkit.Fail("invalid_arguments", "Specify --exchange, a non-negative cursor and a limit from 1 to 500.")
	}
	return nil
}

// NewSymbols is `tool symbols`: it lists persisted instruments by SID.
func NewSymbols() *cobra.Command {
	options := &SymbolsOptions{}
	cmd := &cobra.Command{Use: "symbols", Short: "list persisted instruments by SID", Args: cobra.NoArgs}
	options.Bind(cmd.Flags())
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if err := options.Validate(); err != nil {
			return nil, err
		}
		return cmdkit.QueryMarket(cmd.Context(), &options.ConfigSourceFlags, func(ctx context.Context, q *storage.Queries) (any, error) {
			rows, err := catalog.On(q).ListInstruments(ctx, options.Exchange)
			if err != nil {
				return nil, err
			}
			items := make([]*orm.Instrument, 0, min(options.Limit, len(rows)))
			matchText := strings.ToLower(options.Match)
			var next int32
			for _, row := range rows {
				if row.ID <= options.After || (options.Kind != "" && row.Kind != options.Kind) ||
					!strings.Contains(strings.ToLower(row.Symbol), matchText) {
					continue
				}
				if len(items) == options.Limit {
					next = items[len(items)-1].ID
					break
				}
				items = append(items, row)
			}
			return map[string]any{"items": items, "next_after_id": next}, nil
		})
	})
	return cmd
}
