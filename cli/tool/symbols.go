package tool

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// SymbolsOptions are the flags of `tool symbols`.
type SymbolsOptions struct {
	cmdkit.ConfigSourceFlags
	Sid     int32
	Scopes  []string
	Venues  []string
	Market  string
	Assets  []string
	Kinds   []string
	Keyword string
	Cursor  string
	Limit   int
}

func (o *SymbolsOptions) Bind(fs *pflag.FlagSet) {
	o.ConfigSourceFlags.Bind(fs)
	fs.Int32Var(&o.Sid, "sid", 0, "show the detail of one instrument by sid")
	fs.StringSliceVar(&o.Scopes, "scope", nil, "instrument scope = listing exchange MIC (XSHG, XNAS, XCME ...) for listed stocks/futures, the venue id for crypto and OTC; exact match; may be repeated")
	fs.StringSliceVar(&o.Scopes, "exchange", nil, "same as --scope: matches the listing exchange of the instrument, not the data venue that serves it (use --venue for that)")
	fs.StringSliceVar(&o.Venues, "venue", nil, "venue id that carries the instrument: its scope is the venue or the venue has an alias of it (see venues[] of the result); may be repeated")
	fs.StringVar(&o.Market, "market", "", "configured market label (markets.<label> of the config)")
	fs.StringSliceVar(&o.Assets, "asset", nil, "asset class: crypto, stock, etf, index, future, forex, cfd or bond; may be repeated")
	fs.StringSliceVar(&o.Kinds, "kind", nil, "contract form: spot, perp, future or option; may be repeated")
	fs.StringVar(&o.Keyword, "q", "", "case-insensitive keyword of the symbol, base, product, source id or display name")
	fs.StringVar(&o.Cursor, "cursor", "", "next of the previous page")
	fs.IntVar(&o.Limit, "limit", readmodel.DefaultLimit, "maximum rows (1 to 500)")
}

func (o *SymbolsOptions) Validate() error {
	if o.Sid < 0 || o.Limit < 1 || o.Limit > readmodel.MaxLimit {
		return cmdkit.Fail("invalid_arguments", "Specify a non-negative sid and a limit from 1 to 500.")
	}
	for _, asset := range o.Assets {
		if !slices.Contains(config.MarketAssets, asset) {
			return cmdkit.Fail("invalid_arguments", "Unknown --asset; use crypto, stock, etf, index, future, forex, cfd or bond.")
		}
	}
	for _, kind := range o.Kinds {
		if !slices.Contains([]string{orm.KindSpot, orm.KindPerp, orm.KindFuture, orm.KindOption}, kind) {
			return cmdkit.Fail("invalid_arguments", "Unknown --kind; use spot, perp, future or option.")
		}
	}
	return nil
}

// SymbolsPage is the payload of `tool symbols`.
type SymbolsPage struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.InstrumentPage
}

// SymbolDetail is the payload of `tool symbols --sid`.
type SymbolDetail struct {
	SchemaVersion int                         `json:"schema_version"`
	Backend       string                      `json:"backend"`
	Instrument    *readmodel.InstrumentDetail `json:"instrument"`
}

// readError maps the read-model errors of a bad argument to the invalid_arguments code.
func readError(err error) error {
	if errors.Is(err, readmodel.ErrArgument) {
		return cmdkit.Fail("invalid_arguments", strings.TrimPrefix(err.Error(), readmodel.ErrArgument.Error()+": "))
	}
	return err
}

// NewSymbols is `tool symbols`: it searches the instrument master or shows one instrument by sid.
func NewSymbols() *cobra.Command {
	options := &SymbolsOptions{}
	cmd := &cobra.Command{Use: "symbols", Short: "search persisted instruments or show one by sid", Args: cobra.NoArgs}
	options.Bind(cmd.Flags())
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if err := options.Validate(); err != nil {
			return nil, err
		}
		return cmdkit.QueryCatalog(cmd.Context(), &options.ConfigSourceFlags, func(ctx context.Context, r *readmodel.Reader, cfg *config.Config) (any, error) {
			if options.Sid > 0 {
				detail, err := r.GetInstrument(ctx, options.Sid)
				if err != nil {
					return nil, err
				}
				if detail == nil {
					return nil, cmdkit.Fail("not_found", "No live instrument has this sid.")
				}
				return SymbolDetail{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Instrument: detail}, nil
			}
			query := readmodel.InstrumentQuery{Scopes: options.Scopes, Venues: options.Venues, Assets: options.Assets, Kinds: options.Kinds,
				Keyword: options.Keyword, Cursor: options.Cursor, Limit: options.Limit}
			if options.Market != "" {
				filter, err := readmodel.NewMarketFilter(options.Market, cfg.Markets[options.Market])
				if err != nil {
					return nil, readError(err)
				}
				query.Market = filter
			}
			page, err := r.SearchInstruments(ctx, query)
			if err != nil {
				return nil, readError(err)
			}
			return SymbolsPage{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), InstrumentPage: page}, nil
		})
	})
	return cmd
}
