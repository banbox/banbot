package tool

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// FXRatesPayload is the payload of `tool fx-rates`: one page of the stored daily rates of a pair.
type FXRatesPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.FXRatesPage
}

// FXQuotesPayload is the payload of `tool fx-rates --engine`: the rates the engine applies at the asked times.
type FXQuotesPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.FXQuotesPage
}

// NewFXRates is `tool fx-rates`: the stored daily FX rates of a currency pair over a date range (raw rows, keyed
// by the pair and paged), or with --engine the conversion rate the engine applies at given times.
func NewFXRates() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var q readmodel.FXRatesQuery
	var quotes readmodel.FXQuotesQuery
	var engine bool
	var at []int64
	cmd := &cobra.Command{Use: "fx-rates", Short: "read stored daily FX rates of a currency pair, raw or as the engine converts at given times", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&q.Base, "base", "", "base currency of the pair (required); with --engine the currency converted from")
	cmd.Flags().StringVar(&q.Quote, "quote", "", "quote currency of the pair (required); with --engine the currency converted to")
	cmd.Flags().Int64Var(&q.StartMs, "start-ms", 0, "first day start, UTC milliseconds (inclusive); with --engine the first time of the grid")
	cmd.Flags().Int64Var(&q.EndMs, "end-ms", 0, "end of the window, UTC milliseconds (exclusive)")
	cmd.Flags().IntVar(&q.Limit, "limit", readmodel.DefaultFXLimit, "page size (1 to 5000)")
	cmd.Flags().StringVar(&q.Cursor, "cursor", "", "next of the previous page")
	cmd.Flags().BoolVar(&engine, "engine", false, "show the rate the engine converts with at each time: fixed fx_rates first, then the stored rates direct, inverse or through base_currency")
	cmd.Flags().Int64SliceVar(&at, "at-ms", nil, "with --engine: the times to convert at, UTC milliseconds (instead of a grid)")
	cmd.Flags().Int64Var(&quotes.StepMs, "step-ms", 0, "with --engine: grid step in milliseconds (default one day)")
	cmd.Flags().StringVar(&quotes.Base, "via", "", "with --engine: currency to convert through when the pair is not stored (default the configuration's base_currency)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if q.Base == "" || q.Quote == "" {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --base and --quote.")
		}
		if !engine && (len(at) > 0 || quotes.StepMs != 0 || quotes.Base != "") {
			return nil, cmdkit.Fail("invalid_arguments", "--at-ms, --step-ms and --via apply to --engine only.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, cfg *config.Config) (any, error) {
			if !engine {
				page, err := r.ReadFXRates(ctx, q)
				if err != nil {
					return nil, readError(err)
				}
				return FXRatesPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), FXRatesPage: page}, nil
			}
			quotes.From, quotes.To, quotes.AtMs = q.Base, q.Quote, at
			quotes.StartMs, quotes.EndMs, quotes.Limit, quotes.Cursor = q.StartMs, q.EndMs, q.Limit, q.Cursor
			if cfg != nil {
				quotes.Fixed = cfg.FxRates
				if quotes.Base == "" {
					quotes.Base = cfg.BaseCurrency
				}
			}
			page, err := r.ReadFXQuotes(ctx, quotes)
			if err != nil {
				return nil, readError(err)
			}
			return FXQuotesPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), FXQuotesPage: page}, nil
		})
	})
	return cmd
}
