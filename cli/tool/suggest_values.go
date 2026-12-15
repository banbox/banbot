package tool

import (
	"context"
	"fmt"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// SuggestPayload is the payload of `tool suggest-values`.
type SuggestPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	// Note says what the numbers are: suggestions derived from stored facts, not venue limits and not advice.
	Note string `json:"note"`
	*readmodel.Suggestions
}

const suggestNote = "Suggestions derived from the stored instrument metadata, the rules of the profile and the latest stored closed bar. They are not limits the venue enforces and not advice; an item without a value carries the reason."

// NewSuggestValues is `tool suggest-values`: suggested one-lot notional, minimum order value, stake amount,
// one-lot margin and wallet of one stored instrument, derived from its stored metadata (multiplier, lot, minimums,
// margin), the rule profile of its market and its latest stored closed bar. Every figure names its formula and
// its currency, the inputs and the as-of time of the price are reported, and a figure that cannot be derived has a
// null value and a typed reason (no_price, missing_multiplier, missing_lot, missing_margin, missing_input) instead
// of a guess. Prices and lots come from stored data and the rule profiles; the command has no venue-specific logic.
func NewSuggestValues() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var q readmodel.SuggestQuery
	var market string
	cmd := &cobra.Command{Use: "suggest-values", Short: "suggest one-lot notional, minimum order value, stake, margin and wallet of a stored instrument", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	f := cmd.Flags()
	f.Int32Var(&q.Sid, "sid", 0, "instrument sid (required)")
	f.StringVar(&q.Profile, "profile", "", "rule profile of the market the instrument trades in (for example cn_future)")
	f.StringVar(&market, "market", "", "configured market label, whose profile is used (instead of --profile)")
	f.StringVar(&q.Timeframe, "timeframe", "1d", "stored timeframe whose latest closed bar prices the instrument (1m, 5m, 15m, 1h, 1d)")
	f.Int64Var(&q.AsOfMs, "asof-ms", 0, "price with the newest bar that ended at or before this UTC millisecond time (default the newest stored bar)")
	f.IntVar(&q.Lots, "lots", readmodel.DefaultSuggestLots, "number of lots the suggested wallet covers (1 to 100000)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if q.Sid <= 0 || (q.Profile == "") == (market == "") || q.Lots < 1 || q.AsOfMs < 0 {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --sid and exactly one of --profile and --market, with --lots from 1 to 100000.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, cfg *config.Config) (any, error) {
			query := q
			if market != "" {
				m := cfg.Markets[market]
				if m == nil {
					return nil, cmdkit.Fail("invalid_arguments", fmt.Sprintf("Market %q is not configured, configured markets: %s.", market, strings.Join(cfg.MarketLabels(), ", ")))
				}
				query.Profile = m.Profile
			}
			got, err := r.SuggestValues(ctx, query)
			if err != nil {
				return nil, readError(err)
			}
			if got == nil {
				return nil, cmdkit.Fail("not_found", "The instrument is unknown.")
			}
			return SuggestPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Note: suggestNote, Suggestions: got}, nil
		})
	})
	return cmd
}
