package tool

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// BarsPayload is the payload of `tool bars`: one page of closed bars.
type BarsPayload struct {
	SchemaVersion int             `json:"schema_version"`
	Backend       string          `json:"backend"`
	Sid           int32           `json:"sid"`
	Symbol        string          `json:"symbol"`
	Timeframe     string          `json:"timeframe"`
	Adjust        string          `json:"adjust"`
	AnchorMs      int64           `json:"anchor_ms"`
	Columns       []string        `json:"columns"`
	Items         []readmodel.Bar `json:"items"`
	Next          string          `json:"next"`
}

// UnfinishedPayload is the payload of `tool bars --unfinished`: the cached bar still forming, null when none.
type UnfinishedPayload struct {
	SchemaVersion int                      `json:"schema_version"`
	Backend       string                   `json:"backend"`
	Sid           int32                    `json:"sid"`
	Timeframe     string                   `json:"timeframe"`
	Unfinished    *readmodel.UnfinishedBar `json:"unfinished"`
}

// BarCoveragePayload is the payload of `tool bars --coverage`.
type BarCoveragePayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.BarCoverage
}

// FactorsPayload is the payload of `tool bars --factors`: the stored adjustment factor points of an instrument.
type FactorsPayload struct {
	SchemaVersion int                     `json:"schema_version"`
	Backend       string                  `json:"backend"`
	Sid           int32                   `json:"sid"`
	Points        []readmodel.AdjustPoint `json:"points"`
}

// NewBars is `tool bars`: closed bars of one instrument and timeframe with paging, raw or adjusted; with
// --unfinished the cached bar still forming; with --coverage which parts of a window are stored, checked empty or
// never fetched; with --factors the stored adjustment points.
func NewBars() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var q readmodel.BarQuery
	var fields []string
	var unfinished, coverage, factors bool
	cmd := &cobra.Command{Use: "bars", Short: "read stored bars of one instrument: closed, unfinished, coverage gaps or adjustment factors", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().Int32Var(&q.Sid, "sid", 0, "instrument sid (required)")
	cmd.Flags().StringVar(&q.Timeframe, "timeframe", "", "timeframe, for example 1m, 1h, 1d or 4h (required except with --factors)")
	cmd.Flags().Int64Var(&q.StartMs, "start-ms", 0, "first bar label, UTC milliseconds (inclusive)")
	cmd.Flags().Int64Var(&q.EndMs, "end-ms", 0, "end of the window, UTC milliseconds (exclusive; default now)")
	cmd.Flags().StringSliceVar(&fields, "fields", nil, `columns to return; default the bar family's columns, "*" every column of the stored table`)
	cmd.Flags().IntVar(&q.Limit, "limit", readmodel.DefaultBarLimit, "page size (1 to 5000)")
	cmd.Flags().StringVar(&q.Cursor, "cursor", "", "next of the previous page")
	cmd.Flags().StringVar(&q.Order, "order", readmodel.OrderAsc, "asc (oldest first) or desc (newest first)")
	cmd.Flags().StringVar(&q.Adjust, "adjust", readmodel.AdjustNone, "none, pre or post: the adjustment applied to prices and volume")
	cmd.Flags().Int64Var(&q.AnchorMs, "anchor-ms", 0, "price anchor of --adjust pre, UTC milliseconds (default the newest factor point)")
	cmd.Flags().BoolVar(&unfinished, "unfinished", false, "show the cached bar still forming instead of closed bars")
	cmd.Flags().BoolVar(&coverage, "coverage", false, "show the covered, checked-empty and never-fetched spans of the window instead of bars")
	cmd.Flags().BoolVar(&factors, "factors", false, "show the stored adjustment factor points instead of bars")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		modes := 0
		for _, on := range []bool{unfinished, coverage, factors} {
			if on {
				modes++
			}
		}
		if modes > 1 || q.Sid <= 0 || q.Timeframe == "" && !factors {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --sid and --timeframe (--factors needs no timeframe), and at most one of --unfinished, --coverage and --factors.")
		}
		q.Fields = fields
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			return runBars(ctx, r, q, unfinished, coverage, factors)
		})
	})
	return cmd
}

func runBars(ctx context.Context, r *readmodel.Reader, q readmodel.BarQuery, unfinished, coverage, factors bool) (any, error) {
	backend := r.Backend()
	switch {
	case factors:
		points, err := r.AdjustFactors(ctx, q.Sid)
		if err != nil {
			return nil, readError(err)
		}
		return FactorsPayload{SchemaVersion: readmodel.SchemaVersion, Backend: backend, Sid: q.Sid, Points: points}, nil
	case unfinished:
		bar, err := r.UnfinishedBar(ctx, q.Sid, q.Timeframe)
		if err != nil {
			return nil, readError(err)
		}
		return UnfinishedPayload{SchemaVersion: readmodel.SchemaVersion, Backend: backend, Sid: q.Sid, Timeframe: q.Timeframe, Unfinished: bar}, nil
	case coverage:
		cov, err := r.BarCoverage(ctx, readmodel.BarCoverageQuery{Sid: q.Sid, Timeframe: q.Timeframe, StartMs: q.StartMs, EndMs: q.EndMs})
		if err != nil {
			return nil, readError(err)
		}
		return BarCoveragePayload{SchemaVersion: readmodel.SchemaVersion, Backend: backend, BarCoverage: cov}, nil
	}
	page, err := r.ReadBars(ctx, q)
	if err != nil {
		return nil, readError(err)
	}
	return BarsPayload{SchemaVersion: readmodel.SchemaVersion, Backend: backend, Sid: page.Sid, Symbol: page.Symbol, Timeframe: page.Timeframe,
		Adjust: page.Adjust, AnchorMs: page.AnchorMs, Columns: page.Columns, Items: page.Bars(), Next: page.Next}, nil
}
