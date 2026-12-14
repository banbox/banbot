package tool

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// The row-level read-only reads of reference data: `tool fin-rows`, `tool constituents`, `tool yield-curve`. Each
// reads one key (instrument, group or curve) in a bounded window, paged in the database, on both backends; the
// payloads carry schema_version (readmodel.SchemaVersion) and backend like the other catalog queries. FX rates are
// not here.

// FinRowsPayload is the payload of `tool fin-rows`.
type FinRowsPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.FinRowsPage
}

// ConstituentsPayload is the payload of `tool constituents`.
type ConstituentsPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.ConstituentsPage
}

// YieldCurvePayload is the payload of `tool yield-curve`.
type YieldCurvePayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	*readmodel.YieldCurvePage
}

// NewFinRows is `tool fin-rows --statement S --sid N`: the stored versions of the fundamentals of one instrument.
// published_ms is the knowledge time of a row; --as-of-ms returns what was known at that time and nothing later.
func NewFinRows() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	q := readmodel.FinRowsQuery{}
	var fields []string
	cmd := &cobra.Command{Use: "fin-rows", Short: "read the stored fundamentals rows of one instrument (point in time via --as-of-ms)", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	f := cmd.Flags()
	f.StringVar(&q.Statement, "statement", "", "income, balance, cashflow or valuation")
	f.Int32Var(&q.Sid, "sid", 0, "instrument sid")
	f.StringVar(&q.Period, "period", "", "stored period kind: annual, quarter, ttm or daily (default all)")
	f.StringSliceVar(&fields, "fields", nil, "figures to return (default all)")
	f.Int64Var(&q.AsOfMS, "as-of-ms", 0, "only rows published at or before this time (what was known then)")
	f.Int64Var(&q.PubFromMS, "pub-from-ms", 0, "publication time >= this (UTC ms)")
	f.Int64Var(&q.PubToMS, "pub-to-ms", 0, "publication time < this (UTC ms)")
	f.Int64Var(&q.EndFromMS, "end-from-ms", 0, "fiscal period end >= this (UTC ms)")
	f.Int64Var(&q.EndToMS, "end-to-ms", 0, "fiscal period end < this (UTC ms)")
	f.StringVar(&q.Cursor, "cursor", "", "next of the previous page")
	f.IntVar(&q.Limit, "limit", readmodel.DefaultLimit, "page size (1 to 500)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if q.Statement == "" || q.Sid <= 0 {
			return nil, cmdkit.Fail("invalid_arguments", "--statement and --sid are required.")
		}
		q.Fields = fields
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			page, err := r.FinRows(ctx, q)
			if err != nil {
				return nil, readError(err)
			}
			return FinRowsPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), FinRowsPage: page}, nil
		})
	})
	return cmd
}

// NewConstituents is `tool constituents --group G`: the members of a membership group at a time, or every stored
// interval of it.
func NewConstituents() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	q := readmodel.ConstituentsQuery{}
	cmd := &cobra.Command{Use: "constituents", Short: "read the members of an index, sector or flag group (at a time, or all intervals)", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	f := cmd.Flags()
	f.StringVar(&q.Group, "group", "", "canonical group id: index:000300.SH, sector:SW2021:801010.SI, flag:risk_warning")
	f.Int64Var(&q.AtMS, "at-ms", 0, "members at this time (UTC ms); default every stored interval")
	f.StringVar(&q.Cursor, "cursor", "", "next of the previous page")
	f.IntVar(&q.Limit, "limit", readmodel.DefaultLimit, "page size (1 to 500)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if q.Group == "" {
			return nil, cmdkit.Fail("invalid_arguments", "--group is required.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			page, err := r.Constituents(ctx, q)
			if err != nil {
				return nil, readError(err)
			}
			if page == nil {
				return nil, cmdkit.Fail("not_found", "No stored membership group has this id.")
			}
			return ConstituentsPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), ConstituentsPage: page}, nil
		})
	})
	return cmd
}

// NewYieldCurve is `tool yield-curve --sid N`: the daily yield curves of one curve instrument.
func NewYieldCurve() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	q := readmodel.YieldCurveQuery{}
	cmd := &cobra.Command{Use: "yield-curve", Short: "read the stored daily yield curves of one curve instrument (symbol YC:<source>:<curve>)", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	f := cmd.Flags()
	f.Int32Var(&q.Sid, "sid", 0, "sid of the curve instrument (find it with `tool symbols --q YC:`)")
	f.Int64Var(&q.StartMS, "start-ms", 0, "curves with time >= this (UTC ms)")
	f.Int64Var(&q.EndMS, "end-ms", 0, "curves with time < this (UTC ms); default everything stored")
	f.StringVar(&q.Cursor, "cursor", "", "next of the previous page")
	f.IntVar(&q.Limit, "limit", readmodel.DefaultLimit, "page size (1 to 500)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if q.Sid <= 0 {
			return nil, cmdkit.Fail("invalid_arguments", "--sid is required.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			page, err := r.YieldCurve(ctx, q)
			if err != nil {
				return nil, readError(err)
			}
			if page == nil {
				return nil, cmdkit.Fail("not_found", "No live instrument has this sid.")
			}
			return YieldCurvePayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), YieldCurvePage: page}, nil
		})
	})
	return cmd
}
