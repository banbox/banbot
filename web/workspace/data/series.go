package data

import (
	"context"
	"strings"

	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"

	bdata "github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/web/base"
)

// ValidateTimeframe checks that timeframe is a K-line timeframe the exchange layer can convert.
func ValidateTimeframe(timeframe string) error {
	_, err := orm.NormalizeSubscription(orm.Subscription{
		Source: orm.SeriesSourceKline, TimeFrame: timeframe, Ins: &orm.Instrument{ID: 1},
	})
	if err != nil {
		return fail.Invalid("timeframe", fail.Bounded(err.Error()))
	}
	return nil
}

// Selector names a registered series and the value fields to project.
type Selector struct {
	Source    string   `json:"source" validate:"required"`
	TimeFrame string   `json:"timeframe,omitempty" validate:"omitempty,tf"`
	Fields    []string `json:"fields,omitempty"`
}

// SeriesInfo resolves a selector against the data catalog.
func SeriesInfo(deps *bdata.RuntimeDeps, sel Selector) (*orm.SeriesInfo, error) {
	if deps == nil || deps.Catalog == nil {
		return nil, fail.Failed("schema", "source", "data runtime is unavailable")
	}
	for _, field := range sel.Fields {
		if field == "" || strings.Contains(field, ",") {
			return nil, fail.Invalid("fields", "use one nonempty name per field")
		}
	}
	info, err := base.SeriesSchema(deps, sel.Source, sel.TimeFrame, sel.Fields)
	if err != nil {
		return nil, fail.Failed("schema", "source", fail.Bounded(err.Error()))
	}
	if info.Name == orm.SeriesSourceKline {
		if err := ValidateTimeframe(info.TimeFrame); err != nil {
			return nil, err
		}
	}
	return info, nil
}

// SeriesSchema describes a registered series; for K-lines it is the physical projection of the bar table
// of instrument sid (the default bar family when sid is zero).
func SeriesSchema(ctx context.Context, deps *bdata.RuntimeDeps, sel Selector, sid int32) (any, error) {
	if sid < 0 {
		return nil, fail.Invalid("sid", "expected a positive symbol ID")
	}
	info, err := SeriesInfo(deps, sel)
	if err != nil || info.Name != orm.SeriesSourceKline {
		return info, err
	}
	var target *orm.Instrument
	if sid > 0 {
		if deps.Symbols != nil {
			target = deps.Symbols.BySID(sid)
		}
		if target == nil {
			return nil, fail.NotFound("sid", "symbol is not registered")
		}
	}
	q, conn, openErr := Conn(ctx, deps)
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Release()
	schema, err := series.On(q).ReadBarProjectionSchema(ctx, target, info.TimeFrame, sel.Fields)
	if err != nil {
		return nil, fail.Failed("schema", "fields", fail.Bounded(err.Error()))
	}
	return schema, nil
}

// QueryArgs selects one page of raw values: the window is [StartMS, EndMS) and AfterMS continues a page.
type QueryArgs struct {
	Selector
	SID     int32
	StartMS int64
	EndMS   int64
	AfterMS int64
	Limit   int64
}

// QueryLimits bound a page of raw series values.
const (
	QueryDefaultLimit = 100
	QueryMaxLimit     = 998
)

// ValidateQuery checks the window of a query.
func ValidateQuery(a QueryArgs) error {
	if a.SID <= 0 {
		return fail.Invalid("sid", "expected a positive symbol ID")
	}
	if a.StartMS <= 0 || a.EndMS <= a.StartMS {
		return fail.Invalid("start_ms", "expected a positive start before end_ms")
	}
	if a.AfterMS != 0 && (a.AfterMS < a.StartMS || a.AfterMS >= a.EndMS) {
		return fail.Invalid("after_ms", "cursor is outside the query window")
	}
	return nil
}

// QuerySeries reads one page of raw values. next is the continuation cursor (the time of the last row)
// or zero when the window is exhausted.
func QuerySeries(ctx context.Context, deps *bdata.RuntimeDeps, args QueryArgs) (result *base.SeriesResult, next int64, err error) {
	if err := ValidateQuery(args); err != nil {
		return nil, 0, err
	}
	info, err := SeriesInfo(deps, args.Selector)
	if err != nil {
		return nil, 0, err
	}
	limit := int(args.Limit)
	if limit <= 0 {
		limit = QueryDefaultLimit
	}
	limit = min(limit, QueryMaxLimit)
	start := args.StartMS
	if args.AfterMS > 0 {
		start = args.AfterMS
	}
	// Keep a spare row for detecting the next page and allow for the inclusive lower bound used by both readers.
	result, err = base.QuerySeries(ctx, deps, base.SeriesArgs{
		Source: info.Name, TimeFrame: info.TimeFrame, SID: args.SID, Fields: strings.Join(args.Fields, ","),
		StartMS: start, EndMS: args.EndMS, Limit: limit + 2,
	})
	if err != nil {
		return nil, 0, fail.Failed("query", "source", fail.Bounded(err.Error()))
	}
	next = paginate(result, args.AfterMS, limit)
	return result, next, nil
}

func paginate(result *base.SeriesResult, after int64, limit int) (next int64) {
	rows := result.Data
	for len(rows) > 0 && rows[0].TimeMS <= after {
		rows = rows[1:]
	}
	if len(rows) > limit {
		rows = rows[:limit]
		next = rows[len(rows)-1].TimeMS
	}
	if rows == nil {
		rows = []*orm.DataSeries{}
	}
	result.Data = rows
	return next
}

// Conn opens a storage session of deps with the symbol catalog and data venue attached; release the
// connection when done.
func Conn(ctx context.Context, deps *bdata.RuntimeDeps) (*storage.Queries, *pgxpool.Conn, *errs.Error) {
	if deps == nil || deps.Storage == nil {
		return nil, nil, errs.NewMsg(errs.CodeParamRequired, "dev server storage is required")
	}
	sess, conn, err := deps.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return catalog.On(sess).WithSeriesCatalog(deps.Symbols).WithExchange(deps.Exchange), conn, nil
}
