package base

import (
	"context"

	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

// The time-series read service lives in the data package; these are the names the web layer uses.
type (
	SeriesArgs   = data.SeriesArgs
	SeriesResult = data.SeriesResult
)

func QuerySeries(ctx context.Context, deps *data.RuntimeDeps, args SeriesArgs) (*SeriesResult, error) {
	return data.QuerySeries(ctx, deps, args)
}

func SeriesSchema(deps *data.RuntimeDeps, source, timeframe string, fields []string) (*orm.SeriesInfo, error) {
	return data.SeriesSchema(deps, source, timeframe, fields)
}

func resolveSeriesQueryInfoWithCatalog(catalog *datasource.DataSourceCatalog, source, timeFrame string, fields []string) (*orm.SeriesInfo, []string, error) {
	return data.ResolveSeriesQueryInfo(catalog, source, timeFrame, fields)
}

func (h klineHandlers) querySeries(ctx context.Context, args SeriesArgs) (*SeriesResult, error) {
	return data.QuerySeries(ctx, h.deps, args)
}
