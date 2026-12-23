package data

import (
	"context"
	"fmt"
	"strings"
	"time"

	ormCatalog "github.com/banbox/banbot/orm/catalog"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
)

type SeriesArgs struct {
	Source    string `query:"source" validate:"required"`
	SID       int32  `query:"sid" validate:"required"`
	TimeFrame string `query:"timeframe"`
	Fields    string `query:"fields"`
	StartMS   int64  `query:"start"`
	EndMS     int64  `query:"end"`
	Limit     int    `query:"limit"`
}

type SeriesResult struct {
	Source    string            `json:"source"`
	TimeFrame string            `json:"timeframe"`
	Table     string            `json:"table"`
	Fields    []orm.SeriesField `json:"fields"`
	Data      []*orm.DataSeries `json:"data"`
}

// QuerySeries reads one page of a series for a runtime; the runtime must be complete (see validateSeriesRuntime).
func QuerySeries(ctx context.Context, deps *RuntimeDeps, args SeriesArgs) (*SeriesResult, error) {
	if err := validateSeriesRuntime(deps); err != nil {
		return nil, err
	}
	return querySeries(ctx, deps, args)
}

// SeriesSchema describes the stored projection of a source and its fields.
func SeriesSchema(deps *RuntimeDeps, source, timeframe string, fields []string) (*orm.SeriesInfo, error) {
	if deps == nil || deps.Catalog == nil {
		return nil, fmt.Errorf("runtime data-source catalog is required")
	}
	info, _, err := ResolveSeriesQueryInfo(deps.Catalog, source, timeframe, fields)
	return info, err
}

// validateSeriesRuntime rejects a runtime that lacks a service the read needs: reads never fall back to
// process-wide state.
func validateSeriesRuntime(d *RuntimeDeps) error {
	if d == nil || d.Core == nil || d.Clock == nil || d.Symbols == nil || d.Storage == nil || d.Catalog == nil || d.Config == nil ||
		(d.Exchange == nil && d.Markets.Len() == 0 && d.Symbols.Markets().Len() == 0) {
		return fmt.Errorf("runtime K-line routes require core, clock, symbols, storage, catalog, markets and config")
	}
	return nil
}

// SeriesQueries returns a session whose venue is the data venue of the instrument's market (none for an
// instrument outside every market: such a session only reads what is stored).
func (d *RuntimeDeps) SeriesQueries(ctx context.Context, ins *orm.Instrument) (*ormStorage.Queries, func(), *errs.Error) {
	q, conn, err := d.Storage.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	exchange := d.For(ins).Exchange
	if exchange == nil {
		// a runtime with one market carries the venue on the market, not on itself (a live robot)
		if market := d.ServingMarket(ins); market != nil {
			exchange = market.DataExchange()
		}
	}
	q = ormCatalog.On(q).WithSeriesCatalog(d.Symbols).WithExchange(exchange).WithKlineRuntimeOptions(d.KlineOptions())
	return q, conn.Release, nil
}

func querySeries(ctx context.Context, deps *RuntimeDeps, args SeriesArgs) (*SeriesResult, error) {
	if args.Limit <= 0 {
		args.Limit = 100
	}
	if args.Limit > 1000 {
		args.Limit = 1000
	}
	if args.EndMS <= 0 {
		args.EndMS = deps.Clock.TimeMS()
	}
	if args.StartMS <= 0 {
		args.StartMS = args.EndMS - 30*24*time.Hour.Milliseconds()
	}
	if args.StartMS >= args.EndMS {
		return nil, fmt.Errorf("`start` must be less than `end`")
	}

	target := deps.Symbols.BySID(args.SID)
	if target == nil {
		return nil, fmt.Errorf("symbol sid %d not found", args.SID)
	}
	info, queryFields, err := ResolveSeriesQueryInfo(deps.Catalog, args.Source, args.TimeFrame, SplitSeriesFields(args.Fields))
	if err != nil {
		return nil, err
	}

	var rows []*orm.DataSeries
	if info.Name == orm.SeriesSourceKline {
		sess, release, err := deps.SeriesQueries(ctx, target)
		if err != nil {
			return nil, err
		}
		defer release()
		rows, err = ormSeries.On(sess.WithReadContext(ctx)).Read(ctx, ormSeries.ReadRequest{Ins: target, TimeFrame: info.TimeFrame, Fields: queryFields, StartMS: args.StartMS, EndMS: args.EndMS, Limit: args.Limit, WithUnfinished: false})
		if err != nil {
			return nil, err
		}
	} else {
		var readErr *errs.Error
		rows, readErr = ormSeries.NewSeriesStore(ormSeries.NewSeriesRepo(deps.Storage)).Read(ctx, info, target, args.StartMS, args.EndMS, args.Limit)
		if readErr != nil {
			return nil, readErr
		}
	}
	return &SeriesResult{
		Source:    info.Name,
		TimeFrame: info.TimeFrame,
		Table:     info.Binding.Table,
		Fields:    info.Binding.Fields,
		Data:      rows,
	}, nil
}

func ResolveSeriesQueryInfo(catalog *source.DataSourceCatalog, source, timeFrame string, fields []string) (*orm.SeriesInfo, []string, error) {
	source = strings.TrimSpace(source)
	if source == "" {
		return nil, nil, fmt.Errorf("series source is required")
	}
	source = orm.NormalizeSeriesSource(source)
	if source == orm.SeriesSourceKline {
		if timeFrame == "" {
			return nil, nil, fmt.Errorf("kline timeframe is required")
		}
		fields = orm.NormalizeSeriesFields(source, fields)
		return &orm.SeriesInfo{
			Name:      source,
			TimeFrame: timeFrame,
			Binding: orm.SeriesBinding{
				Table:  orm.SeriesTableName(source, timeFrame),
				Fields: klineQueryFields(fields),
			},
		}, fields, nil
	}

	src := catalog.GetDataSource(source)
	if src == nil || src.Info() == nil {
		return nil, nil, fmt.Errorf("data source %q is not registered", source)
	}
	info := src.Info()
	if timeFrame != "" && timeFrame != info.TimeFrame {
		return nil, nil, fmt.Errorf("timeframe %q does not match data source %q timeframe %q", timeFrame, source, info.TimeFrame)
	}
	copyInfo := *info
	copyInfo.Binding = info.Binding
	copyInfo.Binding.Fields = append([]orm.SeriesField(nil), info.Binding.Fields...)
	if len(fields) == 0 {
		return &copyInfo, nil, nil
	}

	available := make(map[string]orm.SeriesField, len(copyInfo.Binding.Fields))
	for _, field := range copyInfo.Binding.Fields {
		available[field.Name] = field
	}
	requested := orm.NormalizeSeriesFields(source, fields)
	copyInfo.Binding.Fields = make([]orm.SeriesField, 0, len(requested))
	for _, name := range requested {
		field, ok := available[name]
		if !ok {
			return nil, nil, fmt.Errorf("field %q is not defined by data source %q", name, source)
		}
		copyInfo.Binding.Fields = append(copyInfo.Binding.Fields, field)
	}
	return &copyInfo, requested, nil
}

func SplitSeriesFields(raw string) []string {
	if raw == "" {
		return nil
	}
	return strings.Split(raw, ",")
}

func klineQueryFields(fields []string) []orm.SeriesField {
	items := make([]orm.SeriesField, 0, len(fields))
	for _, name := range fields {
		fieldType := "float"
		if name == "trade_num" {
			fieldType = "int"
		}
		items = append(items, orm.SeriesField{Name: name, Type: fieldType})
	}
	return items
}
