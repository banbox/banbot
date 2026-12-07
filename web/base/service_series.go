package base

import (
	"context"
	"fmt"
	"time"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm"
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

func QuerySeries(ctx context.Context, deps *data.RuntimeDeps, args SeriesArgs) (*SeriesResult, error) {
	h := klineHandlers{deps: deps}
	if err := h.validate(); err != nil {
		return nil, err
	}
	return h.querySeries(ctx, args)
}

func SeriesSchema(deps *data.RuntimeDeps, source, timeframe string, fields []string) (*orm.SeriesInfo, error) {
	info, _, err := resolveSeriesQueryInfoWithCatalog(deps.Catalog, source, timeframe, fields)
	return info, err
}

func (h klineHandlers) querySeries(ctx context.Context, args SeriesArgs) (*SeriesResult, error) {
	if args.Limit <= 0 {
		args.Limit = 100
	}
	if args.Limit > 1000 {
		args.Limit = 1000
	}
	if args.EndMS <= 0 {
		args.EndMS = time.Now().UnixMilli()
		if h.deps != nil {
			args.EndMS = h.deps.Clock.TimeMS()
		}
	}
	if args.StartMS <= 0 {
		args.StartMS = args.EndMS - 30*24*time.Hour.Milliseconds()
	}
	if args.StartMS >= args.EndMS {
		return nil, fmt.Errorf("`start` must be less than `end`")
	}

	var target *orm.ExSymbol
	if h.deps == nil {
		target = orm.GetSymbolByID(args.SID)
	} else {
		target = h.deps.Symbols.GetSymbolByID(args.SID)
	}
	if target == nil {
		return nil, fmt.Errorf("symbol sid %d not found", args.SID)
	}
	info, queryFields, err := resolveSeriesQueryInfoWithCatalog(h.catalog(), args.Source, args.TimeFrame, splitSeriesFields(args.Fields))
	if err != nil {
		return nil, err
	}

	var rows []*orm.DataSeries
	if info.Name == orm.SeriesSourceKline {
		sess, release, err := h.queriesWithContext(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		rows, err = sess.WithReadContext(ctx).QuerySeriesFields(target, info.TimeFrame, queryFields, args.StartMS, args.EndMS, args.Limit, false)
		if err != nil {
			return nil, err
		}
	} else {
		var readErr *errs.Error
		rows, readErr = h.seriesStore().Read(ctx, info, target, args.StartMS, args.EndMS, args.Limit)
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
