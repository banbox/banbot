package download

import (
	"context"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

var (
	_ func(series.Store, context.Context, *orm.Instrument, string, int64, int64, int, bool) ([]*banexg.Kline, *errs.Error)                = series.Store.QueryOHLCV
	_ func(series.Store, context.Context, map[int32]*orm.Instrument, string, int64, int64, int, func(int32, []*banexg.Kline)) *errs.Error = series.Store.QueryOHLCVBatch
	_ func(Store, *orm.Instrument, string, int64, int64, int, bool) ([]*orm.AdjInfo, []*banexg.Kline, *errs.Error)                        = Store.GetOHLCV
	_ func(Store, context.Context, []*orm.AdjInfo, string, int64, int64, int, bool) ([]*banexg.Kline, *errs.Error)                        = Store.GetAdjOHLCV

	_ func(series.Store, context.Context, series.ReadRequest) ([]*orm.DataSeries, *errs.Error)                                                          = series.Store.Read
	_ func(series.Store, context.Context, series.InsertRequest) (int64, *errs.Error)                                                                    = series.Store.Insert
	_ func(series.Store, context.Context, map[int32]*orm.Instrument, string, int64, int64, int, func(int32, []*orm.DataSeries)) *errs.Error             = series.Store.QuerySeriesBatch
	_ func(Store, banexg.BanExchange, *orm.Instrument, string, int64, int64, int, bool, *cliui.PrgBar) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) = Store.AutoFetchSeries
	_ func(series.Store, context.Context, *orm.Instrument, string, int64, int64, int, bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error)            = series.Store.GetSeries
	_ func(series.Store, context.Context, []*orm.AdjInfo, string, int64, int64, int, bool) ([]*orm.DataSeries, *errs.Error)                             = series.Store.GetAdjSeries
)
