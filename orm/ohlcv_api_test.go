package orm

import (
	"context"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

var (
	_ func(*Queries, *Instrument, string, int64, int64, int, bool) ([]*banexg.Kline, *errs.Error)                = (*Queries).QueryOHLCV
	_ func(*Queries, map[int32]*Instrument, string, int64, int64, int, func(int32, []*banexg.Kline)) *errs.Error = (*Queries).QueryOHLCVBatch
	_ func(*Queries, *Instrument, string, int64, int64, int, bool) ([]*AdjInfo, []*banexg.Kline, *errs.Error)    = (*Queries).GetOHLCV
	_ func(*Queries, []*AdjInfo, string, int64, int64, int, bool) ([]*banexg.Kline, *errs.Error)                 = (*Queries).GetAdjOHLCV

	_ func(*Queries, context.Context, ReadRequest) ([]*DataSeries, *errs.Error)                                                                = (*Queries).Read
	_ func(*Queries, context.Context, InsertRequest) (int64, *errs.Error)                                                                      = (*Queries).Insert
	_ func(*Queries, map[int32]*Instrument, string, int64, int64, int, func(int32, []*DataSeries)) *errs.Error                                 = (*Queries).QuerySeriesBatch
	_ func(*Queries, banexg.BanExchange, *Instrument, string, int64, int64, int, bool, *cliui.PrgBar) ([]*AdjInfo, []*DataSeries, *errs.Error) = (*Queries).AutoFetchSeries
	_ func(*Queries, *Instrument, string, int64, int64, int, bool) ([]*AdjInfo, []*DataSeries, *errs.Error)                                    = (*Queries).GetSeries
	_ func(*Queries, []*AdjInfo, string, int64, int64, int, bool) ([]*DataSeries, *errs.Error)                                                 = (*Queries).GetAdjSeries
)
