package download

import (
	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

// AutoFetchSeries runs the same read/download policy on an explicit query
// owner. Callers must keep q valid for the duration of the operation.
func (q Store) AutoFetchSeries(exchange banexg.BanExchange, exs *orm.Instrument, timeFrame string,
	startMS, endMS int64, limit int, withUnFinish bool, pBar *cliui.PrgBar,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	options, optionsErr := q.RequireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	return q.AutoFetchSeriesWithOptions(exchange, exs, timeFrame, startMS, endMS, limit, withUnFinish, pBar,
		options)
}

// AutoFetchSeriesWithOptions is the explicit-runtime counterpart to
// AutoFetchSeries. Download gating and implicit range alignment use options;
// reads remain on this query owner and therefore retain the DataSeries.Values
// contract.
func (q Store) AutoFetchSeriesWithOptions(exchange banexg.BanExchange, exs *orm.Instrument, timeFrame string,
	startMS, endMS int64, limit int, withUnFinish bool, pBar *cliui.PrgBar, options storage.KlineRuntimeOptions,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	if q.Queries == nil || q.DB == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "database query is not configured")
	}
	query := q.WithKlineRuntimeOptions(options)
	if exchange != nil {
		query = query.WithExchange(exchange)
	}
	if _, optionsErr := query.RequireExplicitKlineRuntime(); optionsErr != nil {
		return nil, nil, optionsErr
	}
	return autoFetchSeriesWithOptions(timeFrame, startMS, endMS, limit, withUnFinish, pBar,
		func(downTF string, downStartMS, downEndMS int64) *errs.Error {
			_, downErr := On(query).DownOHLCV2DBForRequestedTFWithOptions(exchange, exs, downTF, timeFrame,
				downStartMS, downEndMS, pBar, options)
			return downErr
		}, func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
			return series.On(query).GetSeries(downloadContext(options), exs, timeFrame, readStartMS, readEndMS, readLimit, readWithUnFinish)
		}, options, exs)
}

func autoFetchSeriesWithOptions(timeFrame string, startMS, endMS int64, limit int, withUnFinish bool, pBar *cliui.PrgBar,
	download func(string, int64, int64) *errs.Error, read series.SeriesFieldsReader, options storage.KlineRuntimeOptions,
	instrument ...*orm.Instrument,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	// The instrument, when given, decides the download timeframe and the bar grid of the requested range.
	var exs *orm.Instrument
	if len(instrument) > 0 {
		exs = instrument[0]
	}
	if options.AllowDownload() {
		downTF, err := series.GetDownTFFor(exs, timeFrame)
		if err != nil {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return nil, nil, err
		}
		tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
		downStartMS, downEndMS := series.ParseDownArgsCal(exs.Calendar(), tfMSecs, startMS, endMS, limit, withUnFinish, options.Now())
		if err = download(downTF, downStartMS, downEndMS); err != nil {
			return nil, nil, err
		}
		return read(downStartMS, downEndMS, limit, withUnFinish)
	} else if pBar != nil {
		pBar.Add(core.StepTotal)
	}
	return read(startMS, endMS, limit, withUnFinish)
}
