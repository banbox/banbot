package data

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

type klineFieldReader func(exs *orm.Instrument, tf string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error)

func EnrichStoredKlineFieldsWithRuntimeDepsAndReader(deps *RuntimeDeps, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, reader klineFieldReader, extraFields ...[]string,
) ([]*orm.DataSeries, *errs.Error) {
	var symbols *catalog.Catalog
	var strategies series.StrategyState
	if deps != nil {
		symbols = deps.Symbols
		strategies = deps.Strategies
	}
	if strategies != nil && symbols == nil {
		symbols = strategies.SymbolCatalog()
	}
	if reader == nil && deps != nil {
		reader = func(exs *orm.Instrument, tf string, fields []string, startMS, endMS int64) ([]*orm.DataSeries, *errs.Error) {
			sess, conn, connErr := deps.Conn()
			if connErr != nil {
				return nil, connErr
			}
			defer conn.Release()
			if symbols != nil {
				sess = ormCatalog.On(sess).WithSeriesCatalog(symbols)
			}
			return ormSeries.On(sess).Read(context.Background(), ormSeries.ReadRequest{Ins: exs, TimeFrame: tf, Fields: fields, StartMS: startMS, EndMS: endMS, Limit: 0, WithUnfinished: false})
		}
	}
	return enrichStoredKlineFields(strategies, symbols, exs, tf, rows, reader, extraFields...)
}

// klineFieldsNeedEnrich reports whether the fields requested for the stream (strategy subscriptions plus the
// feeder's own extras) include a column beyond the default kline fields.
func klineFieldsNeedEnrich(deps *RuntimeDeps, exs *orm.Instrument, tf string, extraFields ...[]string) bool {
	if exs == nil {
		return false
	}
	var symbols *catalog.Catalog
	var strategies series.StrategyState
	if deps != nil {
		symbols = deps.Symbols
		strategies = deps.Strategies
	}
	if strategies != nil && symbols == nil {
		symbols = strategies.SymbolCatalog()
	}
	fields := klineRequestFields(strategies, symbols, exs, tf, extraFields...)
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			return true
		}
	}
	return false
}

func klineRequestFields(strategies series.StrategyState, symbols *catalog.Catalog, exs *orm.Instrument, tf string, extraFields ...[]string) []string {
	var fields []string
	if strategies != nil {
		fields = strategies.KlineSubFieldsShared(symbols, exs.ID, tf)
	} else {
		// Without a strategy state only the base projection is requested.
		fields = orm.NormalizeSeriesFields(orm.SeriesSourceKline, nil)
	}
	for _, extra := range extraFields {
		if len(extra) > 0 {
			fields = orm.MergeSeriesFields(fields, extra)
		}
	}
	return fields
}

func enrichStoredKlineFields(strategies series.StrategyState, symbols *catalog.Catalog, exs *orm.Instrument, tf string,
	rows []*orm.DataSeries, reader klineFieldReader, extraFields ...[]string,
) ([]*orm.DataSeries, *errs.Error) {
	if exs == nil || len(rows) == 0 {
		return rows, nil
	}
	fields := klineRequestFields(strategies, symbols, exs, tf, extraFields...)
	return enrichKlineFieldRows(exs, tf, fields, rows, reader)
}

func enrichKlineFieldRows(exs *orm.Instrument, tf string, fields []string, rows []*orm.DataSeries,
	reader klineFieldReader,
) ([]*orm.DataSeries, *errs.Error) {
	var extraFields []string
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			extraFields = append(extraFields, field)
		}
	}
	if len(extraFields) == 0 || len(rows) == 0 {
		return rows, nil
	}
	if reader == nil {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"stored kline field enrichment requires an explicit reader: pair=%s timeframe=%s", exs.Symbol, tf)
	}

	needsRead := make(map[int64]bool)
	for _, row := range rows {
		if row == nil {
			return nil, errs.NewMsg(core.ErrInvalidBars, "nil kline row cannot be enriched: pair=%s timeframe=%s", exs.Symbol, tf)
		}
		for _, field := range extraFields {
			if _, ok := row.Values[field]; !ok {
				needsRead[row.TimeMS] = true
				break
			}
		}
	}
	if len(needsRead) == 0 {
		return rows, nil
	}

	var startMS, endMS int64
	var hasRange bool
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	for _, row := range rows {
		if !needsRead[row.TimeMS] {
			continue
		}
		if !hasRange || row.TimeMS < startMS {
			startMS = row.TimeMS
		}
		rowEndMS := row.EndMS
		if rowEndMS <= row.TimeMS {
			rowEndMS = row.TimeMS + tfMSecs
		}
		if !hasRange || rowEndMS > endMS {
			endMS = rowEndMS
		}
		hasRange = true
	}
	if !hasRange || endMS <= startMS {
		return nil, errs.NewMsg(core.ErrInvalidBars,
			"kline row has no valid time range for enrichment: pair=%s timeframe=%s", exs.Symbol, tf)
	}

	stored, err := reader(exs, tf, fields, startMS, endMS)
	if err != nil {
		return nil, err
	}
	byTime := make(map[int64]*orm.DataSeries, len(stored))
	for _, row := range stored {
		if row != nil {
			byTime[row.TimeMS] = row
		}
	}
	for _, row := range rows {
		if !needsRead[row.TimeMS] {
			continue
		}
		storedRow, ok := byTime[row.TimeMS]
		if !ok {
			return nil, errs.NewMsg(core.ErrDbReadFail,
				"stored kline row missing for enrichment: pair=%s timeframe=%s time_ms=%d",
				exs.Symbol, tf, row.TimeMS)
		}
		for _, field := range extraFields {
			if _, present := row.Values[field]; present {
				continue
			}
			if _, present := storedRow.Values[field]; !present {
				return nil, errs.NewMsg(core.ErrDbReadFail,
					"stored kline field missing for enrichment: pair=%s timeframe=%s time_ms=%d field=%s",
					exs.Symbol, tf, row.TimeMS, field)
			}
		}
	}
	return MergeKlineFieldRows(rows, byTime), nil
}

func MergeKlineFieldRows(rows []*orm.DataSeries, byTime map[int64]*orm.DataSeries) []*orm.DataSeries {
	out := make([]*orm.DataSeries, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			out = append(out, row)
			continue
		}
		full := byTime[row.TimeMS]
		if full == nil {
			out = append(out, row)
			continue
		}
		cp := *row
		cp.Values = make(map[string]any, len(row.Values)+len(full.Values))
		for key, val := range row.Values {
			cp.Values[key] = val
		}
		for key, val := range full.Values {
			if !isDefaultKlineField(key) {
				if _, exists := cp.Values[key]; exists {
					continue
				}
				// stored columns are raw: a field joined to an adjusted bar moves to the bar's price space
				cp.Values[key] = row.Adj.ScaleValue(key, val)
			}
		}
		out = append(out, &cp)
	}
	return out
}

func HasExtraKlineFields(fields []string) bool {
	for _, field := range fields {
		if !isDefaultKlineField(field) {
			return true
		}
	}
	return false
}

func isDefaultKlineField(field string) bool {
	switch field {
	case "open", "high", "low", "close", "volume", "quote", "buy_volume", "trade_num":
		return true
	default:
		return false
	}
}
