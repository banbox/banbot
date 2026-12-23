package orm

import (
	"testing"

	"github.com/banbox/banexg"
)

func TestResampleDataSeriesPreservesOHLCVSemantics(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := []*DataSeries{
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_040_000, Open: 10, High: 13, Low: 9, Close: 12,
			Volume: 2, Quote: 21, BuyVolume: 1, TradeNum: 3,
		}, nil, false, true),
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_100_000, Open: 12, High: 15, Low: 8, Close: 14,
			Volume: 5, Quote: 65, BuyVolume: 4, TradeNum: 6,
		}, nil, false, true),
	}

	got, done, err := ResampleDataSeries(exs, "2m", rows, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if !done || len(got) != 1 {
		t.Fatalf("expected one finished row, done=%v len=%d", done, len(got))
	}
	view, err := got[0].OHLCV(exs)
	if err != nil {
		t.Fatalf("OHLCV projection returned error: %v", err)
	}
	if view.Open != 10 || view.High != 15 || view.Low != 8 || view.Close != 14 {
		t.Fatalf("unexpected prices: %+v", view)
	}
	if view.Volume != 7 || view.Quote != 86 || view.BuyVolume != 5 || view.TradeNum != 9 {
		t.Fatalf("unexpected accumulated fields: %+v", view)
	}
}

func TestResampleDataSeriesPreservesCustomFields(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	first := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_040_000, Open: 10, High: 13, Low: 9, Close: 12, Volume: 2,
	}, nil, false, true)
	second := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_100_000, Open: 12, High: 15, Low: 8, Close: 14, Volume: 5,
	}, nil, false, true)
	first.Values["signal"] = "buy"
	second.Values["signal"] = "sell"

	got, _, err := ResampleDataSeries(exs, "2m", []*DataSeries{first, second}, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if len(got) != 1 || got[0].Values["signal"] != "sell" {
		t.Fatalf("custom field was not preserved with last-row semantics: %+v", got)
	}
}

func TestResampleDataSeriesUsesAggRulesForKlineExtensionsAndPreservesBuiltins(t *testing.T) {
	const captureRule = "ohlcv_series_capture"
	var capturedType string
	var capturedRows int
	var sawExplicitNull bool
	if !RegisterAggRule(captureRule, func(rows []*DataRecord, field SeriesField) (any, error) {
		capturedType = field.Type
		capturedRows = len(rows)
		if len(rows) > 0 && rows[0] != nil && rows[0].Values != nil {
			value, ok := rows[0].Values[field.Name]
			sawExplicitNull = ok && value == nil
		}
		return aggLast(rows, field)
	}) {
		t.Fatal("expected custom agg rule registration to succeed")
	}

	exs := &Instrument{
		ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		AggRules: `{"open":"last","high":"min","low":"max","close":"first","volume":"last","quote":"last","buy_volume":"last","trade_num":"last","signal":"first","count":"sum","nullable":"first","captured":"ohlcv_series_capture","average":"avg"}`,
	}
	base := int64(1_700_000_100_000)
	rows := []*DataSeries{
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: base, Open: 10, High: 13, Low: 9, Close: 12, Volume: 2, Quote: 21, BuyVolume: 1, TradeNum: 3,
		}, nil, false, true),
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: base + 60_000, Open: 12, High: 15, Low: 8, Close: 14, Volume: 5, Quote: 65, BuyVolume: 4, TradeNum: 6,
		}, nil, false, true),
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: base + 120_000, Open: 14, High: 17, Low: 7, Close: 16, Volume: 3, Quote: 30, BuyVolume: 2, TradeNum: 4,
		}, nil, false, true),
	}
	rows[0].Values["signal"] = "first"
	rows[1].Values["signal"] = "middle"
	rows[2].Values["signal"] = "last"
	rows[0].Values["count"] = int64(2)
	rows[1].Values["count"] = int64(5)
	rows[2].Values["count"] = int64(7)
	rows[0].Values["nullable"] = nil
	rows[1].Values["nullable"] = "later"
	rows[2].Values["nullable"] = "latest"
	rows[0].Values["captured"] = nil
	rows[1].Values["captured"] = int64(4)
	rows[2].Values["captured"] = int64(8)
	rows[0].Values["average"] = 1.0
	rows[1].Values["average"] = 3.0
	rows[2].Values["average"] = 9.0

	got, done, err := ResampleDataSeries(exs, "3m", rows, nil, 180_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if !done || len(got) != 1 {
		t.Fatalf("expected one finished row, done=%v len=%d", done, len(got))
	}
	view, err := got[0].OHLCV(exs)
	if err != nil {
		t.Fatalf("OHLCV projection returned error: %v", err)
	}
	if view.Open != 10 || view.High != 17 || view.Low != 7 || view.Close != 16 ||
		view.Volume != 10 || view.Quote != 116 || view.BuyVolume != 7 || view.TradeNum != 13 {
		t.Fatalf("AggRules must not replace built-in OHLCV rules: %+v", view)
	}
	if got[0].Values["signal"] != "first" {
		t.Fatalf("extension first rule was not applied: %#v", got[0].Values["signal"])
	}
	if value, ok := got[0].Values["count"].(int64); !ok || value != 14 {
		t.Fatalf("extension sum/type mismatch: value=%#v type=%T", got[0].Values["count"], got[0].Values["count"])
	}
	if value, ok := got[0].Values["nullable"]; !ok || value != nil {
		t.Fatalf("extension first rule must preserve explicit NULL: %#v present=%v", value, ok)
	}
	if value, ok := got[0].Values["captured"].(int64); !ok || value != 8 {
		t.Fatalf("registered extension rule result mismatch: value=%#v type=%T", got[0].Values["captured"], got[0].Values["captured"])
	}
	if capturedType != "int" || capturedRows != 3 || !sawExplicitNull {
		t.Fatalf("registered rule did not receive field type/NULL-preserving rows: type=%q rows=%d null=%v", capturedType, capturedRows, sawExplicitNull)
	}
	if value, ok := got[0].Values["average"].(float64); !ok || value != 13.0/3.0 {
		t.Fatalf("extension avg was not evaluated over the whole bucket: value=%#v type=%T", got[0].Values["average"], got[0].Values["average"])
	}
}

func TestResampleDataSeriesPreservesRawInputsAcrossBatches(t *testing.T) {
	exs := &Instrument{
		ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT",
		AggRules: `{"average":"avg"}`,
	}
	base := int64(1_700_000_100_000)
	rows := make([]*DataSeries, 0, 3)
	for i, value := range []float64{1, 3, 9} {
		row := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: base + int64(i)*60_000, Open: 10, High: 10, Low: 10, Close: 10, Volume: 1,
		}, nil, false, true)
		row.Values["average"] = value
		rows = append(rows, row)
	}

	first, done, err := ResampleDataSeries(exs, "3m", rows[:2], nil, 180_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("first batch returned error: %v", err)
	}
	if done || len(first) != 1 {
		t.Fatalf("first batch should leave one unfinished bucket, done=%v len=%d", done, len(first))
	}
	second, done, err := ResampleDataSeries(exs, "3m", rows[2:], first, 180_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("second batch returned error: %v", err)
	}
	if !done || len(second) != 1 {
		t.Fatalf("second batch should finish one bucket, done=%v len=%d", done, len(second))
	}
	if got, ok := second[0].Values["average"].(float64); !ok || got != 13.0/3.0 {
		t.Fatalf("cross-batch average = %#v (%T), want %v", second[0].Values["average"], second[0].Values["average"], 13.0/3.0)
	}
}

func TestResampleGenericSeriesPreservesRawInputsAcrossBatches(t *testing.T) {
	const source = "macro"
	const averageRule = "generic_batch_average"
	if !RegisterAggRule(averageRule, func(rows []*DataRecord, field SeriesField) (any, error) {
		var sum float64
		var count int
		for _, row := range rows {
			if row == nil {
				continue
			}
			value, ok := row.Values[field.Name].(float64)
			if ok {
				sum += value
				count++
			}
		}
		if count == 0 {
			return nil, nil
		}
		return sum / float64(count), nil
	}) {
		t.Fatal("expected custom generic aggregation rule registration to succeed")
	}
	exs := &Instrument{ID: 8, Symbol: "CPI", AggRules: `{"value":"generic_batch_average"}`}
	base := int64(1_700_000_100_000)
	rows := make([]*DataSeries, 0, 3)
	for i, value := range []float64{1, 3, 9} {
		rows = append(rows, &DataSeries{
			Source: source, Sid: exs.ID, TimeMS: base + int64(i)*60_000, TimeFrame: "1m",
			Values: map[string]any{"value": value}, Ins: exs,
		})
	}
	first, done, err := ResampleDataSeries(exs, "3m", rows[:2], nil, 180_000, 0, 60_000, nil, false)
	if err != nil || done || len(first) != 1 {
		t.Fatalf("first generic batch = len:%d done:%v err:%v", len(first), done, err)
	}
	second, done, err := ResampleDataSeries(exs, "3m", rows[2:], first, 180_000, 0, 60_000, nil, false)
	if err != nil || !done || len(second) != 1 {
		t.Fatalf("second generic batch = len:%d done:%v err:%v", len(second), done, err)
	}
	if got := second[0].Values["value"]; got != 13.0/3.0 {
		t.Fatalf("cross-batch generic average = %#v, want %v", got, 13.0/3.0)
	}
}

func TestResampleDataSeriesUsesAggRulesForKlineExtensions(t *testing.T) {
	const ruleName = "ohlcv_series_test_bucket_size"
	var fieldType string
	if !RegisterAggRule(ruleName, func(rows []*DataRecord, field SeriesField) (any, error) {
		fieldType = field.Type
		return int64(len(rows)), nil
	}) {
		t.Fatal("expected custom agg rule registration to succeed")
	}

	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", AggRules: `{"bucket_size":"` + ruleName + `"}`}
	row := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_040_000, Open: 10, High: 13, Low: 9, Close: 12, Volume: 2,
	}, nil, false, true)
	row.Values["bucket_size"] = 30.0

	got, _, err := ResampleDataSeries(exs, "2m", []*DataSeries{row}, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("expected one aggregate row, got %d", len(got))
	}
	if fieldType != "float" {
		t.Fatalf("registered rule received field type %q, want float", fieldType)
	}
	if got[0].Values["bucket_size"] != int64(1) {
		t.Fatalf("registered rule was not applied to a single-row bucket: %#v", got[0].Values["bucket_size"])
	}
}

func TestResampleDataSeriesPreservesNullCustomField(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	first := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_040_000, Open: 10, High: 13, Low: 9, Close: 12, Volume: 2,
	}, nil, false, true)
	second := NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
		Time: 1_700_000_100_000, Open: 12, High: 15, Low: 8, Close: 14, Volume: 5,
	}, nil, false, true)
	first.Values["optional_note"] = "present"
	second.Values["optional_note"] = nil

	got, _, err := ResampleDataSeries(exs, "2m", []*DataSeries{first, second}, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	value, ok := got[0].Values["optional_note"]
	if !ok || value != nil {
		t.Fatalf("aggregate must preserve explicit NULL extension key: %#v, present=%v", value, ok)
	}
}

func TestResampleDataSeriesIgnoresZeroVolumePrices(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := []*DataSeries{
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_040_000, Open: 100, High: 200, Low: 50, Close: 150,
		}, nil, false, true),
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_100_000, Open: 10, High: 13, Low: 9, Close: 12, Volume: 2,
		}, nil, false, true),
	}

	got, done, err := ResampleDataSeries(exs, "2m", rows, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if !done || len(got) != 1 {
		t.Fatalf("expected one finished row, done=%v len=%d", done, len(got))
	}
	view, err := got[0].OHLCV(exs)
	if err != nil {
		t.Fatalf("OHLCV projection returned error: %v", err)
	}
	if view.Open != 10 || view.High != 13 || view.Low != 9 || view.Close != 12 || view.Volume != 2 {
		t.Fatalf("zero-volume prices polluted aggregate: %+v", view)
	}
}

// A closed bucket holding a single bar without a trade is a flat bar, as the SQL aggregation stores it.
func TestResampleDataSeriesKeepsSparseZeroVolumeBucket(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := []*DataSeries{
		NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_040_000, Open: 10, High: 10, Low: 10, Close: 10,
		}, nil, false, true),
	}

	got, done, err := ResampleDataSeries(exs, "5m", rows, nil, 300_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if !done || len(got) != 1 {
		t.Fatalf("expected one finished flat bar, done=%v len=%d", done, len(got))
	}
	view, err := got[0].OHLCV(exs)
	if err != nil {
		t.Fatalf("OHLCV projection returned error: %v", err)
	}
	if view.Open != 10 || view.High != 10 || view.Low != 10 || view.Close != 10 || view.Volume != 0 {
		t.Fatalf("flat bar = %+v", view)
	}
}

func TestResampleDataSeriesDoesNotRequireExSymbolForOHLCV(t *testing.T) {
	rows := []*DataSeries{
		{
			Source: SeriesSourceKline, Sid: 7, TimeMS: 1_700_000_040_000, EndMS: 1_700_000_100_000,
			Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5, "volume": 3.0},
		},
		{
			Source: SeriesSourceKline, Sid: 7, TimeMS: 1_700_000_100_000, EndMS: 1_700_000_160_000,
			Values: map[string]any{"open": 1.5, "high": 2.5, "low": 1.0, "close": 2.0, "volume": 4.0},
		},
	}

	got, done, err := ResampleDataSeries(nil, "2m", rows, nil, 120_000, 0, 60_000, nil, false)
	if err != nil {
		t.Fatalf("ResampleDataSeries returned error: %v", err)
	}
	if !done || len(got) != 1 || got[0].Sid != 7 {
		t.Fatalf("unexpected aggregate: done=%v rows=%+v", done, got)
	}
}

// Sum columns add up every source row, traded or not, whatever the order of the rows, as SQL sum() does.
func TestResampleSumColumnsIgnoreTradedState(t *testing.T) {
	exs := &Instrument{ID: 7, Symbol: "BTC/USDT:USDT", Kind: KindPerp, Base: "BTC", Quote: "USDT"}
	const base = int64(1_700_000_100_000)
	row := func(i int64, volume, quote float64) *DataSeries {
		return NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: base + i*60_000, Open: 1, High: 1, Low: 1, Close: 1,
			Volume: volume, Quote: quote}, nil, false, true)
	}
	for name, rows := range map[string][]*DataSeries{
		"quiet first": {row(0, 0, 3), row(1, 1, 5)},
		"quiet last":  {row(0, 1, 5), row(1, 0, 3)},
	} {
		got, _, err := ResampleDataSeries(exs, "5m", rows, nil, 300_000, 0, 60_000, nil, false)
		if err != nil || len(got) != 1 {
			t.Fatalf("%s: bars=%d err=%v", name, len(got), err)
		}
		if quote, _ := got[0].FloatValue("quote"); quote != 8 {
			t.Errorf("%s: quote = %v, want 8", name, quote)
		}
	}
}
