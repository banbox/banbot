package series

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestSeriesToKLinesMatchesOHLCVProjection(t *testing.T) {
	exs := &orm.Instrument{ID: 42, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := []*orm.DataSeries{
		orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_040_000, Open: 1, High: 2, Low: 0.5, Close: 1.5,
			Volume: 10, Quote: 15, BuyVolume: 6, TradeNum: 8,
		}, nil, false, true),
		orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: 1_700_000_100_000, Open: 1.5, High: 2.5, Low: 1, Close: 2,
			Volume: 11, Quote: 20, BuyVolume: 7, TradeNum: 9,
		}, nil, false, true),
	}

	got, err := SeriesToKLines(rows, exs)
	if err != nil {
		t.Fatalf("SeriesToKLines returned error: %v", err)
	}
	if len(got) != len(rows) {
		t.Fatalf("expected %d rows, got %d", len(rows), len(got))
	}
	for i, row := range rows {
		view, err := row.OHLCV(exs)
		if err != nil {
			t.Fatalf("OHLCV returned error: %v", err)
		}
		if !reflect.DeepEqual(got[i], view.Bar()) {
			t.Fatalf("row %d mismatch: got=%+v want=%+v", i, got[i], view.Bar())
		}
	}
	originalSecondOpen := got[1].Open
	got[0].Open = 99
	if got[1].Open != originalSecondOpen {
		t.Fatal("projected klines must have independent storage")
	}
}

func TestSeriesToKLinesRejectsInvalidRows(t *testing.T) {
	exs := &orm.Instrument{ID: 42, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	valid := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: 1_700_000_040_000}, nil, false, true)
	missingField := &orm.DataSeries{
		Sid: 42, Ins: exs, TimeMS: 1_700_000_100_000,
		Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5},
	}
	missingSymbol := orm.NewDataSeriesFromKline(nil, "1m", &banexg.Kline{Time: 1_700_000_160_000}, nil, false, true)

	tests := []struct {
		name string
		rows []*orm.DataSeries
		exs  *orm.Instrument
	}{
		{name: "nil row", rows: []*orm.DataSeries{valid, nil}, exs: exs},
		{name: "missing field", rows: []*orm.DataSeries{missingField}, exs: exs},
		{name: "missing symbol", rows: []*orm.DataSeries{missingSymbol}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := SeriesToKLines(test.rows, test.exs); err == nil {
				t.Fatal("expected projection error")
			}
		})
	}
}

func TestSeriesToKLinesPreservesNumericConversions(t *testing.T) {
	exs := &orm.Instrument{ID: 42, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := []*orm.DataSeries{{
		Sid: 42, Ins: exs, TimeMS: 1_700_000_040_000,
		Values: map[string]any{
			"open": 1, "high": float32(2.5), "low": "0.5", "close": uint16(2),
			"volume": int64(10), "quote": "15.5", "buy_volume": uint8(6), "trade_num": float64(8),
		},
	}}

	got, err := SeriesToKLines(rows, exs)
	if err != nil {
		t.Fatalf("SeriesToKLines returned error: %v", err)
	}
	want := &banexg.Kline{
		Time: 1_700_000_040_000, Open: 1, High: 2.5, Low: 0.5, Close: 2,
		Volume: 10, Quote: 15.5, BuyVolume: 6, TradeNum: 8,
	}
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("unexpected numeric conversion: got=%+v want=%+v", got[0], want)
	}
}

func BenchmarkSeriesToKLines(b *testing.B) {
	exs, rows := ormtest.BenchmarkSeriesRows(256)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		var err error
		ormtest.BenchmarkProjectedKlines, err = SeriesToKLines(rows, exs)
		if err != nil {
			b.Fatal(err)
		}
	}
}
