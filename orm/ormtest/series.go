package ormtest

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

var BenchmarkProjectedKlines []*banexg.Kline

func BenchmarkSeriesRows(size int) (*orm.Instrument, []*orm.DataSeries) {
	exs := &orm.Instrument{ID: 42, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	rows := make([]*orm.DataSeries, 0, size)
	for i := 0; i < size; i++ {
		rows = append(rows, orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{
			Time: int64(1_700_000_040_000 + i*60_000), Open: 1, High: 2, Low: 0.5, Close: 1.5,
			Volume: 10, Quote: 15, BuyVolume: 6, TradeNum: 8,
		}, nil, false, true))
	}
	return exs, rows
}
