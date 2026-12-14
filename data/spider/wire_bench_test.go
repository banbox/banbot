package spider

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/banio"
	utils2 "github.com/banbox/banexg/utils"
)

func benchRows(n int, ins *orm.Instrument) []*orm.DataSeries {
	rows := make([]*orm.DataSeries, n)
	for i := range rows {
		ms := int64(1_700_000_000_000 + i*60_000)
		rows[i] = &orm.DataSeries{Source: "kline", Sid: ins.ID, TimeMS: ms, EndMS: ms + 60_000, TimeFrame: "1m", Closed: true, Ins: ins,
			Values: map[string]any{"open": 43210.5 + float64(i), "high": 43250.25, "low": 43190.75, "close": 43230.0,
				"volume": 123.456, "quote": 5.3e6, "buy_vol": 61.5, "trades": int64(1450 + i)}}
	}
	return rows
}

// BenchmarkSeriesCodec compares the series frame with the JSON message it replaced (JSON encodes the whole
// instrument of every row, and decodes every number as float64).
func BenchmarkSeriesCodec(b *testing.B) {
	ins := &orm.Instrument{ID: 7, Scope: "binance", Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: orm.KindPerp, Base: "BTC", Quote: "USDT",
		Settle: "USDT", Multiplier: 1, Tick: 0.1, Lot: 0.001, MinQty: 0.001, MaxLeverage: 125, Maker: 0.0002, Taker: 0.0005, TZ: "UTC", Status: "trading"}
	for _, n := range []int{1, 60} {
		rows := benchRows(n, ins)
		var table fieldTable
		for name := range rows[0].Values {
			table.id(name)
		}
		var frame banio.Enc
		_ = EncodeSeries(&frame, table.id, rows)
		jsonBytes, _ := utils2.Marshal(NotifySeries{TFSecs: 60, Interval: 60, Rows: rows})
		b.Run(fmt.Sprintf("rows=%d/frame-encode", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(frame.B)))
			for i := 0; i < b.N; i++ {
				e := banio.Enc{B: make([]byte, 0, 256)}
				if err := EncodeSeries(&e, table.id, rows); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("rows=%d/json-encode", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(jsonBytes)))
			for i := 0; i < b.N; i++ {
				if _, err := utils2.Marshal(NotifySeries{TFSecs: 60, Interval: 60, Rows: rows}); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("rows=%d/frame-decode", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(frame.B)))
			for i := 0; i < b.N; i++ {
				if _, err := DecodeSeries(frame.B, table.names, ins); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("rows=%d/json-decode", n), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(jsonBytes)))
			for i := 0; i < b.N; i++ {
				var out NotifySeries
				if err := utils2.Unmarshal(jsonBytes, &out, utils2.JsonNumDefault); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
