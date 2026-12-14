package spider

import (
	"math"
	"math/rand"
	"reflect"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/pkg/banio"
	"github.com/banbox/banexg"
	utils2 "github.com/banbox/banexg/utils"
)

type fieldTable struct {
	ids   map[string]uint32
	names []string
}

func (f *fieldTable) id(name string) uint32 {
	if f.ids == nil {
		f.ids = map[string]uint32{}
	}
	id, ok := f.ids[name]
	if !ok {
		id = uint32(len(f.names))
		f.ids[name] = id
		f.names = append(f.names, name)
	}
	return id
}

func randSeriesValue(rng *rand.Rand) any {
	switch rng.Intn(9) {
	case 0:
		return nil
	case 1:
		return rng.Int63() - rng.Int63()
	case 2:
		return int64(1<<53 + 1 + rng.Intn(100))
	case 3:
		return rng.NormFloat64()
	case 4:
		return math.NaN()
	case 5:
		return []float64{1, 2}[rng.Intn(2)] * math.Inf([]int{-1, 1}[rng.Intn(2)])
	case 6:
		return []string{"", "多空", "😀", "BTC/USDT:USDT"}[rng.Intn(4)]
	case 7:
		return rng.Intn(2) == 0
	}
	return map[string]any{"k": []any{int64(1), 2.5, nil, "x"}, "n": map[string]any{"deep": true}}
}

func sameValue(a, b any) bool {
	if x, ok := a.(float64); ok {
		y, ok := b.(float64)
		return ok && math.Float64bits(x) == math.Float64bits(y)
	}
	return reflect.DeepEqual(a, b)
}

// Rows survive the wire with every field, type and NULL.
func TestSeriesRoundTripRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	keys := []string{"open", "high", "low", "close", "volume", "中文列", "info", "x"}
	ins := &orm.Instrument{ID: 9}
	for iter := 0; iter < 3000; iter++ {
		n := 1 + rng.Intn(6)
		rows := make([]*orm.DataSeries, n)
		for i := range rows {
			row := &orm.DataSeries{
				Source: []string{"kline", "macro", ""}[rng.Intn(3)], Sid: int32(rng.Intn(3)), TimeMS: rng.Int63n(1 << 45),
				TimeFrame: []string{"1m", "1d", "event"}[rng.Intn(3)], Closed: rng.Intn(2) == 0, IsWarmUp: rng.Intn(4) == 0,
				Values: map[string]any{},
			}
			if i > 0 && iter%7 != 0 {
				row.Source, row.Sid, row.TimeFrame = rows[0].Source, rows[0].Sid, rows[0].TimeFrame
			}
			row.EndMS = row.TimeMS + rng.Int63n(1<<30) - 1<<20
			for range rng.Intn(len(keys)) {
				row.Values[keys[rng.Intn(len(keys))]] = randSeriesValue(rng)
			}
			rows[i] = row
		}
		var table fieldTable
		var e banio.Enc
		if err := EncodeSeries(&e, table.id, rows); err != nil {
			t.Fatal(err)
		}
		got, err := DecodeSeries(e.B, table.names, ins)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(rows) {
			t.Fatalf("rows %d != %d", len(got), len(rows))
		}
		for i, want := range rows {
			g := got[i]
			if g.Source != want.Source || g.Sid != want.Sid || g.TimeMS != want.TimeMS || g.EndMS != want.EndMS ||
				g.TimeFrame != want.TimeFrame || g.Closed != want.Closed || g.IsWarmUp != want.IsWarmUp || g.Ins != ins {
				t.Fatalf("row %d header changed: %+v != %+v", i, g, want)
			}
			if len(g.Values) != len(want.Values) {
				t.Fatalf("row %d has %d values, want %d", i, len(g.Values), len(want.Values))
			}
			for k, v := range want.Values {
				if gv, ok := g.Values[k]; !ok || !sameValue(v, gv) {
					t.Fatalf("row %d value %q: %#v (%T) != %#v (%T)", i, k, gv, gv, v, v)
				}
			}
		}
	}
}

// What JSON could not tell apart, the frame does.
func TestSeriesKeepsIntFloatNullAndBigInts(t *testing.T) {
	row := &orm.DataSeries{Source: "s", Sid: 1, TimeMS: 10, EndMS: 20, TimeFrame: "1m", Closed: true, Values: map[string]any{
		"count": int64(5), "price": 5.0, "missing": nil, "big": int64(9007199254740993), "neg": int64(-9007199254740993),
		"text": "5", "flag": true, "nan": math.NaN(), "inf": math.Inf(1)}}
	var table fieldTable
	var e banio.Enc
	if err := EncodeSeries(&e, table.id, []*orm.DataSeries{row}); err != nil {
		t.Fatal(err)
	}
	got, err := DecodeSeries(e.B, table.names, nil)
	if err != nil {
		t.Fatal(err)
	}
	v := got[0].Values
	if v["count"] != int64(5) || v["price"] != 5.0 || v["missing"] != nil || v["big"] != int64(9007199254740993) ||
		v["neg"] != int64(-9007199254740993) || v["text"] != "5" || v["flag"] != true || !math.IsNaN(v["nan"].(float64)) ||
		!math.IsInf(v["inf"].(float64), 1) {
		t.Fatalf("values changed: %#v", v)
	}
	if _, ok := v["missing"]; !ok {
		t.Fatal("a NULL cell lost its key")
	}
	// the same row through the old JSON path loses the integer kind and the big values: the reason for the frame
	old, err := utils2.Marshal(NotifySeries{TFSecs: 60, Rows: []*orm.DataSeries{row}})
	if err != nil {
		t.Skip("json path cannot even encode the row")
	}
	var viaJSON NotifySeries
	if err := utils2.Unmarshal(old, &viaJSON, utils2.JsonNumDefault); err == nil {
		if _, isInt := viaJSON.Rows[0].Values["count"].(int64); isInt {
			t.Fatal("the JSON path unexpectedly kept the integer kind")
		}
	}
}

func TestDecodeSeriesRejectsBadInput(t *testing.T) {
	rows := []*orm.DataSeries{{Source: "s", Sid: 1, TimeMS: 10, EndMS: 20, TimeFrame: "1m", Values: map[string]any{"a": 1.0}}}
	var table fieldTable
	var e banio.Enc
	if err := EncodeSeries(&e, table.id, rows); err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut < len(e.B); cut++ {
		if _, err := DecodeSeries(e.B[:cut], table.names, nil); err == nil && cut != 0 {
			t.Fatalf("a frame cut at %d of %d decoded", cut, len(e.B))
		}
	}
	if _, err := DecodeSeries(e.B, nil, nil); err == nil {
		t.Fatal("a field id outside the table was accepted")
	}
	if err := EncodeSeries(&banio.Enc{}, table.id, []*orm.DataSeries{{Values: map[string]any{"c": make(chan int)}}}); err == nil {
		t.Fatal("an unencodable value was accepted")
	}
}

func TestPriceTradeBookRoundTrip(t *testing.T) {
	var e banio.Enc
	prices := map[string]float64{"BTC/USDT": 1e5 + 0.5, "ETH/USDT": 3000}
	EncodePrices(&e, prices)
	gotPrices, err := DecodePrices(e.B)
	if err != nil || !reflect.DeepEqual(gotPrices, prices) {
		t.Fatalf("prices %v, %v", gotPrices, err)
	}

	trades := []*banexg.Trade{
		{ID: "1", Symbol: "BTC/USDT", Side: "buy", Type: "market", Amount: 1.5, Price: 100, Cost: 150, Order: "o", Timestamp: 1700000000123, Maker: true,
			Fee: &banexg.Fee{IsMaker: true, Currency: "USDT", Cost: 0.1}},
		{ID: "2", Symbol: "BTC/USDT", Side: "sell", Timestamp: 5},
	}
	e = banio.Enc{}
	if err := EncodeTrades(&e, trades); err != nil {
		t.Fatal(err)
	}
	gotTrades, err := DecodeTrades(e.B)
	if err != nil || !reflect.DeepEqual(gotTrades, trades) {
		t.Fatalf("trades %+v, %v", gotTrades, err)
	}

	book := &banexg.OrderBook{Symbol: "BTC/USDT", TimeStamp: 99, Nonce: 7, Limit: 20,
		Asks: &banexg.OdBookSide{Price: []float64{101, 102}, Size: []float64{1, 0}, Depth: 2},
		Bids: &banexg.OdBookSide{IsBuy: true, Price: []float64{100}, Size: []float64{3}, Depth: 1}}
	e = banio.Enc{}
	EncodeBook(&e, book)
	gotBook, err := DecodeBook(e.B)
	if err != nil || gotBook.Symbol != book.Symbol || gotBook.TimeStamp != 99 || gotBook.Nonce != 7 || gotBook.Limit != 20 ||
		!reflect.DeepEqual(gotBook.Asks.Price, book.Asks.Price) || !reflect.DeepEqual(gotBook.Asks.Size, book.Asks.Size) ||
		!gotBook.Bids.IsBuy || !reflect.DeepEqual(gotBook.Bids.Price, book.Bids.Price) || gotBook.Bids.Depth != 1 {
		t.Fatalf("book %+v, %v", gotBook, err)
	}
}
