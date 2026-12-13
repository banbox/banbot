package replay

import (
	"math/rand"

	"github.com/banbox/banbot/orm"
)

const (
	adjMinMS   = int64(60_000)
	adjBaseMS  = int64(1_700_000_100_000) / 300_000 * 300_000
	adjWarmIdx = 60  // the run starts here
	adjExIdx   = 100 // ex-date / roll
	adjLateIdx = 110 // a fresh run starts here
	adjEndIdx  = 160
)

func adjBarMS(idx int) int64 { return adjBaseMS + int64(idx)*adjMinMS }

// adjRawBars is a stored raw 1m history whose price drops to priceRatio of itself at the ex bar (and whose
// volume grows by shareRatio): what a split or a roll looks like in unadjusted data.
func adjRawBars(sid int32, seed int64, priceRatio, shareRatio float64) []*orm.DataSeries {
	rng := rand.New(rand.NewSource(seed))
	rows := make([]*orm.DataSeries, 0, adjEndIdx)
	price := 100.0
	for i := 0; i < adjEndIdx; i++ {
		open := price
		price += rng.Float64()*2 - 1
		vol := 100 + rng.Float64()*50
		scale, volScale := 1.0, 1.0
		if i >= adjExIdx {
			scale, volScale = priceRatio, shareRatio
		}
		rows = append(rows, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: sid, TimeMS: adjBarMS(i),
			EndMS: adjBarMS(i + 1), TimeFrame: "1m", Closed: true, Values: map[string]any{
				"open": open * scale, "high": (max(open, price) + 0.5) * scale, "low": (min(open, price) - 0.5) * scale,
				"close": price * scale, "volume": vol * volScale, orm.FieldAmount: price * vol,
			}})
	}
	return rows
}

var (
	adjInsA = &orm.Instrument{ID: 7, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "AAA", Base: "AAA", Quote: "USD"}
	adjInsB = &orm.Instrument{ID: 8, Scope: "test", Asset: "stock", Kind: orm.KindSpot, Symbol: "BBB", Base: "BBB", Quote: "USD"}
)
