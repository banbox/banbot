package ormtest

import (
	"math"
	"regexp"
	"sort"
	"testing"

	"github.com/banbox/banbot/orm"
	utils2 "github.com/banbox/banexg/utils"
)

const (
	AggHourMS = int64(3600 * 1000)
	AggDayMS  = 24 * AggHourMS
)

// aggT0 is 2024-01-01 00:00 UTC: a 3d bucket start (origin 1970-01-02) and a multiple of 8h/4h.
const AggT0 = int64(1_704_067_200_000)

type AggFakeBar struct {
	TimeMS                         int64
	Open, High, Low, Close, Volume float64
	Quote, BuyVolume               float64
	TradeNum                       int64
	extra                          map[string]any
}

func AggFakeHours(startMS int64, n int) []AggFakeBar {
	bars := make([]AggFakeBar, n)
	for i := range bars {
		base := 100 + 10*math.Sin(float64(i)/7) + float64(i)*0.01
		bars[i] = AggFakeBar{
			TimeMS: startMS + int64(i)*AggHourMS,
			Open:   base, High: base + 1 + float64(i%5)*0.1, Low: base - 1 - float64(i%3)*0.1, Close: base + 0.3*math.Cos(float64(i)),
			Volume: 10 + float64(i%11), Quote: 1000 + float64(i), BuyVolume: 5 + float64(i%4), TradeNum: int64(100 + i),
		}
	}
	return bars
}

// aggFakeDays builds the complete UTC days of bar_crypto_1d from the 1h rows (an incomplete day is not stored).
func AggFakeDays(hours []AggFakeBar) []AggFakeBar {
	var days []AggFakeBar
	for i := 0; i < len(hours); {
		day := hours[i].TimeMS / AggDayMS * AggDayMS
		j := i
		for j < len(hours) && hours[j].TimeMS < day+AggDayMS {
			j++
		}
		g := hours[i:j]
		if int64(len(g)) == 24 && g[0].TimeMS == day {
			bar := AggFakeBar{TimeMS: day, Open: g[0].Open, High: g[0].High, Low: g[0].Low, Close: g[23].Close}
			for _, b := range g {
				bar.High, bar.Low = math.Max(bar.High, b.High), math.Min(bar.Low, b.Low)
				bar.Volume += b.Volume
				bar.Quote += b.Quote
				bar.BuyVolume += b.BuyVolume
				bar.TradeNum += b.TradeNum
			}
			days = append(days, bar)
		}
		i = j
	}
	return days
}

var (
	AggSQLProjection = regexp.MustCompile(`(?is)select\s+(?:cast\(ts as long\)/1000|time),(.*?)\s+from`)
	AggSQLLower      = regexp.MustCompile(`(?i)(?:time|ts)\s*>=\s*(?:cast\()?(\d+)`)
	AggSQLUpper      = regexp.MustCompile(`(?i)(?:time|ts)\s*<\s*(?:cast\()?(\d+)`)
	AggSQLLimit      = regexp.MustCompile(`(?i)limit\s+(\d+)`)
)

func AggVal(t *testing.T, row *orm.DataSeries, field string) float64 {
	t.Helper()
	v, err := row.FloatValue(field)
	if err != nil {
		t.Fatalf("bar %d: %v", row.TimeMS, err)
	}
	return v
}

// aggExpected builds the reference bars by hand from complete 1h buckets.
func AggExpected(hours []AggFakeBar, tfMS, startMS, endMS int64) []map[string]float64 {
	_, off := utils2.GetTfAlignOrigin(int(tfMS / 1000))
	offMS := int64(off) * 1000
	out := []map[string]float64{}
	groups := map[int64][]AggFakeBar{}
	keys := []int64{}
	for _, b := range hours {
		if b.TimeMS < startMS || b.TimeMS >= endMS {
			continue
		}
		k := utils2.AlignTfMSecsOffset(b.TimeMS, tfMS, offMS)
		if _, ok := groups[k]; !ok {
			keys = append(keys, k)
		}
		groups[k] = append(groups[k], b)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, k := range keys {
		g := groups[k]
		if int64(len(g))*AggHourMS != tfMS {
			continue // only complete buckets
		}
		bar := map[string]float64{"time": float64(k), "open": g[0].Open, "high": g[0].High, "low": g[0].Low, "close": g[len(g)-1].Close}
		for _, b := range g {
			bar["high"] = math.Max(bar["high"], b.High)
			bar["low"] = math.Min(bar["low"], b.Low)
			bar["volume"] += b.Volume
		}
		out = append(out, bar)
	}
	return out
}
