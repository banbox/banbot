package ormtest

import (
	"math"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func AdjNear(a, b float64) bool {
	return math.Abs(a-b) <= 1e-9*math.Max(1, math.Max(math.Abs(a), math.Abs(b)))
}

// adjTestBars are daily bars on days from..to with the given closes; volume 1000, buy volume 400, quote 5000.
func AdjTestBars(from int, closes ...float64) []*banexg.Kline {
	bars := make([]*banexg.Kline, 0, len(closes))
	for i, c := range closes {
		bars = append(bars, &banexg.Kline{Time: int64(from+i) * AdjTestDay, Open: c - 0.1, High: c + 0.2, Low: c - 0.3, Close: c,
			Volume: 1000, BuyVolume: 400, Quote: 5000})
	}
	return bars
}

// adjScenario is a raw price history with the events that happened in it.
type adjScenario struct {
	Name   string
	Bars   []*banexg.Kline
	Points []orm.AdjPoint // the cumulative line the events give
}

func AdjScenarios() []adjScenario {
	rightsEx := (10 + 8*0.3) / 1.3 // theoretical ex-rights price of 3-for-10 at 8 on a close of 10
	return []adjScenario{
		{
			// 2-for-1 on day 13: the close before is 20
			Name:   "split",
			Bars:   AdjTestBars(10, 19, 19.5, 20, 10.1, 10.2),
			Points: []orm.AdjPoint{{StartMS: 13 * AdjTestDay, Factor: 2, Share: 2}},
		},
		{
			// 0.5 per share on day 12: the close before is 10
			Name:   "cash dividend",
			Bars:   AdjTestBars(10, 9.8, 10, 9.6, 9.7),
			Points: []orm.AdjPoint{{StartMS: 12 * AdjTestDay, Factor: 10 / 9.5, Share: 1}},
		},
		{
			Name:   "rights issue",
			Bars:   AdjTestBars(10, 9.9, 10, 9.5, 9.4),
			Points: []orm.AdjPoint{{StartMS: 12 * AdjTestDay, Factor: 10 / rightsEx, Share: 1.3}},
		},
		{
			// dividend on day 11 (close 10), split on day 13 (close 20), rights on day 15 (close 10)
			Name: "several events",
			Bars: AdjTestBars(10, 10, 19.5, 20, 10, 10, 9.6, 9.7),
			Points: []orm.AdjPoint{
				{StartMS: 11 * AdjTestDay, Factor: 10 / 9.5, Share: 1},
				{StartMS: 13 * AdjTestDay, Factor: 10 / 9.5 * 2, Share: 2},
				{StartMS: 15 * AdjTestDay, Factor: 10 / 9.5 * 2 * 10 / rightsEx, Share: 2.6},
			},
		},
	}
}
