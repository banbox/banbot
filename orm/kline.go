package orm

import (
	"github.com/banbox/banbot/market/calendar"
	utils2 "github.com/banbox/banexg/utils"
)

var (
	AggList = []*KlineAgg{
		// Update dependent tables by ourselves when inserting (QuestDB).
		// The stored timeframes; the table of one is the bar family's (BarFamily.Table).
		NewKlineAgg("1m", "", "", "", "", "2 months", "12 months"),
		NewKlineAgg("5m", "1m", "20m", "1m", "1m", "2 months", "12 months"),
		NewKlineAgg("15m", "5m", "1h", "5m", "5m", "3 months", "16 months"),
		NewKlineAgg("1h", "", "", "", "", "6 months", "3 years"),
		NewKlineAgg("1d", "1h", "3d", "1h", "1h", "3 years", "20 years"),
	}
)

// IsAggTimeframe reports whether timeframe is one of the stored timeframes of AggList.
func IsAggTimeframe(timeframe string) bool {
	for _, agg := range AggList {
		if agg.TimeFrame == timeframe {
			return true
		}
	}
	return false
}

// getSubTf returns the largest stored timeframe that divides timeFrame and how many of its bars make one.
func GetSubTf(timeFrame string) (string, int) {
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	for i := len(AggList) - 1; i >= 0; i-- {
		agg := AggList[i]
		if agg.MSecs >= tfMSecs {
			continue
		}
		if tfMSecs%agg.MSecs == 0 {
			return agg.TimeFrame, int(tfMSecs / agg.MSecs)
		}
	}
	return "", 0
}

// sessionAggFrom is the aggregation chain of the stored timeframes on a session calendar: every intraday
// timeframe is built from 1m (1m -> 5m -> 15m -> 1h), because a vendor's hourly bars follow the clock while
// calendar.Bucket anchors bars at the session open; daily bars are downloaded (a vendor's daily bar includes
// the auctions and is what the market publishes) and never rebuilt from intraday bars.
var sessionAggFrom = map[string]string{"5m": "1m", "15m": "5m", "1h": "15m"}

// AggSource returns the stored timeframe the bars of item are aggregated from for an instrument with calendar
// cal, "" when they are downloaded. Around the clock: 1m -> 5m -> 15m and 1h -> 1d, with 1m and 1h downloaded.
func (item *KlineAgg) AggSource(cal *calendar.Calendar) string {
	if cal.Full() {
		return item.AggFrom
	}
	return sessionAggFrom[item.TimeFrame]
}

func NewKlineAgg(TimeFrame, AggFrom, AggStart, AggEnd, AggEvery, CpsBefore, Retention string) *KlineAgg {
	msecs := int64(utils2.TFToSecs(TimeFrame) * 1000)
	return &KlineAgg{TimeFrame, msecs, AggFrom, AggStart, AggEnd, AggEvery, CpsBefore, Retention}
}
