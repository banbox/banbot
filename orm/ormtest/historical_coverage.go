package ormtest

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// hcTestNowMS is the clock of the coverage tests.
const HcTestNowMS = int64(1_700_000_000_000)

func SeriesTimes(rows []*orm.DataSeries) []int64 {
	times := make([]int64, len(rows))
	for index, row := range rows {
		times[index] = row.TimeMS
	}
	return times
}

func KlineTimes(rows []*banexg.Kline) []int64 {
	times := make([]int64, len(rows))
	for index, row := range rows {
		times[index] = row.Time
	}
	return times
}
