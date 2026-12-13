package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// realDBGapVenue serves bars per timeframe and the reference capabilities of enrichFlakyVenue.
type RealDBGapVenue struct {
	EnrichFlakyVenue
	InfoX *banexg.ExgInfo
	Bars  map[string][]*banexg.Kline
}

func (v *RealDBGapVenue) Info() *banexg.ExgInfo { return v.InfoX }

func (v *RealDBGapVenue) FetchOHLCV(_, timeframe string, since int64, limit int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	var out []*banexg.Kline
	for _, bar := range v.Bars[timeframe] {
		if bar.Time >= since && (limit <= 0 || len(out) < limit) {
			out = append(out, bar)
		}
	}
	return out, nil
}
