package orm

import (
	_ "embed"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

// Apply returns bars adjusted with the ratios of this segment; bars are not modified. core.AdjBehind uses the
// segment's own cumulative factors (price * Factor, volume / Share). core.AdjFront uses CumFactor and VolFactor,
// the ratios the segment was built with (FactorLine.Segments: they depend on the anchor). Any other mode, and a
// segment whose ratios are 1, returns bars as they are.
func (a *AdjInfo) Apply(bars []*banexg.Kline, adj int) []*banexg.Kline {
	if a == nil {
		return bars
	}
	price, volume := 1.0, 1.0
	switch adj {
	case core.AdjFront:
		price, volume = a.CumFactor, a.VolFactor
	case core.AdjBehind:
		price = a.Factor
		if a.Share > 0 {
			volume = 1 / a.Share
		}
	}
	if !(price > 0) {
		price = 1
	}
	if !(volume > 0) {
		volume = 1
	}
	if price == 1 && volume == 1 {
		return bars
	}
	result := make([]*banexg.Kline, 0, len(bars))
	for _, b := range bars {
		result = append(result, ScaleKline(b, price, volume))
	}
	return result
}
