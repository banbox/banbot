package ormtest

import (
	"math"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func FxNear(a, b float64) bool { return math.Abs(a-b) <= 1e-12*math.Max(1, math.Abs(b)) }

// refFakeVenue serves curves, swap rates and daily bars from fixed data and records what it is asked for.
type RefFakeVenue struct {
	banexg.BanExchange
	Curves     []*banexg.YieldCurve
	Swaps      []*banexg.SwapRate
	Bars       []*banexg.Kline
	curveSince []int64
	BarSince   []int64
}

func (v *RefFakeVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "refvenue"} }

func (v *RefFakeVenue) FetchYieldCurves(_ string, since int64, _ int, _ map[string]interface{}) ([]*banexg.YieldCurve, *errs.Error) {
	v.curveSince = append(v.curveSince, since)
	var out []*banexg.YieldCurve
	for _, c := range v.Curves {
		if c.Time >= since {
			out = append(out, c)
		}
	}
	return out, nil
}

func (v *RefFakeVenue) FetchSwapRates(symbols []string, _ map[string]interface{}) ([]*banexg.SwapRate, *errs.Error) {
	var out []*banexg.SwapRate
	for _, s := range v.Swaps {
		for _, symbol := range symbols {
			if s.Symbol == symbol {
				out = append(out, s)
			}
		}
	}
	return out, nil
}

func (v *RefFakeVenue) FetchOHLCV(_, _ string, since int64, limit int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	v.BarSince = append(v.BarSince, since)
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.Kline
	for _, bar := range v.Bars {
		if bar.Time >= since && (until <= 0 || bar.Time < until) && len(out) < min(limit, 2) { // pages of 2
			out = append(out, bar)
		}
	}
	return out, nil
}

// refBareVenue has none of the capabilities.
type RefBareVenue struct{ banexg.BanExchange }

func (v *RefBareVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "bare"} }
