package ormtest

import (
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// enrichFlakyVenue has both reference capabilities; each can be made to fail.
type EnrichFlakyVenue struct {
	banexg.BanExchange
	Limits      []*banexg.PriceLimit
	Settles     []*banexg.Settlement
	LimitErr    *errs.Error
	SettleErr   *errs.Error
	LimitCalls  int
	settleCalls int
}

func (v *EnrichFlakyVenue) FetchPriceLimits(_ string, since int64, _ int, params map[string]interface{}) ([]*banexg.PriceLimit, *errs.Error) {
	v.LimitCalls++
	if v.LimitErr != nil {
		return nil, v.LimitErr
	}
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.PriceLimit
	for _, item := range v.Limits {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

func (v *EnrichFlakyVenue) FetchSettlements(_ string, since int64, _ int, params map[string]interface{}) ([]*banexg.Settlement, *errs.Error) {
	v.settleCalls++
	if v.SettleErr != nil {
		return nil, v.SettleErr
	}
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.Settlement
	for _, item := range v.Settles {
		if item.Time >= since && (until == 0 || item.Time <= until) {
			out = append(out, item)
		}
	}
	return out, nil
}

type EnrichGapCall struct {
	Kind        string
	Start, Stop int64
}

func EnrichStockIns() *orm.Instrument {
	return &orm.Instrument{ID: 7, Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600519.SH", Quote: "CNY"}
}

func EnrichKlines(times ...int64) []*banexg.Kline {
	out := make([]*banexg.Kline, len(times))
	for i, ts := range times {
		out[i] = &banexg.Kline{Time: ts, Open: 10, High: 11, Low: 9, Close: 10.5, Volume: 100, Quote: 1000}
	}
	return out
}

// questGapRows answers an sranges_q read with one row (start, stop, has_data, ts).
func QuestGapRows(startMS, stopMS int64, hasData bool) pgx.Rows {
	return NewInterfaceRows([][]any{{startMS, stopMS, hasData, time.Time{}}})
}
