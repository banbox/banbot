package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type BondVenue struct {
	banexg.BanExchange
	InfoX *banexg.BondInfo
}

func (v *BondVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "bondvenue"} }

func (v *BondVenue) FetchBondInfo(symbol string, _ map[string]interface{}) (*banexg.BondInfo, *errs.Error) {
	if v.InfoX == nil || v.InfoX.Symbol != symbol {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "unknown bond %s", symbol)
	}
	return v.InfoX, nil
}

func TestBondInfo() *banexg.BondInfo {
	return &banexg.BondInfo{Symbol: "UST4", Type: "Note", ISIN: "US0000000000", Currency: "USD", Coupon: 0.04, CouponFreq: 2, FaceValue: 1000,
		IssueTime: 1689379200000, Maturity: 1768435200000, DayCount: "ACT/ACT", QtyUnit: banexg.BondQtyFace, QuoteMode: banexg.BondQuoteClean}
}
