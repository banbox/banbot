package ormtest

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func SamePoints(got, want []orm.AdjPoint) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i].StartMS != want[i].StartMS || got[i].SubID != want[i].SubID || !AdjNear(got[i].Factor, want[i].Factor) {
			return false
		}
	}
	return true
}

type RollFakeVenue struct {
	Main  *banexg.Market
	Calls int
	Err   *errs.Error
}

func (v *RollFakeVenue) FetchContracts(string, map[string]interface{}) ([]*banexg.Market, *errs.Error) {
	return nil, nil
}

func (v *RollFakeVenue) FetchMainContract(string, map[string]interface{}) (*banexg.Market, *errs.Error) {
	v.Calls++
	return v.Main, v.Err
}
