package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func Eq(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

type GreekVenue struct {
	banexg.BanExchange
	List []*banexg.OptionGreeks
}

func (v *GreekVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "greekvenue"} }

func (v *GreekVenue) FetchGreeks(symbols []string, _ map[string]interface{}) ([]*banexg.OptionGreeks, *errs.Error) {
	return v.List, nil
}
