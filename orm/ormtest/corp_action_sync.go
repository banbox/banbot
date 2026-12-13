package ormtest

import (
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// adjVenueCalls records what a fake venue was asked.
type AdjVenueCalls struct {
	ActionCalls, FactorCalls int
	FactorSince              []int64
}

// adjActionVenue is a venue that publishes corporate actions only.
type AdjActionVenue struct {
	banexg.BanExchange
	*AdjVenueCalls
	Actions []*banexg.CorpAction
	Err     *errs.Error
}

func (v *AdjActionVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "fakevenue"} }

func (v *AdjActionVenue) FetchCorpActions(_ string, since, until int64, _ map[string]interface{}) ([]*banexg.CorpAction, *errs.Error) {
	v.ActionCalls++
	if v.Err != nil {
		return nil, v.Err
	}
	var out []*banexg.CorpAction
	for _, a := range v.Actions {
		if a.ExTime >= since && (until <= 0 || a.ExTime <= until) {
			out = append(out, a)
		}
	}
	return out, nil
}

// adjFactorVenue also publishes cumulative factors, like a venue with a daily factor series.
type AdjFactorVenue struct {
	AdjActionVenue
	Factors   []*banexg.AdjFactor
	FactorErr *errs.Error
}

func (v *AdjFactorVenue) FetchAdjFactors(_ string, since, until int64, _ map[string]interface{}) ([]*banexg.AdjFactor, *errs.Error) {
	v.FactorCalls++
	v.FactorSince = append(v.FactorSince, since)
	if v.FactorErr != nil {
		return nil, v.FactorErr
	}
	var out []*banexg.AdjFactor
	for _, f := range v.Factors {
		if f.Time >= since && (until <= 0 || f.Time <= until) {
			out = append(out, f)
		}
	}
	return out, nil
}

// adjBareVenue has neither capability.
type AdjBareVenue struct{ banexg.BanExchange }

func (v *AdjBareVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "barevenue"} }

func AdjPointsNear(got, want []orm.AdjPoint) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i].StartMS != want[i].StartMS || !AdjNear(got[i].Factor, want[i].Factor) || !AdjNear(got[i].Share, want[i].Share) || got[i].SubID != 0 {
			return false
		}
	}
	return true
}
