package fportfolio

import (
	"fmt"

	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/stats"
)

// StopView is the post-entry price context one StopRule evaluates for a single held asset.
// PeakPrice on the lifecycle has already been advanced with the favorable extreme.
type StopView struct {
	SID     int32
	Life    *AssetLifecycle
	Holding HoldingRule
	Price   float64
}

// StopRule decides whether a held asset must be force-exited this round. It returns an empty
// code when the rule does not fire.
type StopRule interface {
	Check(v StopView) (code, detail string)
}

type stopRuleFunc func(v StopView) (string, string)

func (f stopRuleFunc) Check(v StopView) (string, string) { return f(v) }

// stopRules holds the named stop rules; they are evaluated in registration order (first hit wins).
var stopRules = registry.New[string, StopRule]("factor.policy.stop")

func init() {
	stopRules.MustRegister("stop-loss", stopRuleFunc(func(v StopView) (string, string) {
		a, h := v.Life, v.Holding
		if h.StopLossPct <= 0 {
			return "", ""
		}
		if a.Direction > 0 {
			if (a.EntryPrice-v.Price)/a.EntryPrice >= h.StopLossPct-1e-12 {
				return "stop-loss-exit", fmt.Sprintf("SID %d long stop-loss: entry=%.6g price=%.6g", v.SID, a.EntryPrice, v.Price)
			}
		} else if (v.Price-a.EntryPrice)/a.EntryPrice >= h.StopLossPct-1e-12 {
			return "stop-loss-exit", fmt.Sprintf("SID %d short stop-loss: entry=%.6g price=%.6g", v.SID, a.EntryPrice, v.Price)
		}
		return "", ""
	}))
	stopRules.MustRegister("trailing-stop", stopRuleFunc(func(v StopView) (string, string) {
		a, h := v.Life, v.Holding
		if h.TrailingStopPct <= 0 || a.PeakPrice <= 0 {
			return "", ""
		}
		if a.Direction > 0 {
			if (a.PeakPrice-v.Price)/a.PeakPrice >= h.TrailingStopPct-1e-12 {
				return "trailing-stop-exit", fmt.Sprintf("SID %d long trailing-stop: peak=%.6g price=%.6g", v.SID, a.PeakPrice, v.Price)
			}
		} else if (v.Price-a.PeakPrice)/a.PeakPrice >= h.TrailingStopPct-1e-12 {
			return "trailing-stop-exit", fmt.Sprintf("SID %d short trailing-stop: trough=%.6g price=%.6g", v.SID, a.PeakPrice, v.Price)
		}
		return "", ""
	}))
}

// evaluateAssetStop advances the asset's favorable extreme and returns the first stop rule that fires.
func (p *LifecyclePolicy) evaluateAssetStop(c PortfolioContext, sid int32, a *AssetLifecycle, q float64, h HoldingRule) (string, string) {
	if q == 0 || a.Direction == 0 || signed(q) != a.Direction || a.Forced {
		return "", ""
	}
	postEntry := (a.FirstFillTime > 0 && a.FirstFillTime < c.GridTime) || (a.EntryGrid > 0 && c.GridTime > a.EntryGrid)
	if !postEntry || a.EntryPrice <= 0 {
		return "", ""
	}
	curPrice := c.BarClose[sid]
	if curPrice <= 0 {
		curPrice = c.Marks[sid]
	}
	if curPrice <= 0 || !stats.IsFinite(curPrice) {
		return "", ""
	}
	if a.PeakPrice <= 0 {
		a.PeakPrice = a.EntryPrice
	}
	useBarExtreme := false
	if a.FirstFillTime > 0 {
		useBarExtreme = a.FirstFillTime <= c.GridTime-c.BarMillis
	} else if a.EntryGrid > 0 {
		useBarExtreme = c.GridTime-c.BarMillis >= a.EntryGrid
	}
	if a.Direction > 0 {
		fav := curPrice
		if useBarExtreme && c.BarHigh[sid] > fav && stats.IsFinite(c.BarHigh[sid]) {
			fav = c.BarHigh[sid]
		}
		if fav > a.PeakPrice {
			a.PeakPrice = fav
		}
	} else {
		fav := curPrice
		if useBarExtreme && c.BarLow[sid] > 0 && c.BarLow[sid] < fav && stats.IsFinite(c.BarLow[sid]) {
			fav = c.BarLow[sid]
		}
		if fav < a.PeakPrice {
			a.PeakPrice = fav
		}
	}
	view := StopView{SID: sid, Life: a, Holding: h, Price: curPrice}
	for _, name := range stopRules.Keys() {
		if code, detail := stopRules.Get(name).Check(view); code != "" {
			return code, detail
		}
	}
	return "", ""
}
