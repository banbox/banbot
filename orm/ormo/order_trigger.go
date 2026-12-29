package ormo

import (
	"math"
	"sort"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

func (i *InOutOrder) SetExitTrigger(key string, args *ExitTrigger, price float64) *errs.Error {
	if key != OdInfoTakeProfit && key != OdInfoStopLoss {
		return errs.NewMsg(errs.CodeParamInvalid, "invalid key: %v", key)
	}
	if key == OdInfoStopLoss {
		var keep bool
		if args, keep = i.keepReviewStop(args); keep {
			return nil
		}
	}
	var empty *TriggerState
	tg := utils2.GetMapVal(i.Info, key, empty)
	if args == nil || args.Price == 0 {
		if tg != nil && tg.OrderId != "" {
			tg.ExitTrigger = &ExitTrigger{}
			i.SetInfo(key, tg)
		} else {
			i.SetInfo(key, nil)
		}
		fireOdEdit(i, key)
		return nil
	} else if tg == nil {
		tg = &TriggerState{}
	}
	var isStopLoss = key == OdInfoStopLoss
	var side string
	if i.Enter.Side == banexg.OdSideBuy {
		side = banexg.OdSideSell
	} else {
		side = banexg.OdSideBuy
	}
	if price <= 0 {
		if i.Status == InOutStatusInit && i.Enter != nil && strings.Contains(i.Enter.OrderType, "limit") {
			price = i.Enter.Price
		} else {
			price = i.runtimePrice(side, marketstate.Day10MSecs)
		}
	}
	var crossed bool
	var relation string
	if isStopLoss == (side == banexg.OdSideSell) {
		// 触发价低于最新价：平多止损、平空止盈
		crossed, relation = args.Price > price, "<="
	} else {
		// 触发价高于最新价：平多止盈、平空止损
		crossed, relation = args.Price < price, ">="
	}
	// without a current price nothing is known to be reached: the trigger is stored and the price feed decides
	crossed = crossed && price > 0
	// A position whose trigger is already reached exits at market. An unfilled order has no position to
	// exit, its trigger on the wrong side of the entry price is an input error.
	if crossed && (i.Status < InOutStatusPartEnter || i.state != nil && i.state.rejectsCrossedTriggers()) {
		return errs.NewMsg(errs.CodeParamInvalid, "%v price must %v latest price for %v", key, relation, side)
	}
	var rangeVal float64
	if args.Limit != 0 {
		rangeVal = math.Abs(i.InitPrice - args.Limit)
	} else {
		rangeVal = math.Abs(i.InitPrice - args.Price)
	}
	var changed = true
	if tg.ExitTrigger != nil {
		old := tg.ExitTrigger
		changed = old.Price != args.Price || old.Limit != args.Limit || old.Rate != args.Rate
	}
	tg.Range = rangeVal
	tg.ExitTrigger = args
	tg.Crossed = crossed
	i.SetInfo(key, tg)
	if changed {
		fireOdEdit(i, key)
	}
	return nil
}

func (i *InOutOrder) SetStopLoss(args *ExitTrigger) *errs.Error {
	return i.SetExitTrigger(OdInfoStopLoss, args, 0)
}

func (i *InOutOrder) SetTakeProfit(args *ExitTrigger) *errs.Error {
	return i.SetExitTrigger(OdInfoTakeProfit, args, 0)
}

func (i *InOutOrder) GetExitTrigger(key string) *TriggerState {
	i.loadInfo()
	var empty *TriggerState
	return utils2.GetMapVal(i.Info, key, empty)
}

func (i *InOutOrder) GetStopLoss() *TriggerState {
	return i.GetExitTrigger(OdInfoStopLoss)
}

func (i *InOutOrder) GetTakeProfit() *TriggerState {
	return i.GetExitTrigger(OdInfoTakeProfit)
}

func (i *InOutOrder) IsLocalStopLoss() bool {
	return i != nil && i.GetInfoString(OdInfoLocalStopLoss) == "1"
}

func (i *InOutOrder) IsLocalTakeProfit() bool {
	return i != nil && i.GetInfoString(OdInfoLocalTakeProfit) == "1"
}

func (i *InOutOrder) SetTakeProfits(rungs []*TPLadderRung) {
	if len(rungs) == 0 {
		i.SetInfo(OdInfoTakeProfits, nil)
		return
	}
	cloned := make([]*TPLadderRung, len(rungs))
	for idx, r := range rungs {
		cloned[idx] = r.Clone()
	}
	i.SetInfo(OdInfoTakeProfits, &TPLadderState{
		Rungs:          cloned,
		RemainingShare: 1.0,
	})
}

func (i *InOutOrder) GetTakeProfits() *TPLadderState {
	i.loadInfo()
	var empty *TPLadderState
	return utils2.GetMapVal(i.Info, OdInfoTakeProfits, empty)
}

// ResolveTakeProfits resolves target prices from actual entry fill price for Val/Rate
// offsets when Price == 0 and sorts rungs from nearest to farthest in profit direction.
func (i *InOutOrder) ResolveTakeProfits(entryPrice float64) {
	ladder := i.GetTakeProfits()
	if ladder == nil || len(ladder.Rungs) == 0 {
		return
	}
	if entryPrice <= 0 {
		if i.Enter != nil && i.Enter.Average > 0 {
			entryPrice = i.Enter.Average
		} else {
			entryPrice = i.InitPrice
		}
	}
	if entryPrice <= 0 {
		return
	}
	dirFlag := 1.0
	if i.Short {
		dirFlag = -1.0
	}
	for _, r := range ladder.Rungs {
		if r == nil || r.Done {
			continue
		}
		if r.Price <= 0 {
			if r.Val > 0 {
				r.Price = entryPrice + r.Val*dirFlag
			} else if r.Rate > 0 {
				r.Price = entryPrice * (1 + r.Rate*dirFlag)
			}
			if r.Price <= 0 {
				r.Price = entryPrice * 0.001
			}
		}
	}
	sort.SliceStable(ladder.Rungs, func(a, b int) bool {
		if i.Short {
			return ladder.Rungs[a].Price > ladder.Rungs[b].Price
		}
		return ladder.Rungs[a].Price < ladder.Rungs[b].Price
	})
	if ladder.RemainingShare <= 0 {
		ladder.RemainingShare = 1.0
	}
	ladder.Resolved = true
	i.DirtyInfo = true
}

// NextTakeProfitRung returns the index, rung, and fraction of the current remaining
// position to close for the next unexecuted take-profit rung.
func (i *InOutOrder) NextTakeProfitRung() (int, *TPLadderRung, float64) {
	ladder := i.GetTakeProfits()
	if ladder == nil || len(ladder.Rungs) == 0 {
		return -1, nil, 0
	}
	if !ladder.Resolved {
		i.ResolveTakeProfits(0)
	}
	remShare := ladder.RemainingShare
	if remShare <= 1e-9 {
		return -1, nil, 0
	}
	totalConfigured := 0.0
	undoneCount := 0
	nextIdx := -1
	for idx, r := range ladder.Rungs {
		if r == nil {
			continue
		}
		totalConfigured += r.ExitRate
		if !r.Done {
			undoneCount++
			if nextIdx < 0 {
				nextIdx = idx
			}
		}
	}
	if nextIdx < 0 {
		return -1, nil, 0
	}
	rung := ladder.Rungs[nextIdx]
	cutFrac := rung.ExitRate / remShare
	if cutFrac >= 0.999 || (undoneCount == 1 && totalConfigured >= 0.999) {
		cutFrac = 1.0
	}
	return nextIdx, rung, cutFrac
}

func (i *InOutOrder) CompleteTakeProfitRung(idx int) {
	ladder := i.GetTakeProfits()
	if ladder == nil || idx < 0 || idx >= len(ladder.Rungs) || ladder.Rungs[idx] == nil {
		return
	}
	rung := ladder.Rungs[idx]
	if rung.Done {
		return
	}
	rung.Done = true
	ladder.RemainingShare = max(0, ladder.RemainingShare-rung.ExitRate)
	i.DirtyInfo = true
}

// TightenSLToBreakeven moves the order's StopLoss to at least entryPrice in the
// protective direction without loosening an already tighter stop-loss.
func (i *InOutOrder) TightenSLToBreakeven(entryPrice float64) bool {
	if entryPrice <= 0 {
		if i.Enter != nil && i.Enter.Average > 0 {
			entryPrice = i.Enter.Average
		} else {
			entryPrice = i.InitPrice
		}
	}
	if entryPrice <= 0 {
		return false
	}
	sl := i.GetStopLoss()
	var curSL float64
	var oldTag string
	var oldLimit float64
	if sl != nil && sl.ExitTrigger != nil {
		curSL = sl.Price
		oldTag = sl.Tag
		oldLimit = sl.Limit
	}
	newSL := entryPrice
	if i.Short {
		if curSL > 0 && curSL < newSL {
			newSL = curSL
		}
	} else {
		if curSL > newSL {
			newSL = curSL
		}
	}
	if curSL > 0 && math.Abs(newSL-curSL) <= 1e-12 {
		return false
	}
	newLimit := oldLimit
	if newLimit > 0 {
		if i.Short && newLimit < newSL || !i.Short && newLimit > newSL {
			newLimit = newSL
		}
	}
	if sl == nil {
		sl = &TriggerState{}
	}
	sl.ExitTrigger = &ExitTrigger{
		Price: newSL,
		Limit: newLimit,
		Tag:   oldTag,
	}
	sl.Hit = false
	sl.Range = math.Abs(i.InitPrice - newSL)
	i.SetInfo(OdInfoStopLoss, sl)
	i.DirtyInfo = true
	if !i.IsLocalStopLoss() {
		fireOdEdit(i, OdInfoStopLoss)
	}
	return true
}

// SetTrailingStop 设置跟踪止损
// callbackPct回撤百分比；0取消，有效值[0.05, 50]
// activationPrice：0立即生效，-1不修改，>0具体激活价格
func (i *InOutOrder) SetTrailingStop(callbackPct, activationPrice float64) *errs.Error {
	callPct := i.GetInfoFloat64(OdInfoCallbackPct)
	if callPct == callbackPct {
		return nil
	}
	if callbackPct < 0 || (callbackPct > 0 && (callbackPct < 0.05 || callbackPct > 50)) {
		return errs.NewMsg(errs.CodeParamInvalid, "callbackPct should be in [0.05, 50]")
	}
	i.SetInfo(OdInfoCallbackPct, callbackPct)
	if activationPrice >= 0 {
		i.SetInfo(OdInfoActivePrice, activationPrice)
	}
	fireOdEdit(i, OdActionTrailing)
	return nil
}

// UpdateTrailing for local order
func (i *InOutOrder) UpdateTrailing(price float64) *errs.Error {
	callPct := i.GetInfoFloat64(OdInfoCallbackPct)
	if callPct > 0 {
		// 有跟踪止损
		activePrice := i.GetInfoFloat64(OdInfoActivePrice)
		if activePrice > 0 {
			if i.Short && activePrice < price || !i.Short && activePrice > price {
				return nil
			}
			i.SetInfo(OdInfoActivePrice, 0)
		}
		trailBest := i.GetInfoFloat64(OdInfoTrailingBest)
		if trailBest <= 0 {
			trailBest = price
		} else if i.Short {
			if trailBest <= price {
				return nil
			}
			trailBest = price
		} else {
			if trailBest >= price {
				return nil
			}
			trailBest = price
		}
		i.SetInfo(OdInfoTrailingBest, trailBest)
		if i.Short {
			callPct = -callPct
		}
		slPrice := trailBest * (1 - callPct/100)
		sl := i.GetStopLoss()
		var err *errs.Error
		if sl == nil {
			err = i.SetExitTrigger(OdInfoStopLoss, &ExitTrigger{
				Price: slPrice,
				Tag:   core.ExitTagTrailingStop,
			}, price)
			if err != nil {
				return err
			}
		} else if i.Short {
			if sl.Price <= 0 || slPrice < sl.Price {
				sl.Price = slPrice
				if sl.Limit != 0 {
					sl.Limit = min(slPrice, sl.Limit)
				}
			}
		} else if sl.Price <= 0 || slPrice > sl.Price {
			sl.Price = slPrice
			if sl.Limit != 0 {
				sl.Limit = max(slPrice, sl.Limit)
			}
		}
	}
	return nil
}

func (s *TriggerState) SaveOld() {
	if s.Old == nil {
		s.Old = s.ExitTrigger.Clone()
	} else {
		s.Old.Price = s.Price
		s.Old.Limit = s.Limit
		s.Old.Rate = s.Rate
		if s.Tag != "" {
			s.Old.Tag = s.Tag
		}
	}
}

func (s *TriggerState) Clone() *TriggerState {
	if s == nil {
		return nil
	}
	var et *ExitTrigger
	if s.ExitTrigger != nil {
		et = s.ExitTrigger.Clone()
	}
	return &TriggerState{
		ExitTrigger: et,
		Range:       s.Range,
		Hit:         s.Hit,
		Crossed:     s.Crossed,
		OrderId:     s.OrderId,
		ClientId:    s.ClientId,
		Old:         s.Old.Clone(),
	}
}

func (t *ExitTrigger) Equal(o *ExitTrigger) bool {
	if t == nil || o == nil {
		return (t != nil) == (o != nil)
	}
	if t.Price != o.Price || t.Limit != o.Limit || t.Rate != o.Rate {
		return false
	}
	return true
}

func (t *ExitTrigger) Clone() *ExitTrigger {
	if t == nil {
		return nil
	}
	return &ExitTrigger{
		Price: t.Price,
		Limit: t.Limit,
		Rate:  t.Rate,
		Tag:   t.Tag,
	}
}
