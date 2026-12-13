package ormo

import (
	"context"
	"math"

	"github.com/banbox/banbot/core"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

// SetEnterLimit set limit price for enter
func (i *InOutOrder) SetEnterLimit(price float64) *errs.Error {
	if i.Status >= InOutStatusFullEnter || i.Enter == nil || i.Enter.Status >= OdStatusClosed {
		return errs.NewMsg(errs.CodeRunTime, "cannot set entry limit for entered order: %s", i.Key())
	}
	if i.Enter.Price != price {
		i.Enter.Price = price
		i.DirtyEnter = true
		stopBars := i.GetInfoInt64(OdInfoStopBars)
		if stopBars > 0 {
			stopAfter := i.runtimeTimeMS() + stopBars*int64(utils2.TFToSecs(i.Timeframe))*1000
			i.SetInfo(OdInfoStopAfter, stopAfter)
		}
		fireOdEdit(i, OdActionLimitEnter)
	}
	return nil
}

/*
CalcProfit
Return profit (before deducting commission)
返回利润（未扣除手续费）
*/
func (i *InOutOrder) CalcProfit(price float64) float64 {
	if i.Status == InOutStatusInit || i.Enter == nil || i.Enter.Average == 0 || i.Enter.Filled == 0 {
		return math.MaxFloat64
	}
	if price == 0 {
		if i.Exit != nil {
			if i.Exit.Average > 0 {
				price = i.Exit.Average
			} else if i.Exit.Status == OdStatusClosed && i.Exit.Filled > 0 {
				// a closed exit at a price of exactly 0 (an option that expired worthless): the price is known,
				// zero is not "unset"
				return i.GrossProfit(i.Enter.Average, 0, i.Enter.Filled)
			} else if i.Exit.Price > 0 {
				price = i.Exit.Price
			}
		}
		if price == 0 && i.Enter.Price > 0 {
			price = i.Enter.Price
		}
	}
	return i.GrossProfit(i.Enter.Average, price, i.Enter.Filled)
}

/*
UpdateProfits
update Profit&ProfitRate (without leverage)
因显示订单的时候突出的是amount和cost，是名义价值，没有突出订单保证金，带杠杆的利润率会让人误以为是名义价值基础上的利润率。为避免误解计算利润率不带杠杆，
需要杠杆的话，乘以Leverage就行
*/
func (i *InOutOrder) UpdateProfits(price float64) {
	profitVal := i.CalcProfit(price)
	if profitVal == math.MaxFloat64 {
		return
	}
	enterFee, exitFee := float64(0), float64(0)
	if i.Enter != nil && !math.IsNaN(i.Enter.FeeQuote) && !math.IsInf(i.Enter.FeeQuote, 0) {
		enterFee = i.Enter.FeeQuote
	}
	if i.Exit != nil && !math.IsNaN(i.Exit.FeeQuote) && !math.IsInf(i.Exit.FeeQuote, 0) {
		exitFee = i.Exit.FeeQuote
	}
	i.Profit = profitVal - enterFee - exitFee
	if l := i.Ledger(); l != nil {
		// cash the ledger already attributed to the order: funding and swap, dividends and coupons, and what
		// daily mark-to-market settled (the entry average then stands at the last settlement price)
		i.Profit += finite(l.Funding) + finite(l.Income)
	}
	entPrice := i.InitPrice
	if i.Enter.Average > 0 {
		entPrice = i.Enter.Average
	} else if i.Enter.Price > 0 {
		entPrice = i.Enter.Price
	}
	entQuoteVal := i.Notional(entPrice, i.Enter.Filled)
	i.ProfitRate = i.Profit / entQuoteVal
	if i.ProfitRate > i.MaxPftRate {
		i.MaxPftRate = i.ProfitRate
	} else if i.orderState().LegacyOrderMetrics() {
		if i.MaxPftRate > 0 {
			i.MaxDrawDown = (i.MaxPftRate - i.ProfitRate) / i.MaxPftRate
		} else {
			i.MaxDrawDown = -i.ProfitRate
		}
	} else {
		i.MaxDrawDown = min(i.MaxDrawDown, i.Profit, 0)
	}
	i.DirtyMain = true
}

/*
UpdateFee
Calculates commission for entry/exit orders. Must be called after Filled is assigned a value, otherwise the calculation is empty
为入场/出场订单计算手续费，必须在Filled赋值后调用，否则计算为空
*/
func (i *InOutOrder) UpdateFee(price float64, forEnter bool) *errs.Error {
	exchange := i.runtimeExchange()
	if exchange == nil {
		return errs.NewMsg(core.ErrExgNotInit, "exchange is required to calculate fee for %s", i.Symbol)
	}
	exOrder := i.Enter
	if !forEnter {
		exOrder = i.Exit
	}
	fee, err := exgvenue.OrderFee(exchange, i.Symbol, &exOrder.OrderType,
		exOrder.Side, exOrder.Filled, price)
	if err != nil {
		return err
	}
	exOrder.Fee = fee.Cost
	exOrder.FeeQuote = fee.QuoteCost
	exOrder.FeeType = fee.Currency
	if forEnter {
		i.DirtyEnter = true
	} else {
		i.DirtyExit = true
	}
	return nil
}

func (i *InOutOrder) CanClose() bool {
	if i.ExitTag != "" {
		return false
	}
	if i.Timeframe == "ws" {
		return true
	}
	tfMSecs := int64(utils2.TFToSecs(i.Timeframe) * 1000)
	return float64(i.runtimeTimeMS()-i.RealEnterMS()) > float64(tfMSecs)*0.9
}

func (i *InOutOrder) SetExit(exitAt int64, tag, orderType string, limit float64) {
	if exitAt == 0 {
		exitAt = i.runtimeTimeMS()
	}
	if i.ExitAt == 0 {
		if tag == "" {
			tag = core.ExitTagUnknown
		}
		i.ExitTag = tag
		i.ExitAt = exitAt
		i.DirtyMain = true
	}
	if i.Exit == nil {
		odSide := banexg.OdSideSell
		if i.Short {
			odSide = banexg.OdSideBuy
		}
		i.orderState().addSimOrder()
		i.Exit = &ExOrder{
			TaskID:    i.TaskID,
			InoutID:   i.ID,
			Symbol:    i.Symbol,
			Enter:     false,
			OrderType: orderType,
			Side:      odSide,
			CreateAt:  exitAt,
			UpdateAt:  exitAt,
			Price:     limit,
			Amount:    i.Enter.Filled,
			Status:    OdStatusInit,
		}
		i.DirtyExit = true
	} else {
		if orderType != "" {
			i.Exit.OrderType = orderType
			i.DirtyExit = true
		}
		if limit > 0 {
			i.Exit.Price = limit
			i.DirtyExit = true
		}
	}
}

/*
LocalExit
Forcefully exiting the order locally takes effect immediately, without waiting for the next bar. This does not involve wallet updates, the wallet needs to be updated on its own.
When calling this function on a real drive, it will be saved to the database
在本地强制退出订单，立刻生效，无需等到下一个bar。这里不涉及钱包更新，钱包需要自行更新。
实盘时调用此函数会持久化存储
*/
func (i *InOutOrder) LocalExit(ctx context.Context, exitAt int64, tag string, price float64, msg, odType string) *errs.Error {
	if price == 0 {
		newPrice := i.runtimePrice("", marketstate.Day10MSecs)
		if newPrice > 0 {
			price = newPrice
		} else if i.Enter.Average > 0 {
			price = i.Enter.Average
		} else if i.Enter.Price > 0 {
			price = i.Enter.Price
		} else {
			price = i.InitPrice
		}
	}
	if i.Enter.Status < OdStatusClosed {
		i.Enter.Status = OdStatusClosed
		err := i.UpdateFee(price, true)
		if err != nil {
			return err
		}
		i.DirtyEnter = true
	}
	if odType == "" {
		odType = banexg.OdTypeMarket
	}
	i.SetExit(exitAt, tag, odType, price)
	i.Exit.Status = OdStatusClosed
	i.Exit.Filled = i.Enter.Filled
	i.Exit.Average = i.Exit.Price
	i.Status = InOutStatusFullExit
	err := i.UpdateFee(price, false)
	if err != nil {
		return err
	}
	i.UpdateProfits(price)
	i.DirtyMain = true
	i.DirtyExit = true
	if msg != "" {
		i.SetInfo(KeyStatusMsg, msg)
	}
	return i.Save(ctx)
}

/*
CutPart
Split a small InOutOrder from the current order to solve the problem of one buy and multiple sell
从当前订单分割出一个小的InOutOrder，解决一次买入，多次卖出问题
*/
func (i *InOutOrder) CutPart(enterAmt, exitAmt float64) *InOutOrder {
	enterRate := enterAmt / i.Enter.Amount
	exitRate := float64(0)
	if i.Exit != nil && exitAmt > 0 {
		exitRate = exitAmt / i.Exit.Amount
	}
	part := &InOutOrder{
		IOrder: &IOrder{
			TaskID:    i.TaskID,
			Symbol:    i.Symbol,
			Sid:       i.Sid,
			Timeframe: i.Timeframe,
			Short:     i.Short,
			Status:    i.Status,
			EnterTag:  i.EnterTag,
			InitPrice: i.InitPrice,
			QuoteCost: i.QuoteCost * enterRate,
			Leverage:  i.Leverage,
			EnterAt:   i.EnterAt,
			Strategy:  i.Strategy,
			StgVer:    i.StgVer,
			Info:      i.IOrder.Info,
		},
		Info:       make(map[string]interface{}),
		OCOGroup:   i.OCOGroup,
		DirtyMain:  true,
		DirtyEnter: true,
		DirtyInfo:  true,
		idKey:      i.idKey,
		state:      i.state,
	}
	for key, val := range i.Info {
		part.Info[key] = cloneOrderInfoVal(val)
	}
	if l := i.Ledger(); l != nil {
		// attributed cash and itemised fees follow the quantity
		pl := l.Clone()
		pl.Funding, pl.Income = l.Funding*enterRate, l.Income*enterRate
		l.Funding, l.Income = l.Funding-pl.Funding, l.Income-pl.Income
		pl.EnterFees = l.EnterFees.Scale(enterRate)
		l.EnterFees = l.EnterFees.Scale(1 - enterRate)
		pl.ExitFees, pl.Legs = FeeItems{}, nil
		kept := l.Legs[:0]
		for _, leg := range l.Legs {
			if !leg.Enter {
				kept = append(kept, leg)
				continue
			}
			cut := leg
			cut.Qty, cut.Fee = leg.Qty*enterRate, leg.Fee*enterRate
			leg.Qty, leg.Fee = leg.Qty-cut.Qty, leg.Fee-cut.Fee
			pl.Legs = append(pl.Legs, cut)
			kept = append(kept, leg)
		}
		l.Legs = kept
		part.SetLedger(pl)
		i.DirtyInfo = true
	}
	// The enter.at of the original order needs to be+1 to prevent conflicts with sub orders that have been split.
	// 原来订单的enter_at需要+1，防止和拆分的子订单冲突。
	i.EnterAt += 1
	i.idKey = ""
	i.QuoteCost -= part.QuoteCost
	i.DirtyMain = true
	i.DirtyEnter = true
	partEnter := i.Enter.CutPart(enterRate, true)
	partEnter.InoutID = part.ID
	part.Enter = partEnter
	// Without any entry fill left there is no position to mark or settle, and UpdateProfits would keep the
	// unrealized profit of the order before the split.
	if i.Enter.Filled == 0 {
		i.Profit, i.ProfitRate = 0, 0
	}
	if i.Enter.Status == OdStatusInit && i.Status > InOutStatusInit {
		i.Status = InOutStatusInit
	}
	if exitRate == 0 && i.Exit != nil && i.Exit.Amount > i.Enter.Amount {
		exitRate = (i.Exit.Amount - i.Enter.Amount) / i.Exit.Amount
	}
	if exitRate > 0 && i.Exit != nil {
		i.DirtyExit = true
		part.DirtyExit = true
		part.ExitAt = i.ExitAt
		part.ExitTag = i.ExitTag
		partExit := i.Exit.CutPart(exitRate, true)
		partExit.InoutID = part.ID
		part.Exit = partExit
		if part.Status < InOutStatusFullEnter {
			part.Status = InOutStatusFullEnter
		}
	} else if part.Status > InOutStatusFullEnter {
		// No Exit, the status should not be Exit
		// 无Exit，状态不应该为退出
		part.Status = InOutStatusFullEnter
	}
	return part
}
