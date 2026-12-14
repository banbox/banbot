package ormo

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg/errs"
)

func (i *IOrder) saveAdd(ctx context.Context, sess *Queries) *errs.Error {
	newID, err_ := sess.AddIOrder(ctx, AddIOrderParams{
		TaskID:      i.TaskID,
		Symbol:      i.Symbol,
		Sid:         i.Sid,
		Timeframe:   i.Timeframe,
		Short:       i.Short,
		Status:      i.Status,
		EnterTag:    i.EnterTag,
		InitPrice:   i.InitPrice,
		QuoteCost:   i.QuoteCost,
		ExitTag:     i.ExitTag,
		Leverage:    i.Leverage,
		EnterAt:     i.EnterAt,
		ExitAt:      i.ExitAt,
		Strategy:    i.Strategy,
		StgVer:      i.StgVer,
		MaxPftRate:  i.MaxPftRate,
		MaxDrawDown: i.MaxDrawDown,
		ProfitRate:  i.ProfitRate,
		Profit:      i.Profit,
		Info:        i.Info,
	})
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	i.ID = newID
	return nil
}

func (i *IOrder) saveUpdate(ctx context.Context, sess *Queries) *errs.Error {
	err_ := sess.SetIOrder(ctx, SetIOrderParams{
		TaskID:      i.TaskID,
		Symbol:      i.Symbol,
		Sid:         i.Sid,
		Timeframe:   i.Timeframe,
		Short:       i.Short,
		Status:      i.Status,
		EnterTag:    i.EnterTag,
		InitPrice:   i.InitPrice,
		QuoteCost:   i.QuoteCost,
		ExitTag:     i.ExitTag,
		Leverage:    i.Leverage,
		EnterAt:     i.EnterAt,
		ExitAt:      i.ExitAt,
		Strategy:    i.Strategy,
		StgVer:      i.StgVer,
		MaxPftRate:  i.MaxPftRate,
		MaxDrawDown: i.MaxDrawDown,
		ProfitRate:  i.ProfitRate,
		Profit:      i.Profit,
		Info:        i.Info,
		ID:          i.ID,
	})
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	return nil
}

func (i *IOrder) NanInfTo(v float64) {
	if i == nil {
		return
	}
	i.Profit = stats.NanInfTo(i.Profit, v)
	i.ProfitRate = stats.NanInfTo(i.ProfitRate, v)
	i.MaxPftRate = stats.NanInfTo(i.MaxPftRate, v)
	i.MaxDrawDown = stats.NanInfTo(i.MaxDrawDown, v)
}

func (i *IOrder) Clone() *IOrder {
	if i == nil {
		return nil
	}
	return &IOrder{
		ID:          i.ID,
		TaskID:      i.TaskID,
		Symbol:      i.Symbol,
		Sid:         i.Sid,
		Timeframe:   i.Timeframe,
		Short:       i.Short,
		Status:      i.Status,
		EnterTag:    i.EnterTag,
		InitPrice:   i.InitPrice,
		QuoteCost:   i.QuoteCost,
		ExitTag:     i.ExitTag,
		Leverage:    i.Leverage,
		EnterAt:     i.EnterAt,
		ExitAt:      i.ExitAt,
		Strategy:    i.Strategy,
		StgVer:      i.StgVer,
		MaxPftRate:  i.MaxPftRate,
		MaxDrawDown: i.MaxDrawDown,
		ProfitRate:  i.ProfitRate,
		Profit:      i.Profit,
		Info:        i.Info,
	}
}

func (i *ExOrder) saveAdd(ctx context.Context, sess *Queries) *errs.Error {
	var err_ error
	i.ID, err_ = sess.AddExOrder(ctx, AddExOrderParams{
		TaskID:    i.TaskID,
		InoutID:   i.InoutID,
		Symbol:    i.Symbol,
		Enter:     i.Enter,
		OrderType: i.OrderType,
		OrderID:   i.OrderID,
		Side:      i.Side,
		CreateAt:  i.CreateAt,
		Price:     i.Price,
		Average:   i.Average,
		Amount:    i.Amount,
		Filled:    i.Filled,
		Status:    i.Status,
		Fee:       i.Fee,
		FeeQuote:  i.FeeQuote,
		FeeType:   i.FeeType,
		UpdateAt:  i.UpdateAt,
	})
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	return nil
}

func (i *ExOrder) saveUpdate(ctx context.Context, sess *Queries) *errs.Error {
	err_ := sess.SetExOrder(ctx, SetExOrderParams{
		TaskID:    i.TaskID,
		InoutID:   i.InoutID,
		Symbol:    i.Symbol,
		Enter:     i.Enter,
		OrderType: i.OrderType,
		OrderID:   i.OrderID,
		Side:      i.Side,
		CreateAt:  i.CreateAt,
		Price:     i.Price,
		Average:   i.Average,
		Amount:    i.Amount,
		Filled:    i.Filled,
		Status:    i.Status,
		Fee:       i.Fee,
		FeeQuote:  i.FeeQuote,
		FeeType:   i.FeeType,
		UpdateAt:  i.UpdateAt,
		ID:        i.ID,
	})
	if err_ != nil {
		return errs.New(core.ErrDbExecFail, err_)
	}
	return nil
}

func (i *ExOrder) CutPart(rate float64, fill bool) *ExOrder {
	filled := i.Filled
	part := &ExOrder{
		TaskID:    i.TaskID,
		Symbol:    i.Symbol,
		Enter:     i.Enter,
		OrderType: i.OrderType,
		OrderID:   i.OrderID,
		Side:      i.Side,
		CreateAt:  i.CreateAt,
		Price:     i.Price,
		Average:   i.Average,
		Amount:    i.Amount * rate,
		FeeType:   i.FeeType,
		UpdateAt:  i.UpdateAt,
	}
	i.Amount -= part.Amount
	if fill && i.Filled > 0 {
		// A remainder within AmtDust is rounding noise of the split, not a position left behind.
		if i.Filled-part.Amount <= core.AmtDust {
			part.Filled = i.Filled
			i.Filled = 0
		} else {
			part.Filled = part.Amount
			i.Filled -= part.Filled
		}
	} else if i.Filled > i.Amount {
		part.Filled = i.Filled - i.Amount
		i.Filled = i.Amount
	}
	if filled > 0 {
		feeRate := part.Filled / filled
		part.Fee = i.Fee * feeRate
		part.FeeQuote = i.FeeQuote * feeRate
		i.Fee -= part.Fee
		i.FeeQuote -= part.FeeQuote
	}
	if part.Filled >= part.Amount {
		part.Status = OdStatusClosed
	} else if part.Filled > 0 {
		part.Status = OdStatusPartOK
	} else {
		part.Status = OdStatusInit
	}
	if i.Filled >= i.Amount {
		i.Status = OdStatusClosed
	}
	return part
}

func (i *ExOrder) NanInfTo(v float64) {
	if i == nil {
		return
	}
	i.Price = stats.NanInfTo(i.Price, v)
	i.Fee = stats.NanInfTo(i.Fee, v)
	i.FeeQuote = stats.NanInfTo(i.FeeQuote, v)
}

func (i *ExOrder) Clone() *ExOrder {
	if i == nil {
		return nil
	}
	return &ExOrder{
		ID:        i.ID,
		TaskID:    i.TaskID,
		InoutID:   i.InoutID,
		Symbol:    i.Symbol,
		Enter:     i.Enter,
		OrderType: i.OrderType,
		OrderID:   i.OrderID,
		Side:      i.Side,
		CreateAt:  i.CreateAt,
		Price:     i.Price,
		Average:   i.Average,
		Amount:    i.Amount,
		Filled:    i.Filled,
		Status:    i.Status,
		Fee:       i.Fee,
		FeeQuote:  i.FeeQuote,
		FeeType:   i.FeeType,
		UpdateAt:  i.UpdateAt,
	}
}
