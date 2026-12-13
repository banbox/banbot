package opt

import (
	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
)

// CutOrdersInRange performs the same replay-window clipping
// with an explicit symbol catalog and storage owner.
func CutOrdersInRange(orders []*ormo.InOutOrder, startMS, endMS int64, deps *biz.RuntimeDeps) (map[int32][]*ormo.InOutOrder, *errs.Error) {
	return cutOrdersInRange(orders, startMS, endMS, NewReportDeps(deps))
}

func cutOrdersInRange(orders []*ormo.InOutOrder, startMS, endMS int64, deps *ReportDeps) (map[int32][]*ormo.InOutOrder, *errs.Error) {
	if err := deps.validateSeries(); err != nil {
		return nil, err
	}
	pairOrders := make(map[int32][]*ormo.InOutOrder)
	cloneIds := make(map[int64]bool)
	for _, od := range orders {
		enterMS := od.RealEnterMS()
		exitMS := od.RealExitMS()
		if enterMS >= endMS || exitMS > 0 && exitMS <= startMS {
			continue
		}
		var curOd *ormo.InOutOrder
		if enterMS >= startMS && exitMS <= endMS {
			curOd = od
		} else {
			curOd = od.Clone()
			cloneIds[curOd.ID] = true
		}
		sid := deps.orderSid(od)
		pairOrders[sid] = append(pairOrders[sid], curOd)
	}
	for pair, items := range pairOrders {
		tfMap := make(map[string]int)
		minTF, minTfSecs := "", 0
		for _, od := range items {
			if _, ok := tfMap[od.Timeframe]; !ok {
				secs := utils2.TFToSecs(od.Timeframe)
				tfMap[od.Timeframe] = secs
				if minTF == "" || secs < minTfSecs {
					minTfSecs = secs
					minTF = od.Timeframe
				}
			}
		}
		tfMSecs := int64(minTfSecs * 1000)
		var exs *orm.Instrument
		var err *errs.Error
		exs, err = deps.pairInstrument(pair, items)
		if err != nil {
			return nil, err
		}
		var rows []*orm.DataSeries
		queries, release, queryErr := deps.queries(exs)
		if queryErr != nil {
			return nil, queryErr
		}
		_, rows, err = series.On(queries).GetSeries(deps.context(), exs, minTF, startMS, endMS, 1, false)
		release()
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			continue
		}
		priceOpen, err_ := rows[0].OpenValue()
		if err_ != nil {
			return nil, errs.New(core.ErrInvalidBars, err_)
		}
		openMS := rows[0].TimeMS
		queries, release, queryErr = deps.queries(exs)
		if queryErr != nil {
			return nil, queryErr
		}
		_, rows, err = series.On(queries).GetSeries(deps.context(), exs, minTF, 0, endMS, 1, false)
		release()
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			return nil, errs.NewMsg(errs.CodeRunTime, "no kline before %v -%v", pair, endMS)
		}
		last := rows[len(rows)-1]
		priceClose, err_ := last.CloseValue()
		if err_ != nil {
			return nil, errs.New(core.ErrInvalidBars, err_)
		}
		closeMS := last.TimeMS + tfMSecs
		for _, od := range items {
			if _, ok := cloneIds[od.ID]; !ok {
				continue
			}
			// 订单持仓超过时间区间，使用首尾价格重新计算
			amtRate := float64(1)
			if od.RealEnterMS() < openMS {
				od.InitPrice = priceOpen
				if od.Enter != nil {
					curAmt := od.EnterCost() / priceOpen
					amtRate = curAmt / od.Enter.Filled
					od.Enter.Filled = curAmt
					od.Enter.Amount = curAmt
					od.Enter.CreateAt = openMS
					od.Enter.UpdateAt = openMS
					od.Enter.Price = priceOpen
					od.Enter.Average = priceOpen
				}
			}
			if od.Exit != nil {
				if amtRate != 1 {
					od.Exit.Amount *= amtRate
					od.Exit.Filled *= amtRate
				}
				if od.RealExitMS() > closeMS {
					od.Exit.CreateAt = closeMS
					od.Exit.UpdateAt = closeMS
					od.Exit.Price = priceClose
					od.Exit.Average = priceClose
				}
			}
			od.UpdateProfits(priceClose)
		}
	}
	return pairOrders, nil
}
