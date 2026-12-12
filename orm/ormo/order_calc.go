package ormo

import (
	"math"

	utils2 "github.com/banbox/banexg/utils"
)

func CalcTimeRange(odList []*InOutOrder) (int64, int64) {
	if len(odList) == 0 {
		return 0, 0
	}
	// An order that never entered (RealEnterMS == 0) must not pin the range start to 0.
	var startMS, endMS int64
	for _, od := range odList {
		curEnter := od.RealEnterMS()
		curExit := od.RealExitMS()
		// RealEnterMS prefers Enter.UpdateAt, which can be stamped after the order already exited
		// (late entry-order update); an order cannot start after it ended.
		if curExit > 0 && curEnter > curExit {
			curEnter = curExit
		}
		if curEnter > 0 && (startMS == 0 || curEnter < startMS) {
			startMS = curEnter
		}
		endMS = max(endMS, curExit)
	}
	return startMS, endMS
}

/*
CalcUnitReturns 计算单位每日回报金额

odList 订单列表，可无序
closes 对应tfMSecs的每个单位收盘价，可为空
startMS 区间开始时间，13位时间戳
endMS 区间结束时间，13位时间戳
tfMSecs 单位的毫秒间隔
*/
func CalcUnitReturns(odList []*InOutOrder, closes []float64, startMS, endMS, tfMSecs int64) ([]float64, int, int) {
	arrLen := int((endMS - startMS) / tfMSecs)
	returns := make([]float64, arrLen)
	dayOff, dayEnd := 0, 0
	for i, od := range odList {
		entryMS := od.RealEnterMS()
		entryAlignMS := utils2.AlignTfMSecs(entryMS, tfMSecs)
		offset := int((entryAlignMS - startMS) / tfMSecs)
		dirt := float64(1)
		if od.Short {
			dirt = -1
		}
		if i == 0 {
			dayOff = offset
		}
		entryPrice := od.Enter.Average
		exitPrice := od.Exit.Average
		exitMS := od.RealExitMS()
		if exitMS <= entryMS {
			continue
		}
		holdNumF := float64((exitMS-entryAlignMS)/tfMSecs + 1)
		holdNum := int(math.Ceil(holdNumF))
		priceStep := (exitPrice - entryPrice) / holdNumF
		posPrice := entryPrice + priceStep // 模拟每个单位的收盘价
		enterCost := od.EnterCost()

		rets := make([]float64, holdNum)
		idx := 0
		if od.Enter != nil {
			rets[idx] -= od.Enter.FeeQuote
		}

		// 计算在每个时间单位上的回报
		openPrice := entryPrice
		for entryAlignMS < exitMS {
			closePrice := exitPrice
			if exitMS > entryAlignMS+tfMSecs {
				if offset+idx < len(closes) {
					closePrice = closes[offset+idx]
				} else {
					closePrice = posPrice
				}
			}
			ret := (closePrice - openPrice) / entryPrice * dirt * enterCost
			if idx < len(rets) {
				rets[idx] += ret
			}
			idx += 1
			entryAlignMS += tfMSecs
			openPrice = closePrice
			posPrice += priceStep
		}
		if idx-1 < len(rets) && od.Exit != nil {
			rets[idx-1] -= od.Exit.FeeQuote
		}
		// 累加利润
		for j, v := range rets {
			if offset+j >= len(returns) {
				break
			}
			returns[offset+j] += v
		}
		dayEnd = offset + len(rets)
	}
	return returns, dayOff, dayEnd
}
