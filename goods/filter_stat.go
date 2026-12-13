package goods

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/corr"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"gonum.org/v1/gonum/floats"
)

func (f *CorrelationFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNoContext(f.Name)
	}
	return f.filter(deps, deps.Symbols, deps.Exchange, symbols, timeMS)
}

func (f *CorrelationFilter) filter(deps *FilterContext, state *catalog.Catalog,
	exchange banexg.Venue, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for correlation filter")
	}
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for correlation filter")
	}
	if f.Timeframe == "" || f.BackNum == 0 || f.Max == 0 && f.TopN == 0 && f.TopRate == 0 {
		return symbols, nil
	}
	if f.BackNum < 10 {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "`CorrelationFilter.back_num` should >= 10, cur: %v", f.BackNum)
	}
	topN := correlationTopN(f.TopN, f.TopRate, len(symbols))
	var skips []string
	var names = make([]string, 0, len(symbols))
	var dataArr = make([][]float64, 0, len(symbols))
	for _, pair := range symbols {
		exs, err := state.Resolve(pair)
		if err != nil {
			skips = append(skips, pair)
			continue
		}
		_, rows, err := deps.querySeries(exs, f.Timeframe, 0, timeMS, f.BackNum)
		if err != nil || len(rows)*2 < f.BackNum {
			skips = append(skips, pair)
			continue
		}
		prices := make([]float64, 0, len(rows))
		badRow := false
		for _, row := range rows {
			closeVal, err_ := row.CloseValue()
			if err_ != nil {
				skips = append(skips, pair)
				badRow = true
				break
			}
			prices = append(prices, closeVal)
		}
		if badRow {
			continue
		}
		names = append(names, pair)
		if len(prices) > f.BackNum {
			prices = prices[:f.BackNum]
		}
		dataArr = append(dataArr, prices)
	}
	nameNum := len(names)
	if nameNum <= 3 {
		log.Warn("too less symbols, skip CorrelationFilter", zap.Int("num", nameNum))
		return symbols, nil
	}
	if len(skips) > 0 {
		log.Warn("skip for klines too less", zap.Strings("codes", skips))
	}
	mat, avgs, err_ := corr.CalcCorrMat(f.BackNum, dataArr, true)
	if err_ != nil {
		return nil, errs.New(errs.CodeRunTime, err_)
	}
	if f.Sort != "asc" && f.Sort != "desc" {
		// Use default sorting 使用默认排序
		result := make([]string, 0, nameNum)
		for i, avg := range avgs {
			if f.Min != 0 && avg < f.Min {
				continue
			}
			if f.Max != 0 && avg > f.Max {
				continue
			}
			result = append(result, names[i])
			if topN > 0 && len(result) >= topN {
				break
			}
		}
		return result, nil
	}
	// 按要求基于平均相似度排序
	lefts := make(map[int]bool)
	for i := range avgs {
		lefts[i] = true
	}
	isAsc := f.Sort == "asc"
	it := &IdVal{Id: 0, Val: avgs[0]}
	for id := 1; id < len(avgs); id++ {
		if betterCorrelationCandidate(avgs[id], id, it.Val, it.Id, isAsc) {
			it = &IdVal{Id: id, Val: avgs[id]}
		}
	}
	sels := make([]*IdVal, 0, len(avgs))
	sels = append(sels, it)
	delete(lefts, it.Id)
	for len(lefts) > 0 {
		// 针对每个剩余标的，计算与所有sels的平均相似度
		it = nil
		for id := range lefts {
			vals := make([]float64, 0, len(sels))
			for _, v := range sels {
				vals = append(vals, mat.At(id, v.Id))
			}
			avg := floats.Sum(vals) / float64(len(vals))
			if it == nil || betterCorrelationCandidate(avg, id, it.Val, it.Id, isAsc) {
				it = &IdVal{Id: id, Val: avg}
			}
		}
		sels = append(sels, &IdVal{Id: it.Id, Val: avgs[it.Id]})
		delete(lefts, it.Id)
	}
	// 按规则过滤
	result := make([]string, 0, nameNum)
	for _, item := range sels {
		if f.Min != 0 && item.Val < f.Min {
			continue
		}
		if f.Max != 0 && item.Val > f.Max {
			continue
		}
		result = append(result, names[item.Id])
		if topN > 0 && len(result) >= topN {
			break
		}
	}
	return result, nil
}

// correlationTopN resolves the effective top count without mutating the filter.
func correlationTopN(topN int, topRate float64, total int) int {
	if topRate > 0 {
		rateNum := int(math.Round(float64(total) * topRate))
		if topN == 0 || topN > rateNum {
			return rateNum
		}
	}
	return topN
}

func betterCorrelationCandidate(value float64, id int, currentValue float64, currentID int, ascending bool) bool {
	valueFinite := !math.IsNaN(value) && !math.IsInf(value, 0)
	currentFinite := !math.IsNaN(currentValue) && !math.IsInf(currentValue, 0)
	if valueFinite != currentFinite {
		return valueFinite
	}
	if !valueFinite || value == currentValue {
		return id < currentID
	}
	if ascending {
		return value < currentValue
	}
	return value > currentValue
}

type IdVal struct {
	Id  int
	Val float64
}

func (f *VolatilityFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return filterByOHLCV(deps, symbols, "1d", timeMS, f.BackDays, core.AdjFront,
		func(s string, klines []*banexg.Kline) bool {
			if len(klines) == 0 {
				return f.AllowEmpty
			}
			data := make([]float64, 0, len(klines))
			for i, value := range klines[1:] {
				data = append(data, value.Close/klines[i].Close)
			}
			result := stats.StdDevVolatility(data, 1)
			if result < f.Min || f.Max > 0 && result > f.Max {
				log.Info("VolatilityFilter drop", zap.String("pair", s), zap.Float64("v", result))
				return false
			}
			return true
		})
}
