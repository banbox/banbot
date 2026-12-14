package metrics

import (
	"errors"
	"math"

	utils2 "github.com/banbox/banexg/utils"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg/errs"
)

// MeasuresByCurve annualises the Sharpe / Sortino of a daily curve with factor observations per year.
func MeasuresByCurve(cumRets []float64, factor float64) (float64, float64, *errs.Error) {
	if len(cumRets) == 0 {
		return 0, 0, nil
	}
	lastRet := cumRets[0]
	retRates := make([]float64, len(cumRets))
	for i, ret := range cumRets {
		retRates[i] = (ret - lastRet) / lastRet
		lastRet = ret
	}
	return CalcMeasures(retRates, FactorPeriods(factor), 0)
}

func CalcMeasures(returns []float64, periods int, riskFree float64) (float64, float64, *errs.Error) {
	sharpeFlt, err := stats.SharpeRatioBy(returns, riskFree, periods, true)
	if err != nil {
		return 0, 0, errs.New(errs.CodeRunTime, err)
	}
	sortineFlt, err := stats.SortinoRatioBy(returns, riskFree, periods, true)
	if err != nil {
		if !errors.Is(err, stats.ErrNoNegativeResults) {
			return sharpeFlt, 0, errs.New(errs.CodeRunTime, err)
		}
		sortineFlt = math.Inf(1)
	}
	return sharpeFlt, sortineFlt, nil
}

// CalcMeasuresByReal real & rangeSecs are required. tf is the period of the annualisation (1d) and factor the number
// of such periods per year, AnnualFactor of the portfolio's calendars (365 for 24x7 markets); an empty tf means
// tf=1d, factor=calendar.AnnualWindowDays (a 24x7 portfolio: a caller with a session calendar passes its own
// AnnualFactor). riskFree=0
func CalcMeasuresByReal(real []float64, rangeSecs int64, tf string, factor int, riskFree float64) (float64, float64, *errs.Error) {
	inLen := len(real)
	if inLen <= 1 {
		return 0, 0, nil
	}
	if tf == "" {
		tf, factor = "1d", calendar.AnnualWindowDays
	}
	tfSecs := utils2.TFToSecs(tf)
	yearSecs := utils2.TFToSecs("1y")
	// 期望数量=时间范围/年*年内周期数
	expNum := int(float64(rangeSecs) / float64(yearSecs) * float64(factor))
	rate := float64(inLen) / float64(expNum)
	step, smpNum := 1, 0
	if rate < 0.7 {
		// 输入数量远小于给定时间周期，使用输入数量对应周期
		smpNum = inLen
		tfSecs = int(float64(tfSecs) / rate)
	} else {
		// 输入数量远多于给定周期，计算采样步长
		// A range shorter than one period gives an infinite rate, whose
		// integer conversion is platform dependent. Sample every input then.
		if expNum > 0 {
			step = max(1, int(math.Round(rate)))
		}
		smpNum = inLen / step
		if smpNum <= 0 {
			return 0, 0, nil
		}
		tfSecs = int(rangeSecs) / smpNum
	}
	if tfSecs <= 0 {
		return 0, 0, nil
	}
	factor = yearSecs / tfSecs
	prevVal := real[0]
	inReturns := make([]float64, 0, smpNum+1)
	cumRets := make([]float64, 0, smpNum+1)
	for i := step; i < inLen; i += step {
		curVal := real[i]
		retVal := (curVal - prevVal) / prevVal
		if math.IsInf(retVal, 0) || math.IsNaN(retVal) {
			retVal = 0
		}
		inReturns = append(inReturns, retVal)
		prevVal = curVal
		cumRets = append(cumRets, curVal)
	}
	if len(inReturns) <= 1 {
		return 0, 0, nil
	}
	sharpe, sortino, err := CalcMeasures(inReturns, factor, riskFree)
	if err != nil {
		return 0, 0, err
	}
	sharpe = stats.NanInfTo(sharpe, 0)
	sortino = stats.NanInfTo(sortino, 0)
	return sharpe, sortino, nil
}

func CalcBtScore(profitPct, drawDownPct float64) float64 {
	var score float64
	if profitPct <= 0 {
		score = profitPct
	} else {
		// 盈利时返回无回撤收益率
		score = profitPct * math.Pow(1-drawDownPct/100, 1.5)
	}
	return stats.NanInfTo(score, 0)
}
