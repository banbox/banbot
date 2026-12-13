package goods

import (
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func (f *PriceFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNoContext(f.Name)
	}
	return filterByOHLCV(deps, symbols, "1h", timeMS, 1, core.AdjFront,
		func(s string, klines []*banexg.Kline) bool {
			if len(klines) == 0 {
				return f.AllowEmpty
			}
			return f.validatePrice(s, klines[len(klines)-1].Close, deps.Exchange)
		})
}

func (f *PriceFilter) validatePrice(symbol string, price float64, exchange banexg.BanExchange) bool {
	if exchange == nil {
		return false
	}
	if f.Precision > 0 {
		pip, err := exchange.PriceOnePip(symbol)
		if err != nil {
			log.Error("get one pip of price fail", zap.String("symbol", symbol))
			return false
		}
		chgPrec := pip / price
		if chgPrec > f.Precision {
			log.Info("PriceFilter drop, 1 unit fail", zap.String("pair", symbol), zap.Float64("p", chgPrec))
			return false
		}
	}

	if f.MaxUnitValue > 0 {
		market, err := exchange.GetMarket(symbol)
		if err != nil {
			log.Error("PriceFilter drop, market not exist", zap.String("pair", symbol))
			return false
		}
		if unit := buyUnit(market); unit > 0 {
			unitVal := unit * price
			if unitVal > f.MaxUnitValue {
				log.Info("PriceFilter drop, unit value too small", zap.String("pair", symbol),
					zap.Float64("uv", unitVal))
				return false
			}
		}
	}

	if f.Min > 0 && price < f.Min {
		log.Info("PriceFilter drop, price too small", zap.String("pair", symbol), zap.Float64("price", price))
		return false
	}

	if f.Max > 0 && f.Max < price {
		log.Info("PriceFilter drop, price too big", zap.String("pair", symbol), zap.Float64("price", price))
		return false
	}
	return true
}

// buyUnit is the smallest quantity increment of a buy order: the venue's buy step (board lot of a stock), else
// the amount precision step. 0 = unknown.
func buyUnit(market *banexg.Market) float64 {
	if market.Rules != nil && market.Rules.BuyQtyStep > 0 {
		return market.Rules.BuyQtyStep
	}
	if lot := market.BoardLot(); lot > 1 {
		return lot
	}
	if market.Precision == nil {
		return 0
	}
	unit := market.Precision.Amount
	if unit > 0 && market.Precision.ModeAmount != banexg.PrecModeTickSize {
		unit = math.Pow(0.1, unit)
	}
	return unit
}

func (f *RateOfChangeFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return filterByOHLCV(deps, symbols, "1d", timeMS, f.BackDays, core.AdjFront, f.validate)
}

func (f *RateOfChangeFilter) validate(pair string, arr []*banexg.Kline) bool {
	if len(arr) == 0 {
		return f.AllowEmpty
	}
	hhigh := arr[0].High
	llow := arr[0].Low
	for _, k := range arr[1:] {
		hhigh = max(hhigh, k.High)
		llow = min(llow, k.Low)
	}
	roc := float64(0)
	if llow > 0 {
		roc = (hhigh - llow) / llow
	}
	if f.Min > roc {
		log.Info("RateOfChangeFilter drop by min", zap.String("pair", pair), zap.Float64("roc", roc))
		return false
	}
	if f.Max > 0 && f.Max < roc {
		log.Info("RateOfChangeFilter drop by max", zap.String("pair", pair), zap.Float64("roc", roc))
		return false
	}
	return true
}
