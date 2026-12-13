package venue

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func precNum(exchange banexg.BanExchange, symbol string, num float64, source string) (float64, *errs.Error) {
	if exchange == nil {
		return 0, errs.NewMsg(core.ErrExgNotInit, "exchange is required")
	}
	market, err := exchange.GetMarket(symbol)
	if err != nil {
		return 0, err
	}
	var res float64
	if source == "cost" {
		res, err = exchange.PrecCost(market, num)
	} else if source == "price" {
		res, err = exchange.PrecPrice(market, num)
	} else if source == "amount" {
		// For contract markets with ContractSize != 1, convert coin amount to contracts,
		// apply precision, then convert back to coins.
		// OKX uses contract units for derivatives (sz = number of contracts)
		if market.Contract && market.ContractSize > 0 && market.ContractSize != 1 {
			num = num / market.ContractSize
			res, err = exchange.PrecAmount(market, num)
			if err == nil {
				res = res * market.ContractSize
			}
		} else {
			res, err = exchange.PrecAmount(market, num)
		}
	} else if source == "fee" {
		res, err = exchange.PrecFee(market, num)
	} else {
		panic("invalid source to prec: " + source)
	}
	return res, err
}

func PrecCost(exchange banexg.BanExchange, symbol string, cost float64) (float64, *errs.Error) {
	return precNum(exchange, symbol, cost, "cost")
}
