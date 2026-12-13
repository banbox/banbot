package ormtest

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type LocalReadExchange struct {
	banexg.BanExchange
	InfoX  *banexg.ExgInfo
	Market *banexg.Market
}

func (e *LocalReadExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *LocalReadExchange) GetMarket(string) (*banexg.Market, *errs.Error) {
	return e.Market, nil
}

func (e *LocalReadExchange) HasApi(string, string) bool { return false }
