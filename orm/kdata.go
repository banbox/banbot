package orm

import (
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// scaleKline returns bar with prices times price and volumes times volume: bar itself when both are 1.
func ScaleKline(bar *banexg.Kline, price, volume float64) *banexg.Kline {
	if price == 1 && volume == 1 {
		return bar
	}
	k := bar.Clone()
	k.Open *= price
	k.High *= price
	k.Low *= price
	k.Close *= price
	k.Volume *= volume
	k.BuyVolume *= volume
	return k
}

func KlineDownloadDisabledError(operation string) *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "%s: K-line download is disabled for strict backtests", operation)
}
