package catalog_test

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestFetchOhlcvs(t *testing.T) {
	testutil.RequireLive(t, testutil.ExchangeHosts...)
	err := catalogtest.InitApp()
	if err != nil {
		panic(err)
	}
	exchange := ormtest.TestExchange
	pair := "BTC/USDT:USDT"
	curMS := btime.UTCStamp()
	limit := 127
	start := curMS - int64(limit)*60000
	arr, err := exchange.(banexg.OHLCVFetcher).FetchOHLCV(pair, "1m", start, limit, nil)
	if err != nil {
		ormtest.SkipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	for _, k := range arr {
		fmt.Printf("{%v,%f,%f,%f,%f,%f},\n", k.Time, k.Open, k.High, k.Low, k.Close, k.Volume)
	}
}
