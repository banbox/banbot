package download

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg/errs"
)

func TestContextualKlineOperationErrorMakesEmptyFailureAuditable(t *testing.T) {
	err := contextualKlineOperationError("download", "BTC/USDT:USDT", "15m", 1_785_024_000_000, 1_785_628_800_000, 672,
		errs.NewMsg(errs.CodeRunTime, ""))
	if err == nil || !strings.Contains(err.Message(), "BTC/USDT:USDT") ||
		!strings.Contains(err.Message(), "empty error code") {
		t.Fatalf("fetch error = %#v", err)
	}
}

func TestAutoFetchOhlcv(t *testing.T) {
	testutil.RequireLive(t, testutil.ExchangeHosts...)
	err := catalogtest.InitApp()
	if err != nil {
		panic(err)
	}
	exchange := ormtest.TestExchange
	// 交易对初始化
	if _, err = catalog.LoadMarkets(catalogtest.IntegrationSymbols, exchange, false, catalogtest.IntegrationMarketLoad()); err != nil {
		ormtest.SkipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	if err = catalogtest.LoadIntegrationSymbols(); err != nil {
		panic(err)
	}
	err = InitListDatesWithExchange(context.Background(), catalogtest.IntegrationSymbols, exchange)
	if err != nil {
		panic(err)
	}
	exs, err := catalogtest.IntegrationSymbols.ResolveExchange(exchange, "BTC/USDT:USDT")
	if err != nil {
		panic(err)
	}
	stop := btime.UTCStamp()
	start := int64(0)
	q, conn, err := catalogtest.IntegrationConn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	_, klines, err := On(q).AutoFetchSeries(exchange, exs, "1m", start, stop, 1000, false, nil)
	if err != nil {
		ormtest.SkipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	for _, k := range klines {
		fmt.Printf("%v %v\n", k.TimeMS, k.Values)
	}
}

func TestBulkDownOHLCV(t *testing.T) {
	testutil.RequireLive(t, testutil.ExchangeHosts...)
	err := catalogtest.InitApp()
	if err != nil {
		ormtest.SkipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	exchange := ormtest.TestExchange
	_, err = catalog.LoadMarkets(catalogtest.IntegrationSymbols, exchange, false, catalogtest.IntegrationMarketLoad())
	if err != nil {
		ormtest.SkipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	ldSess, ldConn, err := catalogtest.IntegrationConn(context.Background())
	if err != nil {
		panic(err)
	}
	err = catalog.On(ldSess).LoadVenue(context.Background(), exchange.Info().ID)
	ldConn.Release()
	if err != nil {
		panic(err)
	}
	exsMap := catalogtest.IntegrationSymbols.ListSession(exchange.Info().ID, exchange.Info().MarketType)
	startMS := int64(1696982400000)
	err = BulkDownOHLCVWithOptions(exchange, exsMap, "1d", startMS, 0, 1, nil,
		storage.NewKlineRuntimeOptions(&core.State{}, storagetest.IntegrationConfig(), time.Now().UnixMilli(), storagetest.IntegrationStorage))
	if err != nil {
		panic(err)
	}
}
