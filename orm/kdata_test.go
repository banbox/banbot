package orm

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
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

// skipIfExchangeUnreachable skips a test whose only dependency on the outside world, the live exchange REST API,
// failed (offline, geo-blocked HTTP 451, ...); any other error stays a failure.
func skipIfExchangeUnreachable(t *testing.T, err *errs.Error) {
	t.Helper()
	if err == nil {
		return
	}
	if err.Code == errs.CodeNetFail || strings.Contains(err.Message(), "exchange request failed") {
		t.Skipf("live exchange is not reachable from this host: %v", err)
	}
}

func TestAutoFetchOhlcv(t *testing.T) {
	testutil.RequireIntegration(t)
	err := initApp()
	if err != nil {
		panic(err)
	}
	exchange := testExchange
	// 交易对初始化
	if _, err = LoadMarkets(integrationSymbols, exchange, false, integrationMarketLoad()); err != nil {
		skipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	if err = loadIntegrationSymbols(); err != nil {
		panic(err)
	}
	err = InitListDatesWithExchange(integrationSymbols, exchange)
	if err != nil {
		panic(err)
	}
	exs, err := integrationSymbols.ResolveExchange(exchange, "BTC/USDT:USDT")
	if err != nil {
		panic(err)
	}
	stop := btime.UTCStamp()
	start := int64(0)
	q, conn, err := integrationConn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	_, klines, err := q.AutoFetchSeries(exchange, exs, "1m", start, stop, 1000, false, nil)
	if err != nil {
		skipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	for _, k := range klines {
		fmt.Printf("%v %v\n", k.TimeMS, k.Values)
	}
}

func TestFetchOhlcvs(t *testing.T) {
	testutil.RequireIntegration(t)
	err := initApp()
	if err != nil {
		panic(err)
	}
	exchange := testExchange
	pair := "BTC/USDT:USDT"
	curMS := btime.UTCStamp()
	limit := 127
	start := curMS - int64(limit)*60000
	arr, err := exchange.FetchOHLCV(pair, "1m", start, limit, nil)
	if err != nil {
		skipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	for _, k := range arr {
		fmt.Printf("{%v,%f,%f,%f,%f,%f},\n", k.Time, k.Open, k.High, k.Low, k.Close, k.Volume)
	}
}

func TestBulkDownOHLCV(t *testing.T) {
	testutil.RequireIntegration(t)
	err := initApp()
	if err != nil {
		skipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	exchange := testExchange
	_, err = LoadMarkets(integrationSymbols, exchange, false, integrationMarketLoad())
	if err != nil {
		skipIfExchangeUnreachable(t, err)
		t.Fatal(err)
	}
	ldSess, ldConn, err := integrationConn(context.Background())
	if err != nil {
		panic(err)
	}
	err = ldSess.LoadVenue(exchange.Info().ID)
	ldConn.Release()
	if err != nil {
		panic(err)
	}
	exsMap := integrationSymbols.ListSession(exchange.Info().ID, exchange.Info().MarketType)
	startMS := int64(1696982400000)
	err = BulkDownOHLCVWithOptions(exchange, exsMap, "1d", startMS, 0, 1, nil,
		NewKlineRuntimeOptions(&core.State{}, integrationConfig(), time.Now().UnixMilli(), integrationStorage))
	if err != nil {
		panic(err)
	}
}
