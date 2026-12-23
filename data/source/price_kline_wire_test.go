package source

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

type priceWireEnv struct {
	Env
	venue banexg.Venue
}

func (e priceWireEnv) DataVenue(*orm.Instrument) banexg.Venue { return e.venue }
func (e priceWireEnv) HistoryDownloadAllowed(bool) bool       { return true }

// The price type must reach the adapter under the key it reads: otherwise the venue's trade candle
// endpoint answers and trade prices are stored as mark/index/premium series.
func TestPriceKlineSourcesRequestPriceSeriesEndpoints(t *testing.T) {
	const symbol = "BTC/USDT:USDT"
	for _, tc := range []struct {
		source *PriceKlineDataSource
		path   string
	}{
		{NewMarkKlineDataSource(nil), "/markPriceKlines"},
		{NewIndexKlineDataSource(nil), "/indexPriceKlines"},
		{NewPremiumKlineDataSource(nil), "/premiumIndexKlines"},
	} {
		var paths []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			paths = append(paths, req.URL.Path)
			if price := req.URL.Query().Get("price"); price != "" {
				t.Errorf("unexpected query argument price=%s", price)
			}
			open := req.URL.Query().Get("startTime")
			openMS, _ := strconv.ParseInt(open, 10, 64)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[[` + open + `,"1","2","0.5","1.5","0",` + strconv.FormatInt(openMS+3599999, 10) + `,"0",1,"0","0","0"]]`))
		}))
		defer srv.Close()
		exg, err := bex.New("binance", map[string]interface{}{banexg.OptMarketType: banexg.MarketLinear})
		if err != nil {
			t.Fatal(err)
		}
		exg.SetOnHost(func(string) string { return srv.URL })
		exg.(interface{ SetMarkets(banexg.MarketMap) }).SetMarkets(banexg.MarketMap{symbol: {ID: "BTCUSDT",
			Symbol: symbol, Type: banexg.MarketLinear, Linear: true, Swap: true, Contract: true}})
		tc.source.BindEnv(priceWireEnv{venue: exg})
		// A window inside the last day, so that REST (not the monthly archive) serves it.
		end := time.Now().UTC().Truncate(time.Hour)
		sub := &orm.Subscription{Ins: &orm.Instrument{ID: 1, Symbol: symbol}, TimeFrame: "1h"}
		rows, errF := tc.source.FetchHistory(context.Background(), sub, end.Add(-time.Hour).UnixMilli(), end.UnixMilli())
		if errF != nil || len(rows) != 1 {
			t.Fatalf("%s: rows=%d err=%v", tc.path, len(rows), errF)
		}
		if len(paths) != 1 || paths[0] != tc.path {
			t.Fatalf("requested %v, want %s", paths, tc.path)
		}
	}
}
