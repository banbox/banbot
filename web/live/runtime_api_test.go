package live

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
)

type apiExchangeStub struct{ banexg.BanExchange }

func (*apiExchangeStub) Info() *banexg.ExgInfo {
	return &banexg.ExgInfo{ID: "runtime-api", MarketType: "spot"}
}

func TestEnabledRuntimeAPIStartsWithOwnedRoutesAndStops(t *testing.T) {
	deps := testHandlerDeps(t)
	dataDir := t.TempDir()
	uiDir := filepath.Join(dataDir, "uidist")
	if err := os.MkdirAll(uiDir, 0755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"index.html": "runtime UI", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(uiDir, name), []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}
	reservation, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := reservation.Addr().(*net.TCPAddr).Port
	_ = reservation.Close()
	deps.Config = config.NewSpecWithDirs(&config.Config{APIServer: &config.APIServerConfig{
		Enable: true, BindIPAddr: "127.0.0.1", Port: port, JWTSecretKey: wp12Secret,
		Users: []*config.UserConfig{{Username: "reader"}},
	}}, dataDir, "")
	deps.Symbols = catalog.NewCatalogForVenue("runtime-api")
	if err := deps.Symbols.SetInstruments([]*orm.Instrument{{ID: 10, Scope: "runtime-api", Kind: orm.KindSpot, Symbol: "OWNED/USDT", Base: "OWNED", Quote: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	deps.Storage = storage.NewStorage(nil, false, "runtime-api-test")
	deps.Catalog = datasource.NewDataSourceCatalog()
	exchange := &apiExchangeStub{}
	bindTestMarket(deps, exchange, "acc")
	deps.Strategies = engine.NewState()
	deps.Market = marketstate.NewMarketState()
	deps.Trading = biz.NewTradingState()
	server, runErr := StartApi(nil, deps)
	if runErr != nil {
		t.Fatal(runErr)
	}
	if server == nil {
		t.Fatal("enabled runtime API did not start")
	}
	defer func() { server.Stop(); server.Join() }()
	client := &http.Client{Timeout: time.Second}
	url := "http://" + net.JoinHostPort("127.0.0.1", fmt.Sprint(port)) + "/api/kline/symbols"
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, err := client.Get(url)
		if err == nil {
			_ = response.Body.Close()
			if response.StatusCode != http.StatusUnauthorized {
				t.Fatalf("unauthenticated symbols response: %d", response.StatusCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Authorization", "Bearer "+wp12Token(t, "reader", time.Now().Add(time.Hour)))
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, readErr := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if response.StatusCode != http.StatusOK || !strings.Contains(string(body), "OWNED/USDT") {
		t.Fatalf("owned symbols response: %d %s", response.StatusCode, body)
	}
	client.CloseIdleConnections()
	server.Stop()
	joined := make(chan struct{})
	go func() { server.Join(); close(joined) }()
	select {
	case <-joined:
	case <-time.After(3 * time.Second):
		t.Fatal("runtime API did not finish shutdown")
	}
}
