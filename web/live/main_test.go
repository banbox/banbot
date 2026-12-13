package live

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

func TestAPIServerStopAndJoinAreIdempotent(t *testing.T) {
	app := fiber.New()
	listenRelease := make(chan struct{})
	shutdownStarted := make(chan struct{})
	shutdownRelease := make(chan struct{})
	var shutdownCalls atomic.Int32
	app.Hooks().OnShutdown(func() error {
		if shutdownCalls.Add(1) == 1 {
			close(shutdownStarted)
		}
		<-shutdownRelease
		return nil
	})

	server := newAPIServer(app, func() error {
		<-listenRelease
		return nil
	})

	stopReturned := make(chan struct{})
	go func() {
		server.Stop()
		close(stopReturned)
	}()
	select {
	case <-stopReturned:
	case <-time.After(time.Second):
		t.Fatal("Stop blocked")
	}
	server.Stop()

	select {
	case <-shutdownStarted:
	case <-time.After(time.Second):
		t.Fatal("Shutdown was not started")
	}
	if got := shutdownCalls.Load(); got != 1 {
		t.Fatalf("shutdown calls = %d, want 1", got)
	}

	joined := make(chan struct{})
	go func() {
		server.Join()
		close(joined)
	}()
	select {
	case <-joined:
		t.Fatal("Join returned before Listen finished")
	default:
	}

	close(listenRelease)
	select {
	case <-joined:
		t.Fatal("Join returned before Shutdown finished")
	case <-time.After(50 * time.Millisecond):
	}
	close(shutdownRelease)
	select {
	case <-joined:
	case <-time.After(time.Second):
		t.Fatal("Join blocked after Listen finished")
	}
	server.Join()
}

// startableAPIDeps returns the complete runtime an API server needs, bound to
// its own data directory and a port that can never be listened on.
func startableAPIDeps(t *testing.T) *biz.RuntimeDeps {
	t.Helper()
	deps := testHandlerDeps(t)
	dataDir := t.TempDir()
	uiDir := filepath.Join(dataDir, "uidist")
	if err := os.MkdirAll(uiDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"index.html": "ok", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(uiDir, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	deps.Config = config.NewSpecWithDirs(&config.Config{APIServer: &config.APIServerConfig{
		Enable: true, BindIPAddr: "127.0.0.1", Port: -1, JWTSecretKey: "test-secret",
	}}, dataDir, "")
	deps.Symbols = catalog.NewCatalogForVenue("start-api")
	deps.Storage = storage.NewStorage(nil, false, "start-api-test")
	deps.Catalog = datasource.NewDataSourceCatalog()
	exchange := &apiExchangeStub{}
	bindTestMarket(deps, exchange, "acc")
	deps.Strategies = engine.NewState()
	deps.Market = marketstate.NewMarketState()
	deps.Data = data.NewRuntimeDeps(deps.Env, deps.Market, deps.Strategies, deps.Catalog, deps.Dump, deps.Callbacks)
	return deps
}

func TestStartAPIWithDepsFinishesAfterListenFailure(t *testing.T) {
	server, err := startApiWithDeps(nil, startableAPIDeps(t))
	if err != nil || server == nil {
		t.Fatalf("startApiWithDeps = %v, %v", server, err)
	}
	server.app.Get("/regression/panic", func(*fiber.Ctx) error { panic("regression") })
	response, requestErr := server.app.Test(httptest.NewRequest("GET", "/regression/panic", nil), -1)
	if requestErr != nil {
		t.Fatal(requestErr)
	}
	defer response.Body.Close()
	if response.StatusCode != fiber.StatusInternalServerError {
		t.Fatalf("panic status = %d", response.StatusCode)
	}
	server.Join()
}

func TestStartApiWithDepsAllowsDisabledAPI(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpec(&config.Config{})
	server, err := startApiWithDeps(nil, deps)
	if err != nil || server != nil {
		t.Fatalf("disabled API start = %v, %v; want nil, nil", server, err)
	}
	if server, err := startApiWithDeps(nil, nil); err == nil || server != nil {
		t.Fatalf("start without a runtime = %v, %v; want an error", server, err)
	}
}

// An unbound handler owns an empty runtime: every read is neutral or an
// error, whatever the process-wide configuration holds.
func TestUnboundAPIHandlersNeverReadProcessState(t *testing.T) {

	h := newAPIHandlers(nil)
	if h.Deps == nil || h.Remote == nil {
		t.Fatal("unbound handler has no owned runtime")
	}
	if h.ConfigView() != nil || h.RunEnv() != "" || h.StartAt() != 0 || h.NowMS() != 0 || h.LastProcessMS() != 0 ||
		len(h.MarketRefs()) != 0 || h.SymbolMarket("A/USDT") != nil || h.Wallet("acc") != nil || h.Jobs("acc") != nil || h.StrategyVersions() != nil ||
		h.TaskID("acc") != -1 || len(h.ApiUsers()) != 0 || h.EnvReal() || h.ApprovalDryRun() {
		t.Fatal("unbound handler exposed process-wide state")
	}
	if exchange, err := h.AccountExchange("acc"); err == nil || exchange != nil {
		t.Fatal("unbound handler resolved an account venue")
	}
	if _, _, err := h.OrderConn(false); err == nil {
		t.Fatal("unbound handler opened an order database")
	}
	if h.Remote.CanOperate("acc") {
		t.Fatal("unbound command service accepted a process-wide account")
	}
	if _, _, err := h.ReadLog(10, 0); err != portfolio.ErrNoLogFile {
		t.Fatalf("unbound log read = %v", err)
	}
}

func newAPIServer(app *fiber.App, listen func() error) *apiServer {
	return newAPIServerWithHub(app, listen, nil)
}
