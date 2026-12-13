package data

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/cliui"
	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// fakeVenue is an adapter session with identity metadata only.
func fakeVenue(id, marketType string) banexg.BanExchange {
	return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
}

// bindTestMarkets makes the exchanges the markets of the server's runtime (one market per exchange, labelled
// "<venue>_<type>") and binds the catalog to them, as the composition root does.
func bindTestMarkets(s *Handlers, exchanges ...banexg.BanExchange) *exgmarket.Markets {
	markets := exgmarket.MarketsOf(exchanges...)
	s.Data.Markets = markets
	s.Data.Exchange, s.Data.ExchangeName, s.Data.MarketType = nil, "", ""
	if s.Data.Symbols != nil {
		s.Data.Symbols.BindMarkets(markets)
	}
	return markets
}

// bindLabelledMarket makes exchange the runtime's only market under a label chosen by the test (the label a
// configuration fixture uses).
func bindLabelledMarket(s *Handlers, label string, exchange banexg.BanExchange) *exgmarket.Markets {
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: label, Type: exchange.Info().MarketType}, exchange, exchange)
	s.Data.Markets = markets
	if s.Data.Symbols != nil {
		s.Data.Symbols.BindMarkets(markets)
	}
	return markets
}

// twoMarketServer is a dev server whose runtime has a spot market on venue "alpha" and a linear market on venue
// "beta", each listing one instrument.
func twoMarketServer(t *testing.T) (*Handlers, banexg.BanExchange, banexg.BanExchange) {
	t.Helper()
	symbols := catalog.NewCatalog()
	if err := symbols.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "beta", Kind: orm.KindPerp, Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"},
		{ID: 3, Scope: "gamma", Kind: orm.KindSpot, Symbol: "XRP/USDT", Base: "XRP", Quote: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop(); s.Join() })
	s.Data.Symbols = symbols
	alpha, beta := fakeVenue("alpha", banexg.MarketSpot), fakeVenue("beta", banexg.MarketLinear)
	bindTestMarkets(s, alpha, beta)
	return s, alpha, beta
}

func TestDevServerDataForSelectsMarketByLabel(t *testing.T) {
	s, _, beta := twoMarketServer(t)
	got, market, cleanup, err := s.DataFor(context.Background(), "beta_linear", "test")
	if err != nil {
		t.Fatal(err)
	}
	cleanup()
	if market.Label != "beta_linear" || got.Exchange != beta || got.Symbols != s.Data.Symbols {
		t.Fatalf("selected market %q with venue %v", market.Label, got.Exchange)
	}
	if s.Data.Exchange != nil {
		t.Fatal("selecting a market scoped the runtime's own dependencies")
	}
	if again, _, _, _ := s.DataFor(context.Background(), "beta_linear", "test"); again.Exchange != beta {
		t.Fatal("second selection lost the market's data venue")
	}
}

func TestDevServerDataForRejectsUnknownAndAmbiguousMarket(t *testing.T) {
	s, _, _ := twoMarketServer(t)
	got, market, cleanup, err := s.DataFor(context.Background(), "gamma_spot", "test")
	if err == nil || err.Code != errs.CodeParamInvalid || !strings.Contains(err.Message(), "alpha_spot, beta_linear") {
		t.Fatalf("unknown market label error = %v", err)
	}
	if got != nil || market != nil || cleanup != nil {
		t.Fatalf("unknown market returned deps=%#v market=%v cleanup=%v", got, market, cleanup != nil)
	}
	got, market, cleanup, err = s.DataFor(context.Background(), "", "data download")
	if err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Message(), "alpha_spot, beta_linear") {
		t.Fatalf("several-markets error = %v", err)
	}
	if got != nil || market != nil || cleanup != nil {
		t.Fatal("a request without a market label selected a market of a two-market runtime")
	}
	single := newTestDevServer(t.TempDir())
	t.Cleanup(func() { single.Stop(); single.Join() })
	single.Data.Symbols = catalog.NewCatalog()
	only := fakeVenue("alpha", banexg.MarketSpot)
	bindTestMarkets(single, only)
	if deps, sole, _, soleErr := single.DataFor(context.Background(), "", "test"); soleErr != nil || sole.Label != "alpha_spot" || deps.Exchange != only {
		t.Fatalf("a one-market runtime needs no label: %v", soleErr)
	}
}

// A two-market runtime lists both markets, renders each instrument with the label and data venue of its own
// market, and answers a request that needs one venue without naming a market with a client error.
func TestTwoMarketSymbolListAndSeveralMarketsError(t *testing.T) {
	s, _, _ := twoMarketServer(t)
	started := make(chan *DataToolsArgs, 1)
	s.maintenance = func(_ context.Context, _ *data.RuntimeDeps, args *DataToolsArgs, _ *cliui.StagedPrg) *errs.Error {
		started <- args
		return nil
	}
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.SymbolOps()...)
	op.Fiber(app, op.FiberOptions{Principal: base.OwnerPrincipal}, s.RunDataToolOp())
	app.Get("/need_one", func(c *fiber.Ctx) error {
		_, _, _, err := s.DataFor(c.Context(), c.Query("market"), "venue probe")
		if err != nil {
			return err
		}
		return c.SendStatus(fiber.StatusNoContent)
	})
	call := func(method, path, body string) (int, []byte) {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		res, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		return res.StatusCode, raw
	}

	var list struct {
		Total   int                `json:"total"`
		Items   []*base.SymbolView `json:"items"`
		Markets []struct {
			Label      string `json:"label"`
			DataVenue  string `json:"data_venue"`
			TradeVenue string `json:"trade_venue"`
			Type       string `json:"type"`
		} `json:"markets"`
	}
	status, raw := call(http.MethodGet, "/symbols", "")
	if status != 200 || json.Unmarshal(raw, &list) != nil {
		t.Fatalf("symbol list = %d %s", status, raw)
	}
	if len(list.Markets) != 2 || list.Markets[0].Label != "alpha_spot" || list.Markets[0].DataVenue != "alpha" || list.Markets[0].Type != banexg.MarketSpot ||
		list.Markets[1].Label != "beta_linear" || list.Markets[1].TradeVenue != "beta" || list.Markets[1].Type != banexg.MarketLinear {
		t.Fatalf("market list = %+v", list.Markets)
	}
	// the instrument of venue gamma belongs to no market: it is not listed
	if list.Total != 2 || len(list.Items) != 2 || list.Items[0].SID != 1 || list.Items[0].Market != "alpha_spot" || list.Items[0].Venue != "alpha" ||
		list.Items[1].SID != 2 || list.Items[1].Market != "beta_linear" || list.Items[1].Venue != "beta" || list.Items[1].Kind != orm.KindPerp {
		t.Fatalf("symbol views = %s", raw)
	}
	status, raw = call(http.MethodGet, "/symbols?market=beta_linear", "")
	list.Items = nil
	if status != 200 || json.Unmarshal(raw, &list) != nil || list.Total != 1 || len(list.Items) != 1 ||
		list.Items[0].Symbol != "ETH/USDT:USDT" || list.Items[0].Market != "beta_linear" {
		t.Fatalf("one-market symbol list = %d %s", status, raw)
	}
	if status, raw = call(http.MethodGet, "/symbols?market=gamma_spot", ""); status != 400 || !strings.Contains(string(raw), "gamma_spot") {
		t.Fatalf("unknown market = %d %s", status, raw)
	}

	// one venue is needed and no market is named: the typed several-markets error, as a client error
	status, raw = call(http.MethodGet, "/need_one", "")
	if status != 400 || !strings.Contains(string(raw), `"invalid_argument"`) || !strings.Contains(string(raw), "alpha_spot, beta_linear") {
		t.Fatalf("several-markets response = %d %s", status, raw)
	}
	if status, _ = call(http.MethodGet, "/need_one?market=alpha_spot", ""); status != fiber.StatusNoContent {
		t.Fatalf("named market = %d", status)
	}
	download := `{"action":"download","force":true,"pairs":["BTC/USDT"],"periods":["1m"],"startMs":1704067200000,"endMs":1704067320000}`
	status, raw = call(http.MethodPost, "/data_tools", download)
	if status != 400 || !strings.Contains(string(raw), "alpha_spot, beta_linear") {
		t.Fatalf("download without a market = %d %s", status, raw)
	}
	select {
	case args := <-started:
		t.Fatalf("a download without a market reached the worker: %+v", args)
	default:
	}
}

func TestDevServerMarketErrorsNameLabelsAndParameter(t *testing.T) {
	s, _, _ := twoMarketServer(t)
	_, err := s.Market("", "kline gaps")
	if err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("no label with two markets = %v", err)
	}
	for _, part := range []string{"kline gaps", "alpha_spot, beta_linear", "market parameter"} {
		if !strings.Contains(err.Message(), part) {
			t.Fatalf("error %q lacks %q", err.Message(), part)
		}
	}
	if market, err := s.Market("beta_linear", "kline gaps"); err != nil || market.Label != "beta_linear" {
		t.Fatalf("labelled market = %v, %v", market, err)
	}
}
