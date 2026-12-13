package base

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"testing"

	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/op"

	"github.com/banbox/banbot/data"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
)

// twoMarketCatalog binds two fake venues: a spot market on venue "alpha" and a perpetual market on venue "beta".
// BTC/USDT:USDT of venue "gamma" belongs to neither.
func twoMarketCatalog(t *testing.T) (*ormCatalog.Catalog, *exgmarket.Markets) {
	t.Helper()
	catalog := ormCatalog.NewCatalog()
	if err := catalog.SetInstruments([]*orm.Instrument{
		{ID: 1, Scope: "alpha", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		{ID: 2, Scope: "beta", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Symbol: "ETH/USDT:USDT", Base: "ETH", Quote: "USDT", Settle: "USDT"},
		{ID: 3, Scope: "gamma", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Symbol: "BTC/USDT:USDT", Base: "BTC", Quote: "USDT", Settle: "USDT"},
	}); err != nil {
		t.Fatal(err)
	}
	markets := exgmarket.MarketsOf(
		exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "alpha", MarketType: banexg.MarketSpot}}),
		exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "beta", MarketType: banexg.MarketLinear}}),
	)
	catalog.BindMarkets(markets)
	return catalog, markets
}

func TestSymbolViewCarriesInstrumentIdentityAndMarketLabel(t *testing.T) {
	catalog, _ := twoMarketCatalog(t)
	raw, err := json.Marshal(NewSymbolView(catalog, catalog.BySID(2)))
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"sid": float64(2), "symbol": "ETH/USDT:USDT", "scope": "beta", "asset": banexg.AssetCrypto,
		"kind": orm.KindPerp, "market": "beta_linear", "venue": "beta", "combined": false, "list_ms": float64(0),
		"delist_ms": float64(0), "agg_rules": ""}
	if len(got) != len(want) {
		t.Fatalf("symbol view = %s", raw)
	}
	for key, value := range want {
		if got[key] != value {
			t.Fatalf("symbol view %s = %#v, want %#v (%s)", key, got[key], value, raw)
		}
	}
	// an instrument outside every market keeps its identity and has no market label
	outside := NewSymbolView(catalog, catalog.BySID(3))
	if outside.Market != "" || outside.Scope != "gamma" || outside.Venue != "gamma" || outside.SID != 3 {
		t.Fatalf("outside view = %+v", outside)
	}
	if NewSymbolView(catalog, nil) != nil || SymbolViewMap(catalog, nil) != nil {
		t.Fatal("nil must stay nil")
	}
}

func TestResolveInstrumentBySidMarketLabelOrSymbol(t *testing.T) {
	catalog, _ := twoMarketCatalog(t)
	for _, item := range []struct {
		ref  InstrumentRef
		sid  int32
		code int
	}{
		{ref: InstrumentRef{SID: 3}, sid: 3},
		{ref: InstrumentRef{SID: 2, Market: "alpha_spot", Symbol: "ignored"}, sid: 2},
		{ref: InstrumentRef{Symbol: "ETH/USDT:USDT"}, sid: 2},
		{ref: InstrumentRef{Symbol: "BTC/USDT"}, sid: 1},
		{ref: InstrumentRef{Market: "beta_linear", Symbol: "ETH/USDT:USDT"}, sid: 2},
		{ref: InstrumentRef{Market: "beta_linear", Symbol: catalog.BySID(2).ToShort()}, sid: 2},
		{ref: InstrumentRef{Symbol: catalog.BySID(2).ToShort()}, sid: 2},
		// the symbol exists, but not in the named market
		{ref: InstrumentRef{Market: "alpha_spot", Symbol: "ETH/USDT:USDT"}, code: -1},
		// listed by no market of the runtime
		{ref: InstrumentRef{Symbol: "BTC/USDT:USDT"}, code: -1},
		{ref: InstrumentRef{Market: "linear", Symbol: "ETH/USDT:USDT"}, code: errs.CodeParamInvalid},
		{ref: InstrumentRef{}, code: errs.CodeParamRequired},
		{ref: InstrumentRef{SID: 99}, code: -1},
	} {
		ins, err := ResolveInstrument(catalog, item.ref)
		if item.sid > 0 {
			if err != nil || ins == nil || ins.ID != item.sid {
				t.Fatalf("%+v = %+v, %v; want sid %d", item.ref, ins, err, item.sid)
			}
			continue
		}
		if err == nil || ins != nil || (item.code > 0 && err.Code != item.code) {
			t.Fatalf("%+v = %+v, %v; want error %d", item.ref, ins, err, item.code)
		}
	}
}

func TestSymbolsRouteListsEveryMarketByLabel(t *testing.T) {
	catalog, markets := twoMarketCatalog(t)
	deps := runtimeKlineDeps(t, 1)
	deps.Symbols, deps.Exchange, deps.Markets = catalog, nil, markets
	app := fiber.New()
	RegApiKline(app.Group("/api/kline"), deps, op.FiberOptions{})
	list := func(path string, status int) []map[string]any {
		t.Helper()
		res, err := app.Test(httptest.NewRequest("GET", path, nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, _ := io.ReadAll(res.Body)
		if res.StatusCode != status {
			t.Fatalf("GET %s: HTTP %d: %s", path, res.StatusCode, body)
		}
		var got struct {
			Data []map[string]any `json:"data"`
		}
		if status == 200 {
			if err := json.Unmarshal(body, &got); err != nil {
				t.Fatal(err)
			}
		}
		return got.Data
	}
	all := list("/api/kline/symbols", 200)
	if len(all) != 2 || all[0]["sid"] != float64(1) || all[0]["market"] != "alpha_spot" || all[0]["venue"] != "alpha" ||
		all[0]["kind"] != orm.KindSpot || all[0]["scope"] != "alpha" || all[0]["symbol"] != "BTC/USDT" ||
		all[1]["sid"] != float64(2) || all[1]["market"] != "beta_linear" || all[1]["venue"] != "beta" {
		t.Fatalf("symbols = %v", all)
	}
	for _, item := range all {
		if _, old := item["exchange"]; old {
			t.Fatalf("legacy exchange field served: %v", item)
		}
	}
	if one := list("/api/kline/symbols?market=beta_linear", 200); len(one) != 1 || one[0]["sid"] != float64(2) {
		t.Fatalf("beta symbols = %v", one)
	}
	list("/api/kline/symbols?market=linear", 400)
}

// The data venue of a K-line request is the venue of the instrument's own market.
func TestKlineHandlersUseTheVenueOfTheInstrumentMarket(t *testing.T) {
	catalog, markets := twoMarketCatalog(t)
	deps := runtimeKlineDeps(t, 1)
	deps.Symbols, deps.Exchange, deps.Markets = catalog, nil, markets
	h := klineHandlers{deps: &deps}
	if err := h.validate(); err != nil {
		t.Fatal(err)
	}
	for sid, venue := range map[int32]string{1: "alpha", 2: "beta"} {
		exchange, err := h.exchange(catalog.BySID(sid))
		if err != nil || exgvenue.VenueID(exchange) != venue {
			t.Fatalf("sid %d venue = %v, %v; want %s", sid, exchange, err, venue)
		}
	}
	if exchange, err := h.exchange(catalog.BySID(3)); err == nil || exchange != nil {
		t.Fatalf("instrument outside the markets got venue %v", exchange)
	}
	noMarkets := data.RuntimeDeps{
		Env:     &rtenv.Env{Core: deps.Core, Clock: deps.Clock, Symbols: ormCatalog.NewCatalog(), Storage: deps.Storage, Config: deps.Config},
		Catalog: deps.Catalog}
	if err := (klineHandlers{deps: &noMarkets}).validate(); err == nil {
		t.Fatal("handlers without a venue or market were accepted")
	}
}
