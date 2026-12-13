package trader

import (
	"errors"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"

	"github.com/banbox/banbot/biz"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func routeVenue(id string) banexg.BanExchange {
	return exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id}})
}

// One runtime with three markets: the account's own (broker a), one traded by another account on another broker
// (data venue feed != broker brk) and one without a broker. An order is routed by its instrument's market: the
// account's own instrument passes, the others are refused with the typed not-supported error when the order is
// placed. Nothing is sent, and the account is not frozen: its own instrument keeps trading.
func TestHubOrderRoutesByInstrumentMarket(t *testing.T) {
	port := &staleOwnerPort{}
	m, _ := resumeMgr(t, port)
	markets := &exgmarket.Markets{}
	markets.AddMarket(&exgmarket.MarketCtx{Label: "crypto", Accounts: []string{"perp"}}, routeVenue("a"), routeVenue("a"))
	markets.AddMarket(&exgmarket.MarketCtx{Label: "us_stock"}, routeVenue("feed"), routeVenue("brk"))
	markets.AddMarket(&exgmarket.MarketCtx{Label: "cn_index"}, routeVenue("idx"), nil)
	catalog := ormCatalog.NewCatalog()
	catalog.BindMarkets(markets)
	m.Deps.Symbols, m.Deps.Markets = catalog, markets
	m.Config.Account = ledger.AccountKey{VenueSessionIdentity: "a/dry_run", Account: "perp", SettlementDomain: "USDT"}
	m.Config.Bridge.Strategies = map[string]biz.SharedStrategyBinding{"s": {}}
	own := &orm.Instrument{Symbol: "BTC", Scope: "a"}
	foreign := &orm.Instrument{Symbol: "AAPL", Scope: "brk"}
	dataOnly := &orm.Instrument{Symbol: "000300", Scope: "idx"}

	if market := catalog.MarketOf(foreign); market == nil || market.Label != "us_stock" || market.DataVenueID() != "feed" || market.TradeVenueID() != "brk" {
		t.Fatalf("instrument market = %+v", market)
	}
	if err := m.RouteLocked(own); err != nil {
		t.Fatalf("the account's own instrument was refused: %v", err)
	}
	for symbol, tc := range map[string]struct {
		ins  *orm.Instrument
		want string
	}{"AAPL": {foreign, "us_stock"}, "000300": {dataOnly, "cn_index"}} {
		order, err := m.EnterOrder(tc.ins, "1m", &strat.EnterReq{StratName: "s", Tag: "t"})
		if order != nil || err == nil || err.Code != errs.CodeNotSupport || !strings.Contains(err.Message(), tc.want) {
			t.Fatalf("%s: order=%v err=%v, want the typed not-supported refusal naming %s", symbol, order, err, tc.want)
		}
	}
	// an instrument the account's ledger refused when it registered its units
	m.Config.Refused = map[string]error{"BTC-OPT": &ledger.UnsupportedError{Feature: "live option execution", Instrument: "BTC-OPT"}}
	_, err := m.EnterOrder(&orm.Instrument{Symbol: "BTC-OPT", Scope: "a"}, "1m", &strat.EnterReq{StratName: "s", Tag: "t"})
	var unsupported *ledger.UnsupportedError
	if err == nil || err.Code != errs.CodeNotSupport || !errors.As(err, &unsupported) || unsupported.Instrument != "BTC-OPT" {
		t.Fatalf("ledger refusal = %v", err)
	}
	if port.sends != 0 || m.LastError() != nil || len(m.Journal.Commands) != 0 {
		t.Fatalf("a refused order reached the owner or froze the account: sends=%d lastError=%v commands=%d", port.sends, m.LastError(), len(m.Journal.Commands))
	}
	if err := m.RouteLocked(own); err != nil {
		t.Fatalf("the account stopped trading its own instrument after a refusal: %v", err)
	}
}
