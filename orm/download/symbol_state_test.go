package download

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banexg"
)

func TestMapExSymbolsWithSymbolStateUsesOnlyGivenCatalog(t *testing.T) {
	other := catalog.NewCatalogForVenue("state-map")
	other.Cache(&orm.Instrument{ID: 1, Scope: "state-map", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})

	state := catalog.NewCatalogForVenue("state-map")
	state.Cache(&orm.Instrument{ID: 2, Scope: "state-map", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"})
	exchange := &ormtest.LocalReadExchange{
		InfoX:  &banexg.ExgInfo{ID: "state-map", MarketType: "spot"},
		Market: &banexg.Market{Symbol: "BTC/USDT", Type: "spot"},
	}
	got, mapErr := MapExSymbolsWithSymbolState(state, exchange, []string{"BTC/USDT"})
	if mapErr != nil {
		t.Fatalf("state-aware map returned error: %v", mapErr)
	}
	if got[2] == nil || got[1] != nil {
		t.Fatalf("state-aware map = %#v, want only runtime SID 2", got)
	}
}

func TestSymbolStateGetExSymbolCurRequiresIdentity(t *testing.T) {
	state := catalog.NewCatalog()
	state.Cache(&orm.Instrument{ID: 3, Scope: "legacy", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"})

	if got, err := state.Resolve("ETH/USDT"); err == nil || err.Code != core.ErrBadConfig || got != nil {
		t.Fatalf("identity-less lookup = %+v, err=%v, want ErrBadConfig", got, err)
	}
	var missing *catalog.Catalog
	if got, err := missing.Resolve("ETH/USDT"); err == nil || err.Code != core.ErrBadConfig || got != nil {
		t.Fatalf("nil state lookup = %+v, err=%v, want ErrBadConfig", got, err)
	}
	if err := EnsureCurSymbolsWithRuntimeConfig(context.Background(), nil, nil, []string{"ETH/USDT"}, &config.Config{}, "", &core.State{}); err == nil || err.Code != core.ErrRunTime {
		t.Fatalf("nil state ensure error = %v, want ErrRunTime", err)
	}

	bound := catalog.NewCatalogForVenue("legacy")
	bound.Cache(&orm.Instrument{ID: 3, Scope: "legacy", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"})
	if got, err := bound.Resolve("ETH/USDT"); err != nil || got == nil || got.ID != 3 {
		t.Fatalf("identity-bound lookup = %+v, err=%v", got, err)
	}
}
