package live

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/data"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type chainExchange struct {
	banexg.BanExchange
	main  string
	calls int
}

func (c *chainExchange) FetchContracts(string, map[string]interface{}) ([]*banexg.Market, *errs.Error) {
	return nil, nil
}

func (c *chainExchange) FetchMainContract(string, map[string]interface{}) (*banexg.Market, *errs.Error) {
	c.calls++
	return &banexg.Market{Symbol: c.main}, nil
}

// The venue roll rule is synced from the data venue's main contract; the other rules never ask the venue.
func TestSyncRollTableDispatchesVenueRule(t *testing.T) {
	cont := &orm.Instrument{ID: 10, Scope: "test", Kind: orm.KindFuture, Product: "ag", Symbol: "ag888", Base: "ag", Quote: "CNY", Combined: true}
	base := exgvenue.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: "chain", MarketType: banexg.MarketLinear}})
	venueRule := orm.RollRule{Kind: orm.RollKindVenue}

	// a data venue without a contract chain is an error, not a silent skip
	plain := &data.RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: base}
	if _, err := syncRollTable(context.Background(), plain, &storage.Queries{}, cont, venueRule); err == nil || !strings.Contains(err.Message(), "roll rule venue") {
		t.Fatalf("a venue without a contract chain: err=%v", err)
	}

	// with the capability the venue sync is reached (the empty Queries has no catalog: rollCheck rejects it there),
	// not the local derivation that refuses kind venue with "is synced with SyncRollTableFromVenue"
	deps := &data.RuntimeDeps{
		Env:      &rtenv.Env{},
		Exchange: &chainExchange{BanExchange: base, main: "ag2404"}}
	_, err := syncRollTable(context.Background(), deps, &storage.Queries{}, cont, venueRule)
	if err == nil || !strings.Contains(err.Message(), "a catalog is required") {
		t.Fatalf("the venue sync was not reached: err=%v", err)
	}
	if _, err = syncRollTable(context.Background(), deps, &storage.Queries{}, cont, orm.RollRule{}); err == nil || strings.Contains(err.Message(), "SyncRollTableFromVenue") {
		t.Fatalf("a local rule must use the local derivation: err=%v", err)
	}
}
