package live

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/web/live/portfolio"
)

// A position's catalog facts come from its symbol; a symbol the catalog does not know is left out.
func TestInstrumentFactsByPosition(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Symbols = ormCatalog.NewCatalogForVenue("facts-test")
	deps.Symbols.Cache(&orm.Instrument{ID: 7, Scope: deps.Symbols.Venue(), Kind: orm.KindSpot, Asset: "crypto",
		Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"})
	h := newAPIHandlers(deps)
	payload := &portfolio.AccountSnapshotPayload{}
	payload.Positions = []ledger.PositionView{
		{Instrument: "i-eth", Symbol: "ETH/USDT"},
		{Instrument: "i-unknown", Symbol: "NOPE/USDT"},
		{Instrument: "i-bare"},
	}
	facts := h.InstrumentFacts(payload)
	if len(facts) != 1 || facts["i-eth"] == nil || facts["i-eth"].Kind != orm.KindSpot || facts["i-eth"].Asset != "crypto" ||
		facts["i-eth"].Symbol != "ETH/USDT" {
		t.Fatalf("facts = %+v", facts)
	}
	payload.Positions = payload.Positions[1:]
	if facts := h.InstrumentFacts(payload); facts != nil {
		t.Fatalf("no known symbol must give no facts: %+v", facts)
	}
}
