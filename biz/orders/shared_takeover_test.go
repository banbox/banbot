package orders

import (
	"context"
	"testing"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/dnum"
)

func TestSharedPendingDefinitionsPreserveUnprojectedAccountLots(t *testing.T) {
	ctx := context.Background()
	account := ledger.AccountKey{VenueSessionIdentity: "takeover-book", Account: "default", SettlementDomain: "USD"}
	store, err := testkit.NewMemoryStore(account)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	instrument := ledger.Instrument{ID: "BTC", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USD", QuantityStep: dnum.RequireFromString("0.1"), ContractSize: dnum.NewFromInt(1), PriceTick: dnum.RequireFromString("0.01"), MoneyScale: 8}
	definition := ledger.PendingDefinition{Instrument: instrument, Order: ledger.PendingOrder{Strategy: "ts", Lot: "external/fresh", Desired: 3,
		Entry: ledger.EligibleIntent{ID: "adopted-entry", Account: account, Strategy: "ts", Lot: "external/fresh", Instrument: "BTC", Side: ledger.Buy, Kind: ledger.EntryIntent, QuantitySteps: 3, FilledSteps: 3, State: ledger.Filled}}}
	checkpoint, err := exacct.PendingBookCheckpoint([]ledger.PendingDefinition{definition})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveStrategyCheckpoint(ctx, checkpoint.Strategy, checkpoint.Name, checkpoint.Payload); err != nil {
		t.Fatal(err)
	}
	state := sharedTSCheckpoint{records: store, ctx: ctx, Orders: map[string]*sharedTSOrder{}}
	manager := &SharedOrderMgr{config: &biz.SharedOrderBridgeConfig{Instruments: map[string]ledger.Instrument{"BTC": instrument}}}
	definitions, err := manager.pendingDefinitions(&state)
	if err != nil || len(definitions) != 1 || definitions[0].Order.Desired != 3 {
		t.Fatal("missing facade discarded an authoritative account lot", definitions, err)
	}
	// Coordination updates must survive the subsequent checkpoint collection;
	// rereading the stored book here would restore the obsolete holding target.
	key := sharedPendingKey{"ts", "external/fresh"}
	updated := state.carriedPending[key]
	updated.Order.Desired = 0
	state.carriedPending[key] = updated
	definitions, err = manager.pendingDefinitions(&state)
	if err != nil || len(definitions) != 1 || definitions[0].Order.Desired != 0 {
		t.Fatal("checkpoint collection reverted coordinated account state", definitions, err)
	}
	// Once projected, facade mutations supersede the carried version exactly once.
	state.Orders["ts/1"] = &sharedTSOrder{ID: 1, Symbol: "BTC", PendingOrder: definition.Order}
	definitions, err = manager.pendingDefinitions(&state)
	if err != nil || len(definitions) != 1 || definitions[0].Order.Desired != 3 || len(state.carriedPending) != 0 {
		t.Fatal("projected account lot duplicated or lost facade state", definitions, err)
	}
	definition.Order.Desired = 0
	checkpoint, err = exacct.PendingBookCheckpoint([]ledger.PendingDefinition{definition})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SaveStrategyCheckpoint(ctx, checkpoint.Strategy, checkpoint.Name, checkpoint.Payload); err != nil {
		t.Fatal(err)
	}
	state = sharedTSCheckpoint{records: store, ctx: ctx, Orders: map[string]*sharedTSOrder{}}
	definitions, err = manager.pendingDefinitions(&state)
	if err != nil || len(definitions) != 0 {
		t.Fatal("settled history was reintroduced as an active zero target", definitions, err)
	}
}
