package venue

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


func TestAutoTakeoverExternalPreservesEconomicsAndFreshLots(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		t.Run(backend, func(t *testing.T) {
			ctx := context.Background()
			s, _, _, _ := testStore(t)
			attributionPolicy(t, s)
			for _, side := range []ledger.OrderSide{ledger.Buy, ledger.Sell} {
				// Independent descriptors keep the two opening directions separate.
				instrument := ledgerInstrument()
				instrument.ID += string(side)
				event := store.ExternalPositionEvent{ID: "external/" + string(side), Kind: ledger.ExternalCashChange, Instrument: instrument, Side: side, Steps: 3, Price: intentPrice("100"), Fee: intentPrice("0.2"), AtMS: 10}
				if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
					t.Fatal(err)
				}
				fundingAmount := instrument.Notional(3, event.Price).Mul(intentPrice("0.01")).Neg()
				if side == ledger.Sell {
					fundingAmount = fundingAmount.Neg()
				}
				if _, err := s.ApplyFunding(ctx, store.FundingSettlement{ID: "funding/" + string(side), Instrument: instrument, Mark: event.Price, Rate: intentPrice("0.01"), AccountAmount: fundingAmount, AtMS: 11}); err != nil {
					t.Fatal(err)
				}
				before, _ := s.Snapshot(ctx)
				adopted, err := s.AutoTakeoverExternal(ctx, "a", 11)
				if err != nil || len(adopted) != 1 {
					t.Fatal(adopted, err)
				}
				after, _ := s.Snapshot(ctx)
				if !reflect.DeepEqual(before.ActualPositions, after.ActualPositions) || !before.AccountSettledCash.Equal(after.AccountSettledCash) || !after.RiskFrozen {
					t.Fatal("adoption changed real economics or unfroze admission", before, after)
				}
				lot, err := s.Lot(ctx, "a", adopted[0].Attribution.Lot)
				if err != nil || !lot.Fees.Equal(event.Fee) || !lot.Funding.Equal(fundingAmount) || !lot.CostBasis.Equal(instrument.Notional(3, event.Price)) {
					t.Fatal("adopted economics missing", lot, err)
				}
				book, err := s.LoadPendingBook(ctx)
				if err != nil || len(book) != len(after.Lots) {
					t.Fatal("adoption lacks account-owned pending state", book, err)
				}
				for _, definition := range book {
					if definition.Order.Entry.State != ledger.Filled || definition.Order.Entry.FilledSteps != 3 || definition.Order.Desired == 0 {
						t.Fatal("adoption could resubmit an entry", definition)
					}
				}
				if again, err := s.AutoTakeoverExternal(ctx, "a", 12); err != nil || len(again) != 0 {
					t.Fatal("retry created another lot", again, err)
				}
				event.ID += "/more"
				event.AtMS = 13
				if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
					t.Fatal(err)
				}
				more, err := s.AutoTakeoverExternal(ctx, "a", 14)
				if err != nil || len(more) != 1 || more[0].Attribution.Lot == adopted[0].Attribution.Lot {
					t.Fatal("another external source reused an existing lot", more, err)
				}
			}
		})
	}
}


func TestAutoTakeoverExternalQuarantinesAmbiguousAndActiveBooks(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore", "MemoryHistory"} {
		for _, scenario := range []string{"external-reduction", "liquidation", "active-order", "owned-reduction", "missing-source"} {
			t.Run(backend+"/"+scenario, func(t *testing.T) {
				ctx := context.Background()
				s, _, h, _ := testStore(t)
				attributionPolicy(t, s)
				instrument := ledgerInstrument()
				if scenario == "active-order" || scenario == "owned-reduction" {
					order := planOrder(t, s, "strategy-entry", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 5})
					if scenario == "owned-reduction" {
						a := &fakeExecutionAdapter{}
						e := executorFor(s, h, a)
						if err := e.Send(order.ID, 11); err != nil {
							t.Fatal(err)
						}
						if err := e.ApplyTrade(ledger.FillReport{EventID: "owned", OrderID: order.ID, Steps: 5, Price: intentPrice("100"), AtMS: 12}); err != nil {
							t.Fatal(err)
						}
					}
				}
				event := store.ExternalPositionEvent{ID: "external", Kind: ledger.ExternalCashChange, Instrument: instrument, Side: ledger.Buy, Steps: 3, Price: intentPrice("100"), AtMS: 13}
				if scenario == "liquidation" {
					event.Kind = ledger.Liquidation
				}
				if scenario == "owned-reduction" {
					event.Side = ledger.Sell
				}
				if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
					t.Fatal(err)
				}
				if scenario == "external-reduction" {
					event.ID, event.Side, event.Steps, event.AtMS = "reduction", ledger.Sell, 1, 14
					if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
						t.Fatal(err)
					}
				}
				if scenario == "missing-source" {
					if err := s.Commit(ctx, func(tx *store.StoreTxn) error {
						return recordOnlyTakeoverTestEvent(s, tx)
					}); err != nil {
						t.Fatal(err)
					}
				}
				before, _ := s.Snapshot(ctx)
				if records, err := s.AutoTakeoverExternal(ctx, "a", 15); err != nil || len(records) != 0 {
					t.Fatal("ambiguous external activity adopted", records, err)
				}
				after, _ := s.Snapshot(ctx)
				if !reflect.DeepEqual(before, after) {
					t.Fatal("quarantined book changed", before, after)
				}
			})
		}
	}
}


func recordOnlyTakeoverTestEvent(s *store.Store, tx *store.StoreTxn) error {
	// A raw external descriptor without its source trades is not sufficient.
	body, err := tx.Repo.ExternalPosition("BTC")
	if err != nil {
		return err
	}
	var lot ledger.VirtualLot
	if err := json.Unmarshal([]byte(body), &lot); err != nil {
		return err
	}
	lot.CostBasis = lot.CostBasis.Add(intentPrice("1"))
	updated, _ := ledger.Payload(lot)
	return tx.Repo.PutExternalPosition("BTC", lot.SignedSteps, updated)
}


func TestAutoTakeoverExternalRollbackAndRestart(t *testing.T) {
	ctx := context.Background()
	s, _, _, path := testStore(t)
	attributionPolicy(t, s)
	event := store.ExternalPositionEvent{ID: "external", Kind: ledger.ExternalCashChange, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 2, Price: intentPrice("100"), Fee: intentPrice("0.2"), AtMS: 10}
	if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
		t.Fatal(err)
	}
	before, _ := s.Snapshot(ctx)
	if _, err := s.AutoTakeoverExternal(ctx, "undeclared", 11); err == nil {
		t.Fatal("undeclared takeover owner admitted")
	}
	after, _ := s.Snapshot(ctx)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("failed takeover partially committed")
	}
	records, err := s.AutoTakeoverExternal(ctx, "a", 11)
	if err != nil || len(records) != 1 {
		t.Fatal(records, err)
	}
	key := s.Account()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	restored, err := store.OpenStore(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if again, err := restored.AutoTakeoverExternal(ctx, "a", 12); err != nil || len(again) != 0 {
		t.Fatal("restart replay created another lot", again, err)
	}
	persisted, err := restored.AutoTakeoverRecords(ctx)
	if err != nil || !reflect.DeepEqual(records, persisted) {
		t.Fatal("adoption projection evidence lost on restart", persisted, err)
	}
}


type takeoverSnapshotAdapter struct {
	*fakeExecutionAdapter
	snapshot ledger.VenueSnapshot
}


func (a *takeoverSnapshotAdapter) Snapshot(context.Context) (ledger.VenueSnapshot, error) {
	return a.snapshot, nil
}


func TestAutoTakeoverAccountRequiresAuthoritativeReconciliation(t *testing.T) {
	for _, scenario := range []string{"normal", "unknown-order", "cash-mismatch", "position-mismatch", "unexplained-position"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := context.Background()
			s, _, h, _ := testStore(t)
			attributionPolicy(t, s)
			a := &takeoverSnapshotAdapter{fakeExecutionAdapter: &fakeExecutionAdapter{}, snapshot: ledger.VenueSnapshot{Cash: "0", Positions: map[string]int64{"BTC": 3}}}
			service := &account.SharedAccount{Ctx: ctx, AccountStore: s, Owner: h, Executor: &account.OwnerExecutor{Store: s, Handle: h, Token: h.Token(), Adapter: a}, Opts: account.SharedExecutionOptions{Adapter: a, TakeoverStrategy: "a", AuthoritativeSnapshot: true}, Ready: true}
			borrow := service.Borrow()
			defer borrow.Release()
			event := store.ExternalPositionEvent{ID: "external", Kind: ledger.ExternalCashChange, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 3, Price: intentPrice("100"), AtMS: 10}
			if scenario == "normal" {
				if applied, err := borrow.ApplyExternalPosition(event); err != nil || !applied {
					t.Fatal(applied, err)
				}
				before, _ := s.Snapshot(ctx)
				if !before.RiskFrozen || service.Ready || len(before.Lots) != 1 {
					t.Fatal("automatic adoption implicitly published ready", before)
				}
			} else {
				if _, err := s.ApplyExternalPosition(ctx, event); err != nil {
					t.Fatal(err)
				}
			}
			switch scenario {
			case "unknown-order":
				a.snapshot.OpenOrders = []ledger.QueryResult{{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "unknown"}}}
			case "cash-mismatch":
				a.snapshot.Cash = "1"
			case "position-mismatch":
				a.snapshot.Positions["BTC"] = 4
			case "unexplained-position":
				a.snapshot.Positions["untracked"] = 1
			}
			err := borrow.Reconcile("authoritative", 11)
			after, readErr := s.Snapshot(ctx)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if scenario == "normal" {
				if err != nil || !service.Ready || after.RiskFrozen || len(after.Lots) != 1 {
					t.Fatal("authoritative consistent account not admitted", after, err)
				}
			} else if err == nil || service.Ready || !after.RiskFrozen || len(after.Lots) != 0 {
				t.Fatal("unproven venue state automatically adopted or admitted", after, err)
			}
		})
	}
}
