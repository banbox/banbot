package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

const autoTakeoverStrategy ledger.StrategyID = "execution-takeover"

// AutoTakeoverRecord preserves adoption provenance for strategy projections.
// Position contains the actual transferred economics, not an inferred snapshot.
type AutoTakeoverRecord struct {
	Attribution   ExternalAttribution
	Position      ledger.VirtualLot
	SourceEventID string
}

func (s *Store) AutoTakeoverRecords(ctx context.Context) ([]AutoTakeoverRecord, error) {
	body, err := s.StrategyCheckpoint(ctx, autoTakeoverStrategy, "records-v1")
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var records []AutoTakeoverRecord
	if err := json.Unmarshal(body, &records); err != nil {
		return nil, err
	}
	return records, nil
}

// takeoverSource proves a complete opening/addition book from immutable trades.
// Opposing manual fills and liquidations require explicit human attribution;
// neither a venue position snapshot nor matching net quantity supplies basis.
func (s *Store) takeoverSource(ctx context.Context, external ledger.VirtualLot) (string, bool, error) {
	var cursor int64
	var source string
	var steps int64
	cost, fees := dnum.Zero, dnum.Zero
	blocked := false
	owned := make(map[[2]string]int64)
	for {
		page, err := s.EventsAfter(ctx, cursor, 512)
		if err != nil {
			return "", false, err
		}
		if len(page) == 0 {
			break
		}
		for _, event := range page {
			if event.Kind == "ExternalAttribution" || event.Kind == ExternalReductionKind {
				// both events start a new external book for the instrument
				var attribution struct{ Instrument ledger.Instrument }
				if err := json.Unmarshal(event.Payload, &attribution); err != nil {
					return "", false, err
				}
				if attribution.Instrument.ID == external.Instrument.ID {
					source, steps, cost, fees, blocked = "", 0, dnum.Zero, dnum.Zero, false
				}
			}
			if event.Kind == string(ledger.ExternalCashChange) || event.Kind == string(ledger.Liquidation) {
				var trade ExternalPositionEvent
				if err := json.Unmarshal(event.Payload, &trade); err != nil {
					return "", false, err
				}
				if trade.Instrument.ID == external.Instrument.ID && trade.Steps > 0 {
					if !SameAccountInstrument(trade.Instrument, external.Instrument) || trade.Kind != ledger.ExternalCashChange || trade.Side == ledger.Buy != (external.SignedSteps > 0) {
						blocked = true
					}
					for _, quantity := range owned {
						if quantity != 0 && quantity > 0 != (external.SignedSteps > 0) {
							blocked = true
						}
					}
					if trade.Side == ledger.Buy {
						steps += trade.Steps
					} else {
						steps -= trade.Steps
					}
					cost = cost.Add(trade.Instrument.Notional(trade.Steps, trade.Price))
					fees = fees.Add(trade.Fee)
					source = trade.ID
				}
			}
			for _, entry := range event.Ledger {
				if entry.Strategy == "" || entry.QuantityDelta == 0 {
					continue
				}
				instrument, err := FundingActivityInstrument(ctx, s, event)
				if err != nil {
					// An older untyped quantity source cannot prove ownership history.
					return "", false, nil
				}
				if instrument.ID == external.Instrument.ID {
					owned[[2]string{string(entry.Strategy), string(entry.Lot)}] += entry.QuantityDelta
				}
			}
		}
		cursor = page[len(page)-1].Checkpoint
	}
	return source, !blocked && source != "" && steps == external.SignedSteps && cost.Equal(external.CostBasis) && fees.Equal(external.Fees) && external.RealizedPnL.IsZero(), nil
}

// AutoTakeoverExternal only changes ownership of fully evidenced quarantined
// books. The caller still needs a separate authoritative reconciliation before
// sending; no snapshot-only inventory or unknown live order is adopted here.
func (s *Store) AutoTakeoverExternal(ctx context.Context, strategy ledger.StrategyID, now int64) ([]AutoTakeoverRecord, error) {
	if strategy == "" {
		return nil, nil
	}
	if !ledger.CanonicalID(string(strategy)) || now < 0 {
		return nil, errors.New("execution: invalid automatic takeover owner or time")
	}
	var adopted []AutoTakeoverRecord
	err := s.Atomically(ctx, func(ctx context.Context) error {
		snapshot, err := s.Snapshot(ctx)
		if err != nil {
			return err
		}
		if len(snapshot.Orders) > 0 {
			return nil // Active or uncertain orders need a separate ownership decision.
		}
		records, err := s.AutoTakeoverRecords(ctx)
		if err != nil {
			return err
		}
		book, err := s.LoadPendingBook(ctx)
		if err != nil {
			return err
		}
		sort.Slice(snapshot.ExternalPositions, func(i, j int) bool {
			return snapshot.ExternalPositions[i].Instrument.ID < snapshot.ExternalPositions[j].Instrument.ID
		})
		for _, external := range snapshot.ExternalPositions {
			if external.SignedSteps == 0 || external.Instrument.IsOption() {
				continue
			}
			source, proven, err := s.takeoverSource(ctx, external)
			if err != nil {
				return err
			}
			if !proven {
				continue
			}
			identity, _ := json.Marshal([]string{string(strategy), external.Instrument.ID, source})
			hash := fmt.Sprintf("%x", sha256.Sum256(identity))
			request := ExternalAttribution{ID: "auto-takeover/" + hash, Strategy: strategy, Lot: ledger.VirtualLotID("external/" + hash), Instrument: external.Instrument, ExpectedSignedSteps: external.SignedSteps, AtMS: now}
			applied, err := s.AttributeExternal(ctx, request)
			if err != nil {
				return err
			}
			if !applied {
				return errors.New("execution: automatic takeover source was already consumed")
			}
			side := ledger.Buy
			if external.SignedSteps < 0 {
				side = ledger.Sell
			}
			quantity := ledger.AbsSteps(external.SignedSteps)
			entry := ledger.EligibleIntent{ID: ledger.VirtualIntentID("external-entry/" + hash), Account: s.Account(), Strategy: strategy, Lot: request.Lot, Instrument: external.Instrument.ID, Kind: ledger.EntryIntent, Side: side, QuantitySteps: quantity, FilledSteps: quantity, State: ledger.Filled}
			book = append(book, ledger.PendingDefinition{Order: ledger.PendingOrder{Strategy: strategy, Lot: request.Lot, Entry: entry, Desired: external.SignedSteps}, Instrument: external.Instrument})
			record := AutoTakeoverRecord{Attribution: request, Position: external, SourceEventID: source}
			records, adopted = append(records, record), append(adopted, record)
		}
		if len(adopted) == 0 {
			return nil
		}
		checkpoint, err := PendingBookCheckpoint(book)
		if err != nil {
			return err
		}
		if err := s.SaveAcceptedCheckpoint(ctx, checkpoint); err != nil {
			return err
		}
		body, err := json.Marshal(records)
		if err != nil {
			return err
		}
		return s.SaveStrategyCheckpoint(ctx, autoTakeoverStrategy, "records-v1", body)
	})
	if err != nil {
		return nil, err
	}
	return adopted, nil
}
