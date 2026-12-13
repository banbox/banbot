package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)


// ExternalAttribution explicitly assigns the complete quarantined instrument
// book, including its historical economics, to one previously unused lot.
type ExternalAttribution struct {
	ID                  string
	Strategy            ledger.StrategyID
	Lot                 ledger.VirtualLotID
	Instrument          ledger.Instrument
	ExpectedSignedSteps int64
	AtMS                int64
}


// AttributeExternal changes attribution only. A separate authoritative
// reconciliation is still required before account risk can be unfrozen.
func (s *Store) AttributeExternal(ctx context.Context, request ExternalAttribution) (bool, error) {
	if err := request.Instrument.Validate(); err != nil {
		return false, err
	}
	if !ledger.CanonicalID(request.ID) || !ledger.CanonicalID(string(request.Strategy)) || !ledger.CanonicalID(string(request.Lot)) || request.ExpectedSignedSteps == 0 || request.ExpectedSignedSteps == math.MinInt64 || request.AtMS < 0 {
		return false, errors.New("execution: invalid external attribution")
	}
	body, err := ledger.Payload(request)
	if err != nil {
		return false, err
	}
	applied := false
	err = s.Atomically(ctx, func(ctx context.Context) error {
		return s.Commit(ctx, func(tx *StoreTxn) error {
			fresh, err := s.RecordEvent(tx, request.ID, "ExternalAttribution", body)
			if err != nil || !fresh {
				return err
			}
			policy, err := s.AccountPolicy(ctx)
			if err != nil {
				return err
			}
			if !policy.StrategyGrossLimits[request.Strategy].IsPositive() || policy.Currency != s.Key.SettlementDomain {
				return errors.New("execution: external attribution requires registered strategy risk policy")
			}
			if err := s.rejectSettledOption(tx, request.Instrument); err != nil {
				return err
			}
			_, err = tx.Repo.Lot(request.Strategy, request.Lot)
			if err == nil {
				return errors.New("execution: external attribution destination lot already exists")
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			snapshot, err := s.Snapshot(ctx)
			if err != nil {
				return err
			}
			for _, order := range snapshot.Orders {
				if order.Intent.Instrument.ID == request.Instrument.ID || order.State == ledger.OrderUnknown || order.State == ledger.OrderSending || order.State == ledger.OrderCancelPending {
					return errors.New("execution: active or uncertain order blocks external attribution")
				}
			}
			externalBody, err := tx.Repo.ExternalPosition(request.Instrument.ID)
			if err != nil {
				return err
			}
			var external ledger.VirtualLot
			if err := json.Unmarshal([]byte(externalBody), &external); err != nil {
				return err
			}
			instrumentBody, err := ledger.Payload(external.Instrument)
			if err != nil {
				return err
			}
			requestedBody, _ := ledger.Payload(request.Instrument)
			if instrumentBody != requestedBody || external.SignedSteps != request.ExpectedSignedSteps {
				return errors.New("execution: external attribution inventory or instrument mismatch")
			}
			lot := external
			lot.Strategy, lot.ID = request.Strategy, request.Lot
			if err := s.WriteLot(tx, lot); err != nil {
				return err
			}
			// Transfer only the cash flows represented by this book, not unrelated
			// capital or reconciliation balances held in unassigned cash.
			cash := external.RealizedPnL.Sub(external.Fees).Add(external.Funding)
			if external.Instrument.IsCashSettled() {
				if external.SignedSteps > 0 {
					cash = cash.Sub(external.CostBasis)
				} else {
					cash = cash.Add(external.CostBasis)
				}
			}
			currency := external.Instrument.SettlementCurrency
			if err := s.addCashIn(tx, currency, "", cash.Neg()); err != nil {
				return err
			}
			if err := s.addCashIn(tx, currency, request.Strategy, cash); err != nil {
				return err
			}
			if err := s.addStrategyTotalsIn(tx, currency, request.Strategy, external.Fees, external.Funding); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: request.ID, Kind: "ExternalAttribution", Strategy: request.Strategy, Lot: request.Lot, QuantityDelta: external.SignedSteps, CashDelta: cash, RealizedPnL: external.RealizedPnL, Fee: external.Fees, AtMS: request.AtMS}); err != nil {
				return err
			}
			if err := s.Ledger(tx, ledger.LedgerEntry{EventID: request.ID, Kind: "ExternalAttribution", QuantityDelta: -external.SignedSteps, CashDelta: cash.Neg(), RealizedPnL: external.RealizedPnL.Neg(), Fee: external.Fees.Neg(), AtMS: request.AtMS}); err != nil {
				return err
			}
			// Retain an empty descriptor so later external fills start a new book
			// rather than transferring these historical cash flows a second time.
			empty := ledger.VirtualLot{ID: external.ID, Instrument: external.Instrument}
			emptyBody, err := ledger.Payload(empty)
			if err != nil {
				return err
			}
			if err := tx.Repo.PutExternalPosition(request.Instrument.ID, int64(0), emptyBody); err != nil {
				return err
			}
			if err := s.CommitAccountEvent(tx, request.ID, dnum.Zero, nil); err != nil {
				return err
			}
			applied = true
			return nil
		})
	})
	return applied && err == nil, err
}
