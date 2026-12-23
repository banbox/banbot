package store

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// paperRoundingQuanta bounds, in MoneyScale units of the settlement currency, what RestatePaperRounding accepts
// as rounding: far above what the funding settlements of years can accumulate, far below any fee or payment.
const paperRoundingQuanta = 1000

// RestatePaperRounding repairs a simulated account whose ledger booked funding unrounded: its settled cash has
// more decimals than the settlement currency while the simulated venue rounded, so it differs from venueCash by
// a fraction of a money quantum per settlement. Exactly that difference is booked as a Reconciliation of
// unassigned cash and reported as applied. Any other difference is left for Reconcile to refuse. It must only
// be called for a simulated venue: a real venue's cash is never explained away.
func (s *Store) RestatePaperRounding(ctx context.Context, venueCash dnum.Dec, atMS int64) (bool, error) {
	snapshot, err := s.Snapshot(ctx)
	if err != nil {
		return false, err
	}
	cash := snapshot.AccountSettledCash
	diff := venueCash.Sub(cash)
	scale := s.moneyScale(ledger.Instrument{}, s.Key.SettlementDomain)
	if diff.IsZero() || cash.Equal(cash.Round(scale)) || diff.Abs().GreaterThan(dnum.New(paperRoundingQuanta, -scale)) {
		return false, nil
	}
	return s.ApplyCashEvent(ctx, ledger.CashEvent{
		ID:   fmt.Sprintf("paper-rounding/%x", sha256.Sum256([]byte(cash.String()+"|"+venueCash.String()))),
		Kind: ledger.Reconciliation, AccountDelta: diff, Postings: []ledger.CashPosting{{Amount: diff}}, AtMS: atMS,
		Detail: "simulated funding rounding: ledger " + cash.String() + ", venue " + venueCash.String(),
	})
}

// venueRoundingQuanta bounds, in MoneyScale units of the settlement currency, what RestateVenueRounding accepts
// (1e-6 at 8 decimals): a venue rounds its realized profit and fees per fill, far below any fee or payment.
const venueRoundingQuanta = 100

// RestateVenueRounding books the difference between a real venue's settled cash and the ledger's when it is no
// more than the venue's own rounding: the venue computes a close's profit and truncates it (0.00071999 where
// the exact value is 0.00072), and a zero-tolerance reconciliation would freeze the account on it. Anything
// larger is left for Reconcile to refuse. The difference goes to unassigned cash.
func (s *Store) RestateVenueRounding(ctx context.Context, venueCash dnum.Dec, atMS int64) (bool, error) {
	snapshot, err := s.Snapshot(ctx)
	if err != nil {
		return false, err
	}
	cash := snapshot.AccountSettledCash
	diff := venueCash.Sub(cash)
	scale := s.moneyScale(ledger.Instrument{}, s.Key.SettlementDomain)
	if diff.IsZero() || diff.Abs().GreaterThan(dnum.New(venueRoundingQuanta, -scale)) {
		return false, nil
	}
	return s.ApplyCashEvent(ctx, ledger.CashEvent{
		ID:   fmt.Sprintf("venue-rounding/%d/%x", snapshot.Checkpoint, sha256.Sum256([]byte(cash.String()+"|"+venueCash.String()))),
		Kind: ledger.Reconciliation, AccountDelta: diff, Postings: []ledger.CashPosting{{Amount: diff}}, AtMS: atMS,
		Detail: "venue rounding: ledger " + cash.String() + ", venue " + venueCash.String(),
	})
}
