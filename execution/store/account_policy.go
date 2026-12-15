package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

// AccountPolicy is an explicit, immutable policy registration. New strategies
// may be registered; existing account limits and strategy caps cannot change.
type AccountPolicy struct {
	Version                                       string
	Currency                                      string
	MarginRate, MaxAccountMargin, MaxVirtualGross dnum.Dec
	StrategyGrossLimits                           map[ledger.StrategyID]dnum.Dec
}

func (s *Store) AccountPolicy(ctx context.Context) (AccountPolicy, error) {
	var p AccountPolicy
	body, err := s.StrategyCheckpoint(ctx, "account-risk", "policy-v1")
	if err != nil {
		return p, err
	}
	err = json.Unmarshal(body, &p)
	return p, err
}

func (s *Store) RegisterAccountPolicy(ctx context.Context, p AccountPolicy) error {
	if p.Version == "" || p.Currency != s.Key.SettlementDomain || !p.MarginRate.IsPositive() || !p.MaxAccountMargin.IsPositive() || !p.MaxVirtualGross.IsPositive() || len(p.StrategyGrossLimits) == 0 {
		return errors.New("execution: explicit account policy required")
	}
	for id, cap := range p.StrategyGrossLimits {
		if !ledger.CanonicalID(string(id)) || !cap.IsPositive() {
			return errors.New("execution: invalid strategy policy")
		}
	}
	return s.Atomically(ctx, func(ctx context.Context) error {
		old, err := s.AccountPolicy(ctx)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if err == nil {
			// A ledger that never booked anything (its first start failed before the capital was imported) is bound by
			// no policy: the first registration of this open replaces the leftover. Later registrations of the same
			// open (other robots of the start) and every registration once capital is booked are immutable.
			snapshot, serr := s.Snapshot(ctx)
			if serr != nil {
				return serr
			}
			if snapshot.Checkpoint == 0 && !s.policyOpened.Load() {
				old, err = AccountPolicy{}, sql.ErrNoRows
			}
		}
		if err == nil {
			if old.Version != p.Version || old.Currency != p.Currency || !old.MarginRate.Equal(p.MarginRate) || !old.MaxAccountMargin.Equal(p.MaxAccountMargin) || !old.MaxVirtualGross.Equal(p.MaxVirtualGross) {
				return errors.New("execution: immutable account policy mismatch")
			}
			for id, cap := range p.StrategyGrossLimits {
				if prior, ok := old.StrategyGrossLimits[id]; ok && !prior.Equal(cap) {
					return errors.New("execution: immutable strategy policy mismatch")
				}
				old.StrategyGrossLimits[id] = cap
			}
			p = old
		}
		body, err := json.Marshal(p)
		if err != nil {
			return err
		}
		s.policyOpened.Store(true)
		return s.Commit(ctx, func(tx *StoreTxn) error {
			err := tx.Repo.PutStrategyCheckpoint("account-risk", "policy-v1", string(body))
			return err
		})
	})
}

// AmendAccountPolicy replaces the registered policy by an explicit amendment (account.AmendRegistration, in the
// same transaction as the cash events and the registration record it belongs to). The version and the currency are
// the identity of the policy and never change; a registered strategy is never dropped; every limit stays positive.
// Run it inside Atomically; RegisterAccountPolicy remains the immutable registration for everything else.
func (s *Store) AmendAccountPolicy(ctx context.Context, p AccountPolicy) error {
	if p.Version == "" || p.Currency != s.Key.SettlementDomain || !p.MarginRate.IsPositive() || p.MarginRate.GreaterThan(dnum.NewFromInt(1)) || !p.MaxAccountMargin.IsPositive() || !p.MaxVirtualGross.IsPositive() || len(p.StrategyGrossLimits) == 0 {
		return errors.New("execution: explicit account policy required")
	}
	for id, cap := range p.StrategyGrossLimits {
		if !ledger.CanonicalID(string(id)) || !cap.IsPositive() {
			return errors.New("execution: invalid strategy policy")
		}
	}
	return s.Atomically(ctx, func(ctx context.Context) error {
		old, err := s.AccountPolicy(ctx)
		if err != nil {
			return err
		}
		if old.Version != p.Version || old.Currency != p.Currency {
			return errors.New("execution: an account policy amendment cannot change its version or currency")
		}
		for id := range old.StrategyGrossLimits {
			if _, ok := p.StrategyGrossLimits[id]; !ok {
				return errors.New("execution: an account policy amendment cannot drop a registered strategy")
			}
		}
		body, err := json.Marshal(p)
		if err != nil {
			return err
		}
		return s.Commit(ctx, func(tx *StoreTxn) error {
			return tx.Repo.PutStrategyCheckpoint("account-risk", "policy-v1", string(body))
		})
	})
}
