package account

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


// ErrStaleStrategyWriter means the owner refused a new command because its
// writer epoch or sequence is stale.
var ErrStaleStrategyWriter = errors.New("execution: stale strategy writer epoch or sequence")


type StrategyWriterClaim struct {
	Strategy      ledger.StrategyID
	WriterID      string
	ExpectedEpoch uint64
}


type StrategyWriterLease struct {
	Epoch    uint64
	Revision uint64
}


// ClaimStrategyWriter fences the preceding writer using an explicit CAS. A
// writer ID is one session's stable retry identity, never a reusable bot name.
func (b *SharedAccountBorrow) ClaimStrategyWriter(ctx context.Context, claim StrategyWriterClaim) (StrategyWriterLease, error) {
	var lease StrategyWriterLease
	err := b.WithState(func(s *SharedAccount) error {
		if !ledger.CanonicalID(string(claim.Strategy)) || !ledger.CanonicalID(claim.WriterID) {
			return errors.New("execution: invalid strategy writer identity")
		}
		ctx, done := JoinedOperationContext(b.Ctx, ctx)
		defer done()
		name := "strategy-writer-claim:" + claim.WriterID
		return s.AccountStore.Atomically(ctx, func(ctx context.Context) error {
			body, err := s.AccountStore.StrategyCheckpoint(ctx, claim.Strategy, name)
			if err == nil {
				if err := json.Unmarshal(body, &lease); err != nil {
					return err
				}
				if lease.Epoch != claim.ExpectedEpoch+1 || claim.ExpectedEpoch == math.MaxUint64 {
					return errors.New("execution: strategy writer claim identity reused")
				}
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			state, err := s.AccountStore.StrategyWriter(ctx, claim.Strategy)
			if err != nil {
				return err
			}
			if state.Epoch != claim.ExpectedEpoch || state.Epoch == math.MaxUint64 {
				return errors.New("execution: stale strategy writer claim")
			}
			state.Epoch++
			state.Sequence = 0
			lease = StrategyWriterLease{Epoch: state.Epoch, Revision: state.Revision}
			body, _ = json.Marshal(state)
			if err := s.AccountStore.SaveStrategyCheckpoint(ctx, claim.Strategy, store.StrategyWriterCheckpoint, body); err != nil {
				return err
			}
			body, _ = json.Marshal(lease)
			return s.AccountStore.SaveStrategyCheckpoint(ctx, claim.Strategy, name, body)
		})
	})
	return lease, err
}


func (s *SharedAccount) StrategyOrderingCheckpoints(ctx context.Context, updates []StrategyRebalance) ([]store.StrategyCheckpoint, error) {
	var checkpoints []store.StrategyCheckpoint
	for _, update := range updates {
		// Trusted in-process services also produce revisions (pending exits and
		// reconciliation). They are serialized by the owner, not remote writers.
		if update.StrategyEpoch == 0 && update.StrategySequence == 0 && update.ExpectedRevision == nil {
			continue
		}
		if err := s.AccountStore.RequireNoPolicyCancellation(ctx, update.Strategy); err != nil {
			return nil, err
		}
		state, err := s.AccountStore.StrategyWriter(ctx, update.Strategy)
		if err != nil {
			return nil, err
		}
		if update.StrategyEpoch == 0 || update.StrategyEpoch != state.Epoch || update.StrategySequence <= state.Sequence {
			return nil, ErrStaleStrategyWriter
		}
		if update.ExpectedRevision != nil && *update.ExpectedRevision != state.Revision {
			return nil, errors.New("execution: strategy target revision conflict")
		}
		if state.Revision == math.MaxUint64 {
			return nil, errors.New("execution: strategy target revision exhausted")
		}
		state.Sequence = update.StrategySequence
		state.Revision++
		body, _ := json.Marshal(state)
		checkpoints = append(checkpoints, store.StrategyCheckpoint{Strategy: update.Strategy, Name: store.StrategyWriterCheckpoint, Payload: body})
	}
	return checkpoints, nil
}
