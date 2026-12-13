package hub

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// CancelPolicyEntries persists admission before any venue cancellation. A
// completed retry is harmless; an interrupted multi-stage operation is fenced,
// never reinterpreted as permission to cancel a newer generation of orders.
func (h *Hub) CancelPolicyEntries(ctx context.Context, key ledger.AccountKey, request store.HubPolicyEntriesCancel) error {
	if !ledger.CanonicalID(request.ID) || !ledger.CanonicalID(string(request.Strategy)) || request.StrategyEpoch == 0 || request.StrategySequence == 0 || len(request.Instruments) == 0 {
		return errors.New("execution: policy cancellation requires command identity, writer and instruments")
	}
	request.Instruments = append([]string(nil), request.Instruments...)
	sort.Strings(request.Instruments)
	for n, id := range request.Instruments {
		if !ledger.CanonicalID(id) || n > 0 && id == request.Instruments[n-1] {
			return errors.New("execution: policy cancellation instruments must be unique")
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(body)
	return h.Use(ctx, key, func(account *accountpkg.SharedAccountBorrow) error {
		return account.WithState(func(service *accountpkg.SharedAccount) error {
			ownerCtx, cancel := accountpkg.JoinedOperationContext(account.Context(), ctx)
			defer cancel()
			name := "hub-policy-cancel:" + request.ID
			stored, err := service.AccountStore.StrategyCheckpoint(ownerCtx, request.Strategy, name)
			if err == nil {
				var record store.PolicyCancellationRecord
				if err := json.Unmarshal(stored, &record); err != nil {
					return err
				}
				if record.Hash != hash {
					return errors.New("execution: policy cancellation identity reused with different command")
				}
				if record.Done {
					return nil
				}
				return store.ErrPolicyCancellationRecoveryRequired
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if !service.Ready {
				return errors.New("execution: shared account is not reconciled")
			}
			if err := service.AccountStore.RequireNoAccountPolicyCancellation(ownerCtx, ""); err != nil {
				return err
			}
			if err := service.ValidateContributorInstruments(ownerCtx, request.Strategy, request.Instruments); err != nil {
				return err
			}
			for _, id := range request.Instruments {
				if _, exists := service.Markets[id]; !exists {
					return errors.New("execution: policy cancellation instrument is not registered")
				}
			}
			checkpoints, err := service.StrategyOrderingCheckpoints(ownerCtx, []accountpkg.StrategyRebalance{{Strategy: request.Strategy, StrategyEpoch: request.StrategyEpoch, StrategySequence: request.StrategySequence}})
			if err != nil {
				return err
			}
			record := store.PolicyCancellationRecord{ID: request.ID, Hash: hash, Request: request}
			save := func(ctx context.Context) error {
				body, err := json.Marshal(record)
				if err != nil {
					return err
				}
				if err := service.AccountStore.SaveStrategyCheckpoint(ctx, request.Strategy, name, body); err != nil {
					return err
				}
				if err := service.AccountStore.SaveStrategyCheckpoint(ctx, request.Strategy, store.PolicyCancellationActive, body); err != nil {
					return err
				}
				return service.AccountStore.SaveStrategyCheckpoint(ctx, store.PolicyCancellationAccount, store.PolicyCancellationActive, body)
			}
			if err := service.AccountStore.Atomically(ownerCtx, func(ctx context.Context) error {
				for _, checkpoint := range checkpoints {
					if err := service.AccountStore.SaveStrategyCheckpoint(ctx, checkpoint.Strategy, checkpoint.Name, checkpoint.Payload); err != nil {
						return err
					}
				}
				return save(ctx)
			}); err != nil {
				return err
			}
			now := time.Now().UnixMilli()
			service.PolicyCancellationID = request.ID
			defer func() { service.PolicyCancellationID = "" }()
			err = service.CancelPolicyEntries(ownerCtx, request.Strategy, request.Instruments, now)
			if err == nil {
				record.Done = true
				err = service.AccountStore.Atomically(ownerCtx, save)
			}
			if err != nil {
				service.Ready = false
				freezeCtx, done := context.WithTimeout(context.Background(), 5*time.Second)
				defer done()
				freezeErr := service.FreezeFailure(freezeCtx, "policy-cancellation-incomplete/"+request.ID, now)
				return errors.Join(store.ErrPolicyCancellationRecoveryRequired, err, freezeErr)
			}
			return nil
		})
	})
}
