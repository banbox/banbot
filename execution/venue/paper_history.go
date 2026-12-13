package venue

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


type archivedPaperOrder struct {
	Intent ledger.OrderIntent
	Client string
	Result ledger.QueryResult
}


// BindStore restores the opt-in durable venue journal or enables indexed cold
// receipt read-through. File-free paper sessions retain their existing path.
func (a *PaperAdapter) BindStore(store *store.Store) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.journal != nil {
		return a.bindJournalLocked(store)
	}
	if store != nil {
		a.currency = store.Key.SettlementDomain
		a.rebind = store.BoundInstrument
	}
	if a.history != nil && a.history != store {
		return errors.New("execution: paper venue already belongs to another history store")
	}
	if store != nil && store.Memory != nil && store.Memory.History != nil {
		a.history = store
	}
	return nil
}


func (a *PaperAdapter) archiveSettled(ctx context.Context) error {
	if a.history == nil {
		return nil
	}
	for id, paper := range a.orders {
		if _, pending := a.pending[id]; pending {
			continue
		}
		order, err := a.history.Order(ctx, id)
		if err != nil {
			return err
		}
		if !store.TerminalOrder(string(order.State)) {
			continue // account acknowledgement/fill has not committed yet
		}
		body, err := json.Marshal(archivedPaperOrder{paper.intent, paper.client, paper.result})
		if err != nil {
			return err
		}
		if err := a.history.Commit(ctx, func(tx *store.StoreTxn) error {
			archive, ok := tx.Repo.(store.PaperArchive)
			if !ok {
				return errors.New("execution: paper archive needs a memory history store")
			}
			return archive.ArchivePaperOrder(id, paper.client, string(body))
		}); err != nil {
			return err
		}
		delete(a.orders, id)
		delete(a.clients, paper.client)
	}
	return nil
}


func (a *PaperAdapter) archivedOrder(ctx context.Context, id, client string) (*paperOrder, error) {
	if a.history == nil {
		return nil, nil
	}
	var record archivedPaperOrder
	err := a.history.ReadRecord(ctx, func(tx *store.StoreTxn) error {
		archive, ok := tx.Repo.(store.PaperArchive)
		if !ok {
			return sql.ErrNoRows
		}
		body, err := archive.PaperOrder(id, client)
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(body), &record)
	})
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &paperOrder{intent: record.Intent, client: record.Client, result: record.Result}, nil
}
