package execution

import (
	"context"

	"github.com/banbox/banbot/internal/lifecycle"
)

func (b *SharedAccountBorrow) RecoverStartupOrders(ctx context.Context, journal *lifecycle.Journal) error {
	journal.Record("recovery", "started")
	err := b.RecoverPersisted(ctx)
	recordLifecycleResult(journal, "recovery", err)
	if err != nil {
		journal.Record("order_finality", "unconfirmed")
	}
	return err
}

// ReconcileStartup snapshots the results of the existing order and position
// checks. Open orders are allowed by reconciliation and remain nonterminal.
func (b *SharedAccountBorrow) ReconcileStartup(id string, nowMS int64, journal *lifecycle.Journal) error {
	if journal == nil {
		return b.Reconcile(id, nowMS)
	}
	journal.Record("positions", "started")
	var finality string
	err := b.reconcile(id, nowMS, &finality)
	if finality == "" {
		finality = "unconfirmed"
	}
	journal.Record("order_finality", finality)
	recordLifecycleResult(journal, "positions", err)
	return err
}

func recordLifecycleResult(journal *lifecycle.Journal, kind string, err error) {
	result := "ok"
	if err != nil {
		result = "failed"
	}
	journal.Record(kind, result)
}

func (h *Hub) lifecycleSnapshot(key AccountKey) *lifecycle.Snapshot {
	h.mu.Lock()
	entry := h.accounts[key]
	h.mu.Unlock()
	if entry == nil {
		return nil
	}
	select {
	case <-entry.done:
		if entry.binding.Lifecycle != nil {
			snapshot := entry.binding.Lifecycle.Snapshot()
			return &snapshot
		}
	default:
	}
	return nil
}
