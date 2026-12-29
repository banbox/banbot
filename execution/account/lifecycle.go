package account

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
// A start-up reconciliation is an explicit act: it also lifts sticky freezes.
func (b *SharedAccountBorrow) ReconcileStartup(id string, nowMS int64, journal *lifecycle.Journal) error {
	if journal == nil {
		return b.reconcile(id, nowMS, nil, true)
	}
	journal.Record("positions", "started")
	var finality string
	err := b.reconcile(id, nowMS, &finality, true)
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
