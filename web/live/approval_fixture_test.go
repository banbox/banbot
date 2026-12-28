package live

import (
	"testing"
	"time"

	"github.com/banbox/banbot/web/approval"
)

func openTestApprovalJournal(t *testing.T, dir string) *approval.Store {
	t.Helper()
	store, err := approval.OpenStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func journalApprovalFixture(id string) approval.Record {
	return approval.Record{
		ID: id, Node: "dry-run-node", Account: "paper", Applicant: "agent",
		Action: "close", Actor: "agent-token", IdempotencyKey: id, Fingerprint: "fingerprint-" + id,
		Status: "pending", ExpiresAtMS: time.Now().Add(time.Hour).UnixMilli(),
		Preview: approval.Preview{Notional: map[string]float64{"USDT": 0.1}},
		Command: approval.Command{OrderID: 42},
	}
}

func createJournalFixture(t *testing.T, store *approval.Store, record approval.Record) approval.Record {
	t.Helper()
	created, err := store.Create(record, "", time.Hour, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return created
}
