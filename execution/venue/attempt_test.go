package venue

import (
	"context"
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

func TestOrderAttemptAuditCommitsBeforeTransport(t *testing.T) {
	for _, backend := range []string{"SQLite", "MemoryStore"} {
		t.Run(backend, func(t *testing.T) {
			s, _, h, _ := testStore(t)
			order := planOrder(t, s, "audit", 1, ledger.Buy, ledger.EntryIntent, map[string]int64{"a": 10})
			transportErr := errors.New("submission acknowledgement lost")
			adapter := &fakeExecutionAdapter{capabilities: ledger.AdapterCapabilities{QueryClientID: true}}
			adapter.submit = func(context.Context, ledger.OrderIntent, string) (ledger.SubmitReceipt, error) {
				attempts, err := s.OrderAttempts(context.Background(), order.ID)
				if err != nil || len(attempts) != 1 {
					t.Fatal("network preceded audit commit", attempts, err)
				}
				first := attempts[0]
				if first.Phase != ledger.AttemptStarted || first.Kind != ledger.SubmitAttempt || first.Number != 1 || first.Generation != h.Token().Generation || first.AtMS != 11 {
					t.Fatal(first)
				}
				return ledger.SubmitReceipt{}, transportErr
			}
			e := executorFor(s, h, adapter)
			if err := e.Send(order.ID, 11); !errors.Is(err, transportErr) {
				t.Fatal(err)
			}
			adapter.query = func(context.Context, string, string) (ledger.QueryResult, error) {
				return ledger.QueryResult{Found: true, Authoritative: true, Complete: true, Receipt: ledger.SubmitReceipt{ExchangeID: "confirmed"}}, nil
			}
			if err := e.Recover(order.ID); err != nil {
				t.Fatal(err)
			}
			attempts, err := s.OrderAttempts(context.Background(), order.ID)
			if err != nil || len(attempts) != 3 || attempts[0].Result != "Sending" || attempts[1].Result != transportErr.Error() || attempts[2].Result != "Acknowledged" {
				t.Fatal("attempt evidence overwritten", attempts, err)
			}
			adapter.cancel = func(context.Context, string) (bool, error) {
				return false, errors.New("cancellation acknowledgement lost")
			}
			if err := e.Cancel(order.ID, 20); err == nil {
				t.Fatal("cancel failure hidden")
			}
			attempts, err = s.OrderAttempts(context.Background(), order.ID)
			if err != nil || len(attempts) != 5 || attempts[3].Kind != ledger.CancelAttempt || attempts[3].Number != 2 || attempts[3].Phase != ledger.AttemptStarted || attempts[3].AtMS != 20 || attempts[4].Phase != ledger.AttemptResult {
				t.Fatal(attempts, err)
			}
			if err := e.Send(order.ID, 21); err == nil {
				t.Fatal("audit recovery repeated uncertain order")
			}
		})
	}
}
