package venue

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func bootstrapService(t *testing.T) (*account.SharedAccountBorrow, *account.SharedAccount) {
	t.Helper()
	key := ledger.AccountKey{VenueSessionIdentity: "bootstrap-session", Account: "bootstrap-account", SettlementDomain: "USDT"}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := NewPaperAdapter(intentPrice("1000"), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(t.TempDir(), "ledger.db"), SenderLeaseDir: t.TempDir(), Adapter: adapter, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	t.Cleanup(func() { borrow.Release(); _ = service.Close(); registry.Close() })
	return borrow, service
}

func TestBootstrapCapitalAllocatesActualCashAndIsIdempotent(t *testing.T) {
	borrow, service := bootstrapService(t)
	capital := map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(300), "s2": dnum.NewFromInt(200)}
	if err := borrow.BootstrapCapital(context.Background(), capital, 10); err != nil {
		t.Fatal(err)
	}
	var snapshot ledger.AccountSnapshot
	if err := borrow.WithState(func(s *account.SharedAccount) error {
		var err error
		snapshot, err = s.Store().Snapshot(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !snapshot.AccountSettledCash.Equal(dnum.NewFromInt(1000)) || !snapshot.SyntheticStrategyCash["s1"].Equal(dnum.NewFromInt(300)) || !snapshot.SyntheticStrategyCash["s2"].Equal(dnum.NewFromInt(200)) {
		t.Fatalf("unexpected bootstrap snapshot: %+v", snapshot)
	}
	if err := borrow.BootstrapCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(1)}, 20); err != nil {
		t.Fatal(err)
	}
	var after ledger.AccountSnapshot
	if err := borrow.WithState(func(s *account.SharedAccount) error {
		var err error
		after, err = s.Store().Snapshot(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if !after.SyntheticStrategyCash["s1"].Equal(dnum.NewFromInt(300)) {
		t.Fatalf("idempotent bootstrap changed capital: %+v", after)
	}
	_ = service
}

func TestBootstrapCapitalRejectsOverBudget(t *testing.T) {
	borrow, _ := bootstrapService(t)
	if err := borrow.BootstrapCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(1001)}, 1); err == nil {
		t.Fatal("expected over-budget rejection")
	}
	var snapshot ledger.AccountSnapshot
	if err := borrow.WithState(func(s *account.SharedAccount) error {
		var err error
		snapshot, err = s.Store().Snapshot(context.Background())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if snapshot.Checkpoint != 0 {
		t.Fatalf("rejected bootstrap advanced checkpoint: %d", snapshot.Checkpoint)
	}
}

type bootstrapSnapshotAdapter struct {
	ledger.ExecutionAdapter
	venue ledger.VenueSnapshot
}

func (a *bootstrapSnapshotAdapter) Snapshot(context.Context) (ledger.VenueSnapshot, error) {
	return a.venue, nil
}

func TestBootstrapCapitalRejectsExistingExposure(t *testing.T) {
	key := ledger.AccountKey{VenueSessionIdentity: "bootstrap-exposure", Account: "account", SettlementDomain: "USDT"}
	registry := &account.AccountRegistry{}
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	base, err := NewPaperAdapter(intentPrice("1000"), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	adapter := &bootstrapSnapshotAdapter{ExecutionAdapter: base, venue: ledger.VenueSnapshot{Cash: "1000", Positions: map[string]int64{"BTC": 1}}}
	service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{StorePath: filepath.Join(t.TempDir(), "ledger.db"), SenderLeaseDir: t.TempDir(), Adapter: adapter, AuthoritativeSnapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	borrow := service.Borrow()
	defer borrow.Release()
	defer service.Close()
	defer registry.Close()
	if err := borrow.BootstrapCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s": dnum.NewFromInt(1)}, 1); err == nil {
		t.Fatal("expected exposure rejection")
	}
	var snap ledger.AccountSnapshot
	if err := borrow.WithState(func(s *account.SharedAccount) error {
		var e error
		snap, e = s.Store().Snapshot(context.Background())
		return e
	}); err != nil {
		t.Fatal(err)
	}
	if snap.Checkpoint != 0 {
		t.Fatalf("rejected exposure advanced checkpoint: %d", snap.Checkpoint)
	}
}

// The capital a robot declares for its account is a budget the account must be able to fund: a venue cash below it is
// refused before anything is posted, a larger cash (a sub-allocation of a bigger account) is accepted and the
// surplus stays unassigned.
func TestBootstrapDeclaredCapitalAgainstRealCash(t *testing.T) {
	snapshotOf := func(borrow *account.SharedAccountBorrow) ledger.AccountSnapshot {
		var snapshot ledger.AccountSnapshot
		if err := borrow.WithState(func(s *account.SharedAccount) error {
			var err error
			snapshot, err = s.Store().Snapshot(context.Background())
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return snapshot
	}
	t.Run("declared above the real cash", func(t *testing.T) {
		borrow, _ := bootstrapService(t) // the account holds 1000
		err := borrow.BootstrapDeclaredCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(500)}, dnum.NewFromInt(1500), 1)
		if !errors.Is(err, account.ErrCapitalExceedsBalance) || !strings.Contains(err.Error(), "declared 1500, settled cash 1000") {
			t.Fatalf("want the declared-capital refusal, got %v", err)
		}
		if snapshot := snapshotOf(borrow); snapshot.Checkpoint != 0 {
			t.Fatalf("a refused bootstrap advanced the checkpoint: %d", snapshot.Checkpoint)
		}
	})
	t.Run("declared below the real cash", func(t *testing.T) {
		borrow, _ := bootstrapService(t)
		if err := borrow.BootstrapDeclaredCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(400)}, dnum.NewFromInt(400), 1); err != nil {
			t.Fatal(err)
		}
		snapshot := snapshotOf(borrow)
		if !snapshot.AccountSettledCash.Equal(dnum.NewFromInt(1000)) || !snapshot.SyntheticStrategyCash["s1"].Equal(dnum.NewFromInt(400)) {
			t.Fatalf("the account keeps the real cash, the strategy its declared share: %+v", snapshot)
		}
	})
	t.Run("nothing declared", func(t *testing.T) {
		borrow, _ := bootstrapService(t)
		if err := borrow.BootstrapDeclaredCapital(context.Background(), map[ledger.StrategyID]dnum.Dec{"s1": dnum.NewFromInt(400)}, dnum.Zero, 1); err != nil {
			t.Fatal(err)
		}
	})
}
