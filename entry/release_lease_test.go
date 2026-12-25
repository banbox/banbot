package entry

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

// A robot's lease bindings are released only while nothing owns its ledger and no bound lease is valid, and each
// release is recorded.
func TestReleaseLease(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	dir := filepath.Join(data, "execution", "aa")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	ledgerPath := filepath.Join(dir, "ledger.db")
	leaseFile := filepath.Join(data, "lease.json")
	writeLease := func(left time.Duration) {
		body := `{"epoch":7,"expires_at_ms":` + strconv.FormatInt(time.Now().Add(left).UnixMilli(), 10) + `}`
		if err := os.WriteFile(leaseFile, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	key := ledger.AccountKey{VenueSessionIdentity: "binance/linear/dry_run", Account: "bot1", SettlementDomain: "USDT"}
	s, err := store.OpenStore(ledgerPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SaveStrategyCheckpoint(ctx, "account-risk", "strategy-leases-v1", []byte(`{"a":{"path":`+strconv.Quote(leaseFile)+`,"epoch":7}}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	bound := func() int {
		s, err := store.OpenStore(ledgerPath, key)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		leases, err := account.StoredLeases(ctx, s)
		if err != nil {
			t.Fatal(err)
		}
		return len(leases)
	}

	writeLease(time.Minute)
	if _, err := ReleaseLease(ctx, data, "bot1", false); !errors.Is(err, ErrLeaseStillValid) {
		t.Fatalf("valid lease: %v", err)
	}
	writeLease(-time.Minute)
	release, err := store.AcquireStoreLease("owner", dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReleaseLease(ctx, data, "bot1", false); !errors.Is(err, ErrNewLedgerRunning) {
		t.Fatalf("running owner: %v", err)
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	if report, err := ReleaseLease(ctx, data, "bot2", false); err != nil || len(report.Released) != 0 {
		t.Fatalf("another robot: %+v %v", report, err)
	}
	report, err := ReleaseLease(ctx, data, "bot1", true)
	if err != nil || len(report.Released) != 1 || bound() != 1 {
		t.Fatalf("dry run: %+v %v bound=%d", report, err, bound())
	}
	report, err = ReleaseLease(ctx, data, "bot1", false)
	if err != nil || len(report.Released) != 1 || report.Released[0].Strategy != "a" || bound() != 0 {
		t.Fatalf("release: %+v %v bound=%d", report, err, bound())
	}
	audit, err := os.ReadFile(filepath.Join(dir, LeaseReleaseAudit))
	if err != nil || strings.Count(string(audit), "\n") != 1 || !strings.Contains(string(audit), `"epoch":7`) {
		t.Fatalf("audit %q %v", audit, err)
	}
}
