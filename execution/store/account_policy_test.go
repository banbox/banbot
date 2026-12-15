package store

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func policyOf(margin string, caps map[ledger.StrategyID]string) AccountPolicy {
	p := AccountPolicy{Version: "v", Currency: "USDT", MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.RequireFromString(margin), MaxVirtualGross: dnum.RequireFromString("1000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{}}
	for id, c := range caps {
		p.StrategyGrossLimits[id] = dnum.RequireFromString(c)
	}
	return p
}

// The policy a failed first start left in a ledger that never booked anything binds nothing; a policy the same open
// registered already is extended; once the ledger holds capital the policy is immutable again.
func TestAccountPolicyOfUnbookedLedgerIsReplacedOnceOpened(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: "a", SettlementDomain: "USDT"}
	path := filepath.Join(dir, "ledger.db")
	open := func() *Store {
		s, err := OpenStoreWithLeaseDir(path, key, filepath.Join(dir, "leases"))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open()
	if err := s.RegisterAccountPolicy(ctx, policyOf("100", map[ledger.StrategyID]string{"x": "500"})); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = open() // the next start, with a lower capital and other limits
	if err := s.RegisterAccountPolicy(ctx, policyOf("50", map[ledger.StrategyID]string{"y": "200"})); err != nil {
		t.Fatal("the leftover of a failed first start bound the next one:", err)
	}
	// another robot of the same start adds its strategy: kept and extended, not replaced; a changed cap is refused
	if err := s.RegisterAccountPolicy(ctx, policyOf("50", map[ledger.StrategyID]string{"z": "300"})); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterAccountPolicy(ctx, policyOf("50", map[ledger.StrategyID]string{"z": "301"})); err == nil {
		t.Fatal("a cap registered by this start changed")
	}
	p, err := s.AccountPolicy(ctx)
	if err != nil || !p.MaxAccountMargin.Equal(dnum.RequireFromString("50")) || len(p.StrategyGrossLimits) != 2 || p.StrategyGrossLimits["x"].IsPositive() {
		t.Fatal(p, err)
	}
	// once the ledger holds capital the policy is immutable
	if _, err := s.ApplyCashEvent(ctx, ledger.CashEvent{ID: "seed", Kind: ledger.Reconciliation, AccountDelta: dnum.RequireFromString("100"), Postings: []ledger.CashPosting{{Amount: dnum.RequireFromString("100")}}, AtMS: 1}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = open()
	defer s.Close()
	if err := s.RegisterAccountPolicy(ctx, policyOf("60", map[ledger.StrategyID]string{"y": "200"})); err == nil {
		t.Fatal("a booked ledger accepted another policy")
	}
}
