package store

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

// A test-environment account and a production account of the same venue and account name are different physical
// accounts: their leases, ledger identities and (when the user points both at one file) store rows never coincide.
func TestTestnetAndProductionAccountsAreSeparateIdentities(t *testing.T) {
	prod := ledger.AccountKey{VenueSessionIdentity: "binance/linear/prod", Account: "main", SettlementDomain: "USDT"}
	test := ledger.AccountKey{VenueSessionIdentity: "binance/linear/test", Account: "main", SettlementDomain: "USDT"}
	if SenderIdentity(prod) == SenderIdentity(test) {
		t.Fatal("one sender identity for the production and the testnet account")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.db")
	leases := filepath.Join(dir, "leases")
	sp, err := OpenStoreWithLeaseDir(path, prod, leases)
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	st, err := OpenStoreWithLeaseDir(path, test, leases)
	if err != nil {
		t.Fatalf("the testnet account must open beside the production one in the same file: %v", err)
	}
	defer st.Close()
	if sp.AccountID == st.AccountID {
		t.Fatal("one ledger account id for the production and the testnet account")
	}
	// single writer: a second owner of either identity is refused
	for _, key := range []ledger.AccountKey{prod, test} {
		if _, err := OpenStoreWithLeaseDir(path, key, leases); !errors.Is(err, ErrLeaseHeld) {
			t.Fatalf("second writer of %s: %v, want ErrLeaseHeld", key.VenueSessionIdentity, err)
		}
	}
}
