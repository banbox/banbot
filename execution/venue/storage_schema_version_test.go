package venue

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	storepkg "github.com/banbox/banbot/execution/store"
)

// A store written by another schema version is refused as a whole; there is no in-place upgrade.
func TestStoreRejectsOtherSchemaVersion(t *testing.T) {
	key := ledger.AccountKey{VenueSessionIdentity: "v", Account: "acct", SettlementDomain: "USDT"}
	path := filepath.Join(t.TempDir(), "x.db")
	s, err := storepkg.OpenStoreWithLeaseDir(path, key, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Db.Exec("DELETE FROM exec_schema; INSERT INTO exec_schema VALUES(5)"); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if reopened, err := storepkg.OpenStoreWithLeaseDir(path, key, t.TempDir()); err == nil || !strings.Contains(err.Error(), "v5") {
		if reopened != nil {
			reopened.Close()
		}
		t.Fatalf("schema v5 store opened: %v", err)
	}
}
