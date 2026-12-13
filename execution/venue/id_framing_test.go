package venue

import (
	"testing"

	"github.com/banbox/banbot/execution/ledger"
)

func TestFramedExecutionIDsSeparateValidSlashTuplesAndTypes(t *testing.T) {
	if ledger.RebalanceID("a/b", "/", "c") == ledger.RebalanceID("a", "/", "b/c") {
		t.Fatal("slash tuples collide")
	}
	if ledger.RebalanceID(int64(1)) == ledger.RebalanceID("1") || ledger.RebalanceID("ab", "c") == ledger.RebalanceID("a", "bc") {
		t.Fatal("typed component boundaries collide")
	}
}
