package account

import (
	"testing"

	"github.com/banbox/banbot/orm"
)

// The default bond source reads under the runtime's context; a ledger not bound to one refuses instead of
// inventing a root context.
func TestLoadBondFactsNeedsBoundContext(t *testing.T) {
	l, err := newAccountLedger("acc", "USDT")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := l.loadBondFacts(&orm.Instrument{}); err == nil || ok {
		t.Fatalf("unbound ledger must refuse: ok=%v err=%v", ok, err)
	}
}
