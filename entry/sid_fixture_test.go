package entry

import (
	"testing"

	"github.com/banbox/banbot/orm"
	runtimectx "github.com/banbox/banbot/runtime"
)

// testPairInstruments resolves configured pair names to the instruments cached in the runtime's catalog.
func testPairInstruments(t *testing.T, task *runtimectx.Runtime, pairs []string) []*orm.Instrument {
	t.Helper()
	items, err := task.Symbols.ResolveNames(pairs, nil)
	if err != nil {
		t.Fatalf("resolve pairs %v: %v", pairs, err)
	}
	return items
}
