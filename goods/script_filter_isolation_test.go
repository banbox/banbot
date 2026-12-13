package goods

import (
	"slices"
	"testing"
)

// The ScriptFilter host belongs to the runtime's catalog: two runtimes of one process resolve scripts through
// their own host, and a catalog without one passes the candidates through.
func TestScriptFilterHostsAreScopedToTheirCatalog(t *testing.T) {
	a, b := withHost(t), withHost(t)
	a.set(t, "rank", `const meta = {name:'rank', slot:'filter'};
function filter(ctx){ return ['AAA/USDT']; }`)
	b.set(t, "rank", `const meta = {name:'rank', slot:'filter'};
function filter(ctx){ return ['BBB/USDT']; }`)
	f := newScriptFilter(t, map[string]any{"script": "rank"}, false)
	gotA, _ := f.Apply(a.deps, scriptFilterPairs, 1)
	gotB, _ := f.Apply(b.deps, scriptFilterPairs, 1)
	if !slices.Equal(gotA, []string{"AAA/USDT"}) || !slices.Equal(gotB, []string{"BBB/USDT"}) {
		t.Fatalf("each catalog must use its own host: %v %v", gotA, gotB)
	}
	if got, _ := f.Apply(nil, scriptFilterPairs, 1); !slices.Equal(got, scriptFilterPairs) {
		t.Fatalf("no host must pass the candidates through: %v", got)
	}
}
