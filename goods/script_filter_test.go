package goods

import (
	"slices"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script"
)

type fakeScriptHost struct {
	mu    sync.Mutex
	progs map[string]*script.Program
	// deps is a FilterContext over a catalog this host is attached to.
	deps *FilterContext
}

func (h *fakeScriptHost) Program(name string) (*script.Program, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.progs[name]
	return p, ok
}

func (h *fakeScriptHost) set(t *testing.T, name, src string) {
	t.Helper()
	p, err := script.Compile(name, src, script.SlotFilter)
	if err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	h.progs[name] = p
	h.mu.Unlock()
}

func (h *fakeScriptHost) Providers(*FilterContext, int64) script.Providers { return script.Providers{} }

func newScriptFilter(t *testing.T, items map[string]any, allowEmpty bool) *ScriptFilter {
	t.Helper()
	f, err := CreateFilter(&config.CommonPairFilter{Name: ScriptFilterName, Items: items}, allowEmpty)
	if err != nil {
		t.Fatal(err)
	}
	return f.(*ScriptFilter)
}

func withHost(t *testing.T) *fakeScriptHost {
	t.Helper()
	h := &fakeScriptHost{progs: map[string]*script.Program{}}
	h.deps = &FilterContext{Env: &rtenv.Env{Symbols: catalog.NewCatalog()}}
	AttachScriptFilterHost(h.deps.Symbols, h)
	return h
}

var scriptFilterPairs = []string{"AAA/USDT", "BBB/USDT", "CCC/USDT", "DDD/USDT"}

func TestScriptFilterScoreTopNAndHotSwap(t *testing.T) {
	h := withHost(t)
	h.set(t, "rank", `const meta = {name:'rank', slot:'filter', params:{base:1}};
function filter(ctx){ return ctx.symbols.map((s,i)=>({symbol:s, score: (i%2) * ctx.params.base})); }`)
	f := newScriptFilter(t, map[string]any{"script": "rank", "top_n": 2, "params": map[string]any{"base": 5}}, false)
	got, err := f.Apply(h.deps, scriptFilterPairs, 1000)
	if err != nil || !slices.Equal(got, []string{"BBB/USDT", "DDD/USDT"}) {
		t.Fatalf("got %v err=%v lastErr=%q", got, err, f.LastError())
	}
	// Same timeMS is deterministic.
	again, _ := f.Apply(h.deps, scriptFilterPairs, 1000)
	if !slices.Equal(got, again) {
		t.Fatalf("not deterministic: %v vs %v", got, again)
	}
	// Activating a new version takes effect on the next run without rebuilding the filter.
	h.set(t, "rank", `const meta = {name:'rank', slot:'filter'};
function filter(ctx){ return ['CCC/USDT','NOT/CANDIDATE','CCC/USDT']; }`)
	got, _ = f.Apply(h.deps, scriptFilterPairs, 1000)
	if !slices.Equal(got, []string{"CCC/USDT"}) {
		t.Fatalf("hot swap/candidate-only/dedupe failed: %v", got)
	}
}

func TestScriptFilterFailureNeverClearsPairs(t *testing.T) {
	h := withHost(t)
	h.set(t, "bad", `const meta = {name:'bad', slot:'filter'};
function filter(ctx){ throw new Error('boom'); }`)
	f := newScriptFilter(t, map[string]any{"script": "bad", "on_error": "empty"}, false)
	got, err := f.Apply(h.deps, scriptFilterPairs, 1)
	if err != nil || !slices.Equal(got, scriptFilterPairs) || f.LastError() == "" {
		t.Fatalf("want passthrough + recorded error, got %v err=%v last=%q", got, err, f.LastError())
	}
	// Explicit empty is honoured only with allow_empty.
	f = newScriptFilter(t, map[string]any{"script": "bad", "on_error": "empty"}, true)
	if got, _ = f.Apply(h.deps, scriptFilterPairs, 1); len(got) != 0 {
		t.Fatalf("want empty with allow_empty, got %v", got)
	}
	// Missing script and missing host also pass through.
	f = newScriptFilter(t, map[string]any{"script": "nope"}, false)
	if got, _ = f.Apply(h.deps, scriptFilterPairs, 1); !slices.Equal(got, scriptFilterPairs) {
		t.Fatalf("missing script: %v", got)
	}
	AttachScriptFilterHost(h.deps.Symbols, nil)
	if got, _ = f.Apply(h.deps, scriptFilterPairs, 1); !slices.Equal(got, scriptFilterPairs) {
		t.Fatalf("missing host: %v", got)
	}
}

func TestParseFilterOutputTieBreakIsDeterministic(t *testing.T) {
	out, err := parseFilterOutput([]script.ScoredSymbol{
		{Symbol: "B/USDT", Score: 1, Scored: true}, {Symbol: "A/USDT", Score: 1, Scored: true},
		{Symbol: "C/USDT", Score: 2, Scored: true},
	}, []string{"A/USDT", "B/USDT", "C/USDT"}, 0)
	if err != nil || !slices.Equal(out, []string{"C/USDT", "A/USDT", "B/USDT"}) {
		t.Fatalf("got %v %v", out, err)
	}
}
