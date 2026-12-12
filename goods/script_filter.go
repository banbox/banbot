package goods

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/rtenv"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ScriptFilterName is the fixed registry name of the script-backed filter.
// yaml only carries the script name and params:
//
//   - name: ScriptFilter
//     script: top_momentum
//     params: {days: 30}
//     top_n: 20
//     on_error: passthrough   # or "empty" (needs allow_empty)
const ScriptFilterName = "ScriptFilter"

// ScriptFilterHost binds ScriptFilter to the script engine. goods cannot import
// the host implementations (they import goods), so the entry layer injects it.
type ScriptFilterHost interface {
	// Program returns the currently active version of a filter-slot script.
	// It is called on every filter run, so activate/rollback take effect
	// without rebuilding filters.
	Program(name string) (*script.Program, bool)
	// Providers builds the read-only providers for one run. deps may be nil.
	Providers(deps *RuntimeDeps, timeMS int64) script.Providers
}

var scriptFilterHost atomic.Pointer[ScriptFilterHost]

// SetScriptFilterHost installs (or with nil removes) the process-wide host.
func SetScriptFilterHost(h ScriptFilterHost) {
	if h == nil {
		scriptFilterHost.Store(nil)
		return
	}
	scriptFilterHost.Store(&h)
}

// ScriptFilter runs a SlotFilter script over the candidate symbols.
type ScriptFilter struct {
	BaseFilter `mapstructure:",squash"`
	Script     string         `yaml:"script" mapstructure:"script"`
	Params     map[string]any `yaml:"params" mapstructure:"params,omitempty"`
	TopN       int            `yaml:"top_n" mapstructure:"top_n,omitempty"`
	// OnError: "passthrough" (default) returns the candidates unchanged when the
	// script fails; "empty" returns none but only if allow_empty is set.
	OnError string `yaml:"on_error" mapstructure:"on_error,omitempty"`

	lastErr atomic.Pointer[string]
	memoMu  sync.Mutex
	memo    scriptFilterMemo
}

type scriptFilterMemo struct {
	key string
	out []string
}

func init() {
	RegisterFilter(ScriptFilterName, func(base BaseFilter) IFilter {
		return &ScriptFilter{BaseFilter: base}
	})
}

// LastError returns the last script failure message ("" when the last run was fine).
func (f *ScriptFilter) LastError() string {
	if p := f.lastErr.Load(); p != nil {
		return *p
	}
	return ""
}

func (f *ScriptFilter) Filter(pairs []string, timeMS int64) ([]string, *errs.Error) {
	return f.FilterWithRuntimeDeps(nil, pairs, timeMS)
}

func (f *ScriptFilter) FilterWithSymbolState(state *orm.Catalog, exchange banexg.BanExchange, pairs []string, timeMS int64) ([]string, *errs.Error) {
	if state == nil {
		return f.FilterWithRuntimeDeps(nil, pairs, timeMS)
	}
	return f.FilterWithRuntimeDeps(&RuntimeDeps{
		Env:      &rtenv.Env{Symbols: state},
		Exchange: exchange}, pairs, timeMS)
}

func (f *ScriptFilter) FilterWithRuntimeDeps(deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, *errs.Error) {
	out, err := f.run(deps, pairs, timeMS)
	if err == nil {
		f.lastErr.Store(nil)
		return out, nil
	}
	msg := err.Error()
	f.lastErr.Store(&msg)
	log.Warn("ScriptFilter failed", zap.String("script", f.Script), zap.Int64("timeMS", timeMS), zap.Error(err))
	if strings.EqualFold(f.OnError, "empty") && f.AllowEmpty {
		return []string{}, nil
	}
	// Never clear live symbols because a script broke.
	return slices.Clone(pairs), nil
}

func (f *ScriptFilter) run(deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, error) {
	if f.Script == "" {
		return nil, fmt.Errorf("ScriptFilter requires `script`")
	}
	hp := scriptFilterHost.Load()
	if hp == nil {
		return nil, fmt.Errorf("script engine is not available in this process")
	}
	host := *hp
	prog, ok := host.Program(f.Script)
	if !ok || prog == nil {
		return nil, fmt.Errorf("script %q is not active", f.Script)
	}
	paramsRaw, _ := json.Marshal(f.Params)
	memoKey := fmt.Sprintf("%s|%d|%d|%x", prog.Hash, timeMS, f.TopN, sha256.Sum256(append(paramsRaw, []byte(strings.Join(pairs, "\x00"))...)))
	f.memoMu.Lock()
	if f.memo.key == memoKey {
		out := slices.Clone(f.memo.out)
		f.memoMu.Unlock()
		return out, nil
	}
	f.memoMu.Unlock()

	candidates := make([]any, len(pairs))
	for i, p := range pairs {
		candidates[i] = p
	}
	res, err := prog.Call(context.Background(), script.CallInput{
		Slot:      script.SlotFilter,
		Input:     map[string]any{"pairs": candidates, "symbols": candidates, "asof": timeMS},
		Params:    f.Params,
		AsOfMS:    timeMS,
		Seed:      timeMS, // deterministic Math.random per timeMS
		Providers: host.Providers(deps, timeMS),
		Granted:   []script.Capability{script.CapDataRead},
		Backtest:  deps != nil && deps.Core != nil && deps.Core.BackTestMode,
	}, false)
	if err != nil {
		return nil, err
	}
	out, err := parseFilterOutput(res.Output, pairs, f.TopN)
	if err != nil {
		return nil, err
	}
	f.memoMu.Lock()
	f.memo = scriptFilterMemo{key: memoKey, out: slices.Clone(out)}
	f.memoMu.Unlock()
	return out, nil
}

// parseFilterOutput converts the normalized slot output ([]script.ScoredSymbol;
// a generic []any of strings / {symbol,score} is also tolerated) into symbols.
// Only candidates are kept, first occurrence wins. Scored output is sorted by
// score desc then symbol asc so the result is deterministic; unscored output
// keeps the script's order. topN > 0 truncates.
func parseFilterOutput(raw any, candidates []string, topN int) ([]string, error) {
	var items []script.ScoredSymbol
	switch v := raw.(type) {
	case nil:
		return []string{}, nil
	case []script.ScoredSymbol:
		items = v
	case []string:
		for _, s := range v {
			items = append(items, script.ScoredSymbol{Symbol: s})
		}
	case []any:
		for _, it := range v {
			switch x := it.(type) {
			case string:
				items = append(items, script.ScoredSymbol{Symbol: x})
			case map[string]any:
				sym, _ := x["symbol"].(string)
				sc, ok := toFloat64(x["score"])
				items = append(items, script.ScoredSymbol{Symbol: sym, Score: sc, Scored: ok})
			default:
				return nil, fmt.Errorf("filter output item must be a string or {symbol,score}")
			}
		}
	default:
		return nil, fmt.Errorf("unexpected filter output type %T", raw)
	}
	allowed := make(map[string]struct{}, len(candidates))
	for _, c := range candidates {
		allowed[c] = struct{}{}
	}
	seen := make(map[string]struct{}, len(items))
	list := make([]script.ScoredSymbol, 0, len(items))
	hasScore := false
	for _, it := range items {
		if _, ok := allowed[it.Symbol]; !ok {
			continue
		}
		if _, dup := seen[it.Symbol]; dup {
			continue
		}
		seen[it.Symbol] = struct{}{}
		hasScore = hasScore || it.Scored
		list = append(list, it)
	}
	if hasScore {
		slices.SortStableFunc(list, func(a, b script.ScoredSymbol) int {
			switch {
			case a.Score > b.Score:
				return -1
			case a.Score < b.Score:
				return 1
			}
			return strings.Compare(a.Symbol, b.Symbol)
		})
	}
	if topN > 0 && topN < len(list) {
		list = list[:topN]
	}
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = s.Symbol
	}
	return out, nil
}

func toFloat64(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case int32:
		return float64(x), true
	}
	return 0, false
}
