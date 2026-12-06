package hosts

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/script"
)

// PairPickerPrefix is prepended to the script name when registering a
// script-backed opt.PairPicker.
const PairPickerPrefix = "script:"

// ProgramSource resolves the active version of a script by name.
type ProgramSource func(name string) (*script.Program, bool)

// RegisterScriptPairPicker registers opt pair picker "script:<name>". The
// filter-slot script receives ctx.pairs = [{symbol, ...per-pair BT stats}] and
// returns the selected symbols (string[] or [{symbol,score}]). A failing or
// missing script selects nothing, which the optimizer already treats as "no
// pairs picked" (it never silently selects everything). The returned func
// unregisters the picker.
func RegisterScriptPairPicker(name string, src ProgramSource, params map[string]any) func() {
	key := PairPickerPrefix + name
	opt.RegisterPairPicker(key, func(r *opt.BTResult) []string {
		prog, ok := src(name)
		if !ok || prog == nil || r == nil {
			return nil
		}
		rows := make([]any, 0, len(r.PairGrps))
		candidates := make([]string, 0, len(r.PairGrps))
		for _, g := range r.PairGrps {
			raw, err := json.Marshal(g)
			if err != nil {
				return nil
			}
			m := map[string]any{}
			if json.Unmarshal(raw, &m) != nil {
				return nil
			}
			m["symbol"] = g.Title
			rows = append(rows, m)
			candidates = append(candidates, g.Title)
		}
		res, err := prog.Call(context.Background(), script.CallInput{
			Slot: script.SlotFilter, Input: map[string]any{"pairs": rows, "symbols": candidates, "asof": r.EndMS},
			Params: params, AsOfMS: r.EndMS, Seed: r.EndMS, Backtest: true,
		}, false)
		if err != nil {
			return nil
		}
		items, _ := res.Output.([]script.ScoredSymbol)
		slices.SortStableFunc(items, func(a, b script.ScoredSymbol) int {
			if a.Scored && b.Scored {
				return -cmp.Compare(a.Score, b.Score)
			}
			return 0
		})
		out := make([]string, 0, len(items))
		allowed := make(map[string]bool, len(candidates))
		for _, c := range candidates {
			allowed[c] = true
		}
		for _, it := range items {
			if allowed[it.Symbol] {
				out = append(out, it.Symbol)
			}
		}
		return out
	})
	return func() { opt.UnregisterPairPicker(key) }
}
