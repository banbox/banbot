package script

import (
	"context"
	"testing"

	"github.com/dop251/goja"
)

// The ctx object is one reusable dynamic object per runtime; these tests pin the
// semantics the per-call object used to have.

func runStrategy(t *testing.T, p *Program, in CallInput) *Result {
	t.Helper()
	in.Slot = SlotStrategy
	res, err := p.Call(context.Background(), in, true)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

const ctxProbe = `const meta={name:'probe',slot:'strategy',capabilities:['trade']};
function onBar(ctx){
  const keys = Object.keys(ctx).sort();
  ctx.scratch = (ctx.scratch||0) + 1;           // script writes live only for this call
  const lazyA = ctx.lz, lazyB = ctx.lz;         // lazy values are cached within a call
  ctx.notify;                                    // effect functions exist even when not granted
  let denied = '';
  try { ctx.data; } catch (e) { denied = String(e.message||e); }
  ctx.log('k=' + keys.join(','));
  ctx.log('scratch=' + ctx.scratch + ' same=' + (lazyA === lazyB) + ' has=' + ('x' in ctx) + ' denied=' + denied);
  ctx.log('mod=' + ctx.mod.twice(21) + ' host=' + ctx.mod.host());
  ctx.params.fast = 99; // mutating the copy must not leak
  ctx.log('p=' + ctx.params.fast);
}`

func TestCtxViewSemantics(t *testing.T) {
	p, err := Compile("probe", ctxProbe, SlotStrategy)
	if err != nil {
		t.Fatal(err)
	}
	spec := &ModuleSpec{Methods: map[string]ModuleFunc{
		"twice": func(host any, c goja.FunctionCall, rt *goja.Runtime) goja.Value {
			return rt.ToValue(c.Argument(0).ToInteger() * 2)
		},
		"host": func(host any, c goja.FunctionCall, rt *goja.Runtime) goja.Value { return rt.ToValue(host.(string)) },
	}}
	lazyCalls := 0
	params := map[string]any{"fast": 5.0}
	call := func(host string) []LogLine {
		return runStrategy(t, p, CallInput{
			Entry: "onBar", Params: params, Granted: []Capability{CapTrade},
			Input: map[string]any{
				"x": 1.0, "lz": Lazy(func() any { lazyCalls++; return map[string]any{"a": 1.0} }),
				"mod": &Module{Spec: spec, Host: host},
			},
		}).Logs
	}
	l1, l2 := call("h1"), call("h2")
	want0 := "k=asof,backtest,enter,exit,log,lz,mod,notify,params,script,slot,state,x"
	if l1[0].Text != want0 {
		t.Fatalf("keys: %q", l1[0].Text)
	}
	for i, logs := range [][]LogLine{l1, l2} {
		if logs[1].Text[:len("scratch=1 same=true has=true denied=capability: capability not granted: data.read")] != "scratch=1 same=true has=true denied=capability: capability not granted: data.read" {
			t.Fatalf("call %d: %q (scratch must reset per call)", i, logs[1].Text)
		}
	}
	if l1[2].Text != "mod=42 host=h1" || l2[2].Text != "mod=42 host=h2" {
		t.Fatalf("module host must be per call: %q %q", l1[2].Text, l2[2].Text)
	}
	if l2[3].Text != "p=99" || params["fast"] != 5.0 {
		t.Fatalf("params must be a per-call copy: %q %v", l2[3].Text, params)
	}
	if lazyCalls != 2 {
		t.Fatalf("lazy input must resolve once per call, got %d", lazyCalls)
	}
}
