package stratjs

import (
	"sync"

	"github.com/banbox/banbot/script"
	ta "github.com/banbox/banta"
	"github.com/dop251/goja"
)

// ctx.ta over a slice of closed bars, for hosts without a running indicator environment (signal scripts). It has the
// method set of strategy scripts. banta indicators are incremental, so each call replays the bars through a fresh
// environment and evaluates the indicator on every one of them; the value is that of the last bar.

type barsTA struct {
	symbol, tf string
	bars       []map[string]any
}

// BarsTA returns the ctx.ta input over bars (ascending, closed).
func BarsTA(symbol, tf string, bars []map[string]any) any {
	return &script.Module{Spec: barsTASpec(), Host: &barsTA{symbol: symbol, tf: tf, bars: bars}}
}

func (h *barsTA) eval(fn TAFunc, args []any) (any, error) {
	env, err := ta.NewBarEnv("", "", h.symbol, h.tf)
	if err != nil {
		return nil, err
	}
	var out any
	for _, bar := range h.bars {
		val := func(key string) float64 { f, _ := scriptFloat(bar[key]); return f }
		if err = env.OnBar(int64(val("time")), val("open"), val("high"), val("low"), val("close"), val("volume"),
			val("quote"), val("buy_volume"), int64(val("trade_num"))); err != nil {
			return nil, err
		}
		if out, err = fn(env, args); err != nil {
			return nil, err
		}
	}
	return out, nil
}

var barsTASpec = sync.OnceValue(func() *script.ModuleSpec {
	scriptTAFuncs.Freeze()
	funcs := scriptTAFuncs.Snapshot()
	sp := &script.ModuleSpec{Methods: make(map[string]script.ModuleFunc, len(funcs))}
	for name, fn := range funcs {
		sp.Methods[name] = func(host any, call goja.FunctionCall, rt *goja.Runtime) goja.Value {
			h, _ := host.(*barsTA)
			if h == nil || len(h.bars) == 0 {
				panic(rt.NewTypeError("ctx.ta." + name + ": no closed bars"))
			}
			args := make([]any, len(call.Arguments))
			for i, a := range call.Arguments {
				args[i] = exportArg(a)
			}
			v, err := h.eval(fn, args)
			if err != nil {
				panic(rt.NewTypeError("ctx.ta." + name + ": " + err.Error()))
			}
			return rt.ToValue(v)
		}
	}
	return sp
})
