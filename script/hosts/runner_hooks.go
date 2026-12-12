package hosts

import (
	"context"
	"errors"

	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/script"
)

// The factor runner defines the script hooks against runner.ScriptCaller and never imports the script
// package; this adapter binds a compiled script.Program to it.

var _ runner.ScriptCaller = pureCaller{}

type pureCaller struct{ prog *script.Program }

// CallPure runs the script as a dry run without capabilities and rejects any notify/trade/ui effect.
func (c pureCaller) CallPure(ctx context.Context, call runner.ScriptCall) (any, error) {
	res, err := c.prog.Call(ctx, script.CallInput{
		Slot: script.Slot(call.Slot), Input: call.Input, Params: call.Params,
		AsOfMS: call.AsOfMS, Seed: call.Seed, Timeout: call.Timeout,
		Granted: nil, Backtest: true,
	}, true)
	if err != nil {
		return nil, err
	}
	if res == nil {
		return nil, errors.New("script returned no result")
	}
	if len(res.Intents) > 0 || len(res.Notices) > 0 || len(res.UI) > 0 {
		return nil, errors.New("pure script slot produced notify/trade/ui effects")
	}
	return res.Output, nil
}

// RunnerScriptRef describes a compiled script version for the factor runner's entry_filter / portfolio hooks.
func RunnerScriptRef(prog *script.Program) runner.ScriptRef {
	return runner.ScriptRef{
		Name: prog.Meta.Name, Hash: prog.Hash, Slot: string(prog.Meta.Slot),
		Params: prog.Meta.Params, Caller: pureCaller{prog},
	}
}
