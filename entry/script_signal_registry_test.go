package entry

import (
	"context"
	"slices"
	"testing"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/scriptmcp"
)

type fakeSignalRunner struct {
	control.RemoteScriptController
	got      control.RemoteScript
	account  string
	disabled []string
}

func (f *fakeSignalRunner) Activate(req control.RemoteScript, account, _ string, _ bool) (control.RemoteScriptInfo, error) {
	f.got, f.account = req, account
	return control.RemoteScriptInfo{}, nil
}

func (f *fakeSignalRunner) Info(id string) (control.RemoteScriptInfo, bool) {
	return control.RemoteScriptInfo{}, id == f.got.ID
}

func (f *fakeSignalRunner) Disable(id string) error {
	f.disabled = append(f.disabled, id)
	return nil
}

type nopScriptRegistry struct{ scriptmcp.Registry }

func (nopScriptRegistry) Activate(context.Context, scriptmcp.Version, scriptmcp.Activation) error {
	return nil
}
func (nopScriptRegistry) Disable(context.Context, string) error { return nil }

func TestSignalRegistryDrivesTheSignalRunner(t *testing.T) {
	runner := &fakeSignalRunner{}
	reg := &signalRegistry{Registry: nopScriptRegistry{}, signal: runner}
	ctx := context.Background()
	if err := reg.Activate(ctx, scriptmcp.Version{Name: "strat", Slot: script.SlotStrategy}, scriptmcp.Activation{}); err != nil || runner.got.ID != "" {
		t.Fatalf("a strategy script must not reach the signal runner: %v %+v", err, runner.got)
	}
	act := scriptmcp.Activation{Symbols: []string{"BTC/USDT:USDT"}, Timeframes: []string{"1m"}, Account: "user2"}
	if err := reg.Activate(ctx, scriptmcp.Version{Name: "alert", Slot: script.SlotSignal, Hash: "h"}, act); err != nil {
		t.Fatal(err)
	}
	if runner.got.ID != "alert" || runner.got.Hash != "h" || !slices.Equal(runner.got.Pairs, act.Symbols) ||
		!slices.Equal(runner.got.TimeFrames, act.Timeframes) || runner.account != "user2" {
		t.Fatalf("runner got %+v account %q", runner.got, runner.account)
	}
	if err := reg.Disable(ctx, "alert"); err != nil || !slices.Equal(runner.disabled, []string{"alert"}) {
		t.Fatalf("disable: %v %v", err, runner.disabled)
	}
}
