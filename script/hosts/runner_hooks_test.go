package hosts

import (
	"testing"

	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/script"
)

func TestRunnerSlotNamesMatchScript(t *testing.T) {
	if runner.ScriptSlotEntryFilter != string(script.SlotEntryFilter) || runner.ScriptSlotPortfolio != string(script.SlotPortfolio) {
		t.Fatalf("runner slot names drifted from script: %q %q", runner.ScriptSlotEntryFilter, runner.ScriptSlotPortfolio)
	}
}

func TestRunnerScriptRefCallsPure(t *testing.T) {
	prog, err := script.Compile("gate", `const meta={name:'gate',slot:'entry_filter'};
function allow(ctx){ return ctx.ok === true; }`, script.SlotEntryFilter)
	if err != nil {
		t.Fatal(err)
	}
	ref := RunnerScriptRef(prog)
	if ref.Slot != runner.ScriptSlotEntryFilter || ref.Hash == "" || ref.Caller == nil {
		t.Fatalf("ref = %+v", ref)
	}
	out, err := ref.Caller.CallPure(t.Context(), runner.ScriptCall{Slot: ref.Slot, Input: map[string]any{"ok": true}, AsOfMS: 1, Seed: 1})
	if err != nil || out != true {
		t.Fatalf("out=%v err=%v", out, err)
	}
}
