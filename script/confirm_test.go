package script

import (
	"slices"
	"strings"
	"testing"
)

func TestConfirmTable(t *testing.T) {
	caps := func(c ...Capability) []Capability { return c }
	ro := caps(CapDataRead, CapQuery, CapNotify, CapUI, CapKV)
	cases := []struct {
		name      string
		op        Operation
		required  bool
		blocked   bool
		reasonSub string
		hintSub   string
	}{
		{"put never", Operation{Kind: OpPut, Slot: SlotStrategy, Capabilities: caps(CapTrade), LiveAccount: true}, false, false, "", ""},
		{"research activate", Operation{Kind: OpActivate, Slot: SlotResearch, Capabilities: ro}, false, false, "", ""},
		{"ui rollback", Operation{Kind: OpRollback, Slot: SlotUI, Capabilities: ro}, false, false, "", ""},
		{"research disable", Operation{Kind: OpDisable, Slot: SlotResearch}, false, false, "", ""},
		{"signal notify only", Operation{Kind: OpActivate, Slot: SlotSignal, Capabilities: caps(CapNotify, CapDataRead)}, false, false, "", "写审计"},
		{"signal live notify", Operation{Kind: OpActivate, Slot: SlotSignal, LiveAccount: true, Capabilities: caps(CapNotify)}, false, false, "", "写审计"},
		{"signal trade dry", Operation{Kind: OpActivate, Slot: SlotSignal, DryRunEnv: true, Capabilities: caps(CapTrade)}, true, false, "trade", ""},
		{"signal trade no env", Operation{Kind: OpActivate, Slot: SlotSignal, Capabilities: caps(CapTrade)}, true, false, "trade", ""},
		{"signal trade live", Operation{Kind: OpActivate, Slot: SlotSignal, LiveAccount: true, Capabilities: caps(CapTrade)}, true, true, "trade", ""},
		{"rollback trade live", Operation{Kind: OpRollback, Slot: SlotSignal, LiveAccount: true, Capabilities: caps(CapTrade)}, true, true, "", ""},
		{"disable trade live not blocked", Operation{Kind: OpDisable, Slot: SlotSignal, LiveAccount: true, Capabilities: caps(CapTrade)}, true, false, "", ""},
		{"strategy always", Operation{Kind: OpActivate, Slot: SlotStrategy}, true, false, "strategy", "diff"},
		{"strategy disable", Operation{Kind: OpDisable, Slot: SlotStrategy}, true, false, "strategy", ""},
		{"strategy dry trade", Operation{Kind: OpActivate, Slot: SlotStrategy, DryRunEnv: true, Capabilities: caps(CapTrade)}, true, false, "", ""},
		{"strategy live trade", Operation{Kind: OpActivate, Slot: SlotStrategy, LiveAccount: true, Capabilities: caps(CapTrade)}, true, true, "", ""},
		{"filter paper", Operation{Kind: OpActivate, Slot: SlotFilter, DryRunEnv: true, Capabilities: caps(CapDataRead)}, false, false, "", ""},
		{"filter live", Operation{Kind: OpActivate, Slot: SlotFilter, LiveAccount: true, Capabilities: caps(CapDataRead)}, true, false, "实盘", ""},
		{"replacing strategy", Operation{Kind: OpActivate, Slot: SlotStrategy, Replacing: true}, true, false, "替换", "diff"},
		{"replacing research", Operation{Kind: OpActivate, Slot: SlotResearch, Replacing: true, Capabilities: ro}, false, false, "", ""},
		{"replacing trade signal", Operation{Kind: OpActivate, Slot: SlotSignal, Replacing: true, Capabilities: caps(CapTrade), DryRunEnv: true}, true, false, "替换", "diff"},
		{"run_effects notify", Operation{Kind: OpRunEffects, Slot: SlotSignal, Capabilities: caps(CapNotify)}, false, false, "", ""},
		{"run_effects trade", Operation{Kind: OpRunEffects, Slot: SlotSignal, Capabilities: caps(CapTrade), DryRunEnv: true}, true, false, "run_effects", ""},
		{"run_effects trade live", Operation{Kind: OpRunEffects, Slot: SlotSignal, Capabilities: caps(CapTrade), LiveAccount: true}, true, true, "", ""},
		{"signal trade live preauthorized", Operation{Kind: OpActivate, Slot: SlotSignal, LiveAccount: true, PreAuthorized: true, PreAuthSummary: "r1", Capabilities: caps(CapTrade)}, true, false, "预授权", "预授权规则：r1"},
		{"rollback trade live preauthorized", Operation{Kind: OpRollback, Slot: SlotSignal, LiveAccount: true, PreAuthorized: true, Capabilities: caps(CapTrade)}, true, false, "", "carrier"},
		{"run_effects trade live preauthorized", Operation{Kind: OpRunEffects, Slot: SlotSignal, LiveAccount: true, PreAuthorized: true, Capabilities: caps(CapTrade)}, true, false, "run_effects", ""},
		{"strategy live trade preauthorized", Operation{Kind: OpActivate, Slot: SlotStrategy, LiveAccount: true, PreAuthorized: true, Capabilities: caps(CapTrade)}, true, false, "strategy", ""},
		{"preauth ignored off live", Operation{Kind: OpActivate, Slot: SlotSignal, DryRunEnv: true, PreAuthorized: true, Capabilities: caps(CapTrade)}, true, false, "trade", ""},
		{"net", Operation{Kind: OpActivate, Slot: SlotResearch, Capabilities: caps(CapNet)}, true, false, "net", ""},
		{"unknown op", Operation{Kind: "wat"}, true, false, "未知", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := Confirm(c.op)
			if d.Required != c.required || d.Blocked != c.blocked {
				t.Fatalf("required=%v blocked=%v: %+v", d.Required, d.Blocked, d)
			}
			if c.blocked && d.BlockedWhy != blockedLiveTrade {
				t.Fatalf("why: %q", d.BlockedWhy)
			}
			if c.reasonSub != "" && !strings.Contains(strings.Join(d.Reasons, "|"), c.reasonSub) {
				t.Fatalf("reasons %v lack %q", d.Reasons, c.reasonSub)
			}
			if c.hintSub != "" && !strings.Contains(strings.Join(d.PreviewHints, "|"), c.hintSub) {
				t.Fatalf("hints %v lack %q", d.PreviewHints, c.hintSub)
			}
			if c.op.Kind != OpPut && len(d.PreviewHints) == 0 {
				t.Fatal("non-put decisions must say what to preview")
			}
			if d.Required && len(d.Reasons) == 0 && !d.Blocked {
				t.Fatal("required without reasons")
			}
		})
	}
}

func TestConfirmCodes(t *testing.T) {
	caps := func(cs ...Capability) []Capability { return cs }
	cases := []struct {
		name    string
		op      Operation
		reasons []string
		blocked string
		hint    string
	}{
		{"strategy replacing", Operation{Kind: OpActivate, Slot: SlotStrategy, Replacing: true}, []string{"strategy_affects_orders", "replaces_active"}, "", "show_diff"},
		{"dry trade", Operation{Kind: OpActivate, Slot: SlotSignal, DryRunEnv: true, Capabilities: caps(CapTrade)}, []string{"has_trade_capability", "dry_run_trade_needs_confirm"}, "", "show_diff"},
		{"live blocked", Operation{Kind: OpActivate, Slot: SlotSignal, LiveAccount: true, Capabilities: caps(CapTrade)}, []string{"has_trade_capability"}, "live_trade_blocked", ""},
		{"preauth", Operation{Kind: OpActivate, Slot: SlotSignal, LiveAccount: true, PreAuthorized: true, Capabilities: caps(CapTrade)}, []string{"has_trade_capability", "live_trade_preauthorized"}, "", "preauth_rule_id"},
		{"notify", Operation{Kind: OpActivate, Slot: SlotSignal, Capabilities: caps(CapNotify)}, nil, "", "signal_notify_audit"},
		{"unknown", Operation{Kind: "wat"}, []string{"unknown_operation"}, "", "script_hash"},
	}
	for _, c := range cases {
		d := Confirm(c.op)
		if strings.Join(d.ReasonCodes, ",") != strings.Join(c.reasons, ",") || len(d.ReasonCodes) != len(d.Reasons) {
			t.Fatalf("%s: codes %v reasons %v", c.name, d.ReasonCodes, d.Reasons)
		}
		if d.BlockedCode != c.blocked || len(d.HintCodes) != len(d.PreviewHints) {
			t.Fatalf("%s: blocked %q hints %v/%v", c.name, d.BlockedCode, d.HintCodes, d.PreviewHints)
		}
		if c.hint != "" && !slices.Contains(d.HintCodes, c.hint) {
			t.Fatalf("%s: hint codes %v lack %s", c.name, d.HintCodes, c.hint)
		}
	}
}
