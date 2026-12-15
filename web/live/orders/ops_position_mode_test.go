package orders

import (
	"errors"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
)

// A refused switch reaches the Dashboard as a typed ToolError whose Details["reason"] says why: positions/orders,
// permission, or an unsupported venue; anything else is a venue refusal.
func TestPositionModeRefusalsAreTyped(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantCode   string
		wantReason string
	}{
		{"ledger holds a position", account.ErrPositionModeBusy, mcp.CodeConflict, ModeReasonBusy},
		{"venue refuses with positions", errs.NewMsg(errs.CodePositionModeConflict, "-4068"), mcp.CodeConflict, ModeReasonBusy},
		{"key has no permission", errs.NewMsg(errs.CodeForbidden, "no permission"), mcp.CodeForbidden, ModeReasonPermission},
		{"account restricted", errs.NewMsg(errs.CodeAccountRestricted, "restricted"), mcp.CodeForbidden, ModeReasonPermission},
		{"no setter", errs.NewMsg(errs.CodeNotSupport, "no"), mcp.CodeConflict, ModeReasonUnsupported},
		{"no adapter controller", account.ErrPositionModeUnsupported, mcp.CodeConflict, ModeReasonUnsupported},
		{"other venue failure", errs.NewMsg(errs.CodeRunTime, "boom"), mcp.CodeUnavailable, ModeReasonVenueRefused},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			failure := positionModeFailure(c.err)
			if failure == nil {
				t.Fatal("no failure")
			}
			var tool *mcp.ToolError
			if !errors.As(typedModeError(failure), &tool) {
				t.Fatalf("not a ToolError: %v", failure)
			}
			details, _ := tool.Details.(map[string]string)
			if tool.Code != c.wantCode || details["reason"] != c.wantReason {
				t.Fatalf("code %q reason %q, want %q %q", tool.Code, details["reason"], c.wantCode, c.wantReason)
			}
		})
	}
	if positionModeFailure(nil) != nil {
		t.Fatal("a nil error must stay nil")
	}
}
