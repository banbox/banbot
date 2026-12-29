package advice

import (
	"errors"
	"testing"
	"time"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// The push is no MCP tool by its own declaration, not only because no registry lists it.
func TestPushIsNoTool(t *testing.T) {
	for _, o := range New(nil).PushOps() {
		if m := o.Meta(); !m.NoMCP || !m.NoStore || m.MaxBody != maxBody {
			t.Errorf("%+v", m)
		}
	}
}

func TestPushInterval(t *testing.T) {
	now := time.Unix(1000, 0)
	a := New(nil)
	a.now = func() time.Time { return now }
	for i, tc := range []struct {
		after time.Duration
		wait  int64
		first bool
	}{{0, 0, false}, {time.Second, 9000, true}, {time.Second, 8000, false}, {8 * time.Second, 0, false}, {time.Second, 9000, true}} {
		now = now.Add(tc.after)
		if wait, first := a.allowPush("a"); wait != tc.wait || first != tc.first {
			t.Errorf("%d: %d %v", i, wait, first)
		}
	}
	if wait, _ := a.allowPush("b"); wait != 0 {
		t.Error("another account waits")
	}
}

// The handler itself wants an administrator's own login: the role check before it lets callers without roles pass and
// does not look at how they logged in.
func TestPushChecksTheCallerItself(t *testing.T) {
	for name, p := range map[string]op.Principal{
		"API key of an administrator": {Account: "acc", Roles: map[string]string{"acc": "admin"}},
		"login of a trader":           {Account: "acc", Verified: true, Roles: map[string]string{"acc": "trade"}},
		"login without roles":         {Account: "acc", Verified: true},
		"administrator elsewhere":     {Account: "acc", Verified: true, Roles: map[string]string{"other": "admin"}},
	} {
		a := New(nil)
		// a caller that gets past the check meets a used interval
		a.pushed["acc"] = pushSlot{at: a.now(), noticed: true}
		_, err := a.push(op.WithPrincipal(t.Context(), p), "acc", pushIn{})
		var refusal *mcp.ToolError
		if !errors.As(err, &refusal) || refusal.Code != mcp.CodeForbidden {
			t.Errorf("%s: %v", name, err)
		}
	}
	a := New(nil)
	a.pushed["acc"] = pushSlot{at: a.now(), noticed: true}
	_, err := a.push(op.WithPrincipal(t.Context(), op.Principal{Account: "acc", Verified: true, Roles: map[string]string{"acc": "Admin"}}), "acc", pushIn{})
	var limited *mcp.ToolError
	if !errors.As(err, &limited) || limited.Code != mcp.CodeRateLimited {
		t.Errorf("an administrator: %v", err)
	}
}
