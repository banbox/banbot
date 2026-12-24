package advice

import (
	"testing"
	"time"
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
