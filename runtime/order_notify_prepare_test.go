package runtime

import (
	"github.com/banbox/banbot/rtenv"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	rpc "github.com/banbox/banbot/notify/channel"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// The real prepare path (no sink override) must not disable notifications when
// the rpc session starts cleanly.
func TestNotifierRealPrepareWithEmptySessionStaysEnabled(t *testing.T) {
	obsCore, logs := observer.New(zap.WarnLevel)
	rt := &Runtime{
		Env:           &rtenv.Env{Core: core.NewStateWith(core.WithLogger(zap.New(obsCore)))},
		Notifications: rpc.NewSession(nil, nil),
	}
	n := rt.Notifier()
	if n == nil {
		t.Fatal("notifier must exist for a runtime with a session")
	}
	t.Cleanup(n.Stop)
	if !n.Post(map[string]interface{}{"type": rpc.MsgTypeStatus, "status": "x"}) {
		t.Fatal("post dropped")
	}
	// run() executes prepare before draining the queue, so a completed flush
	// means prepare has finished.
	if !n.Flush(5 * time.Second) {
		t.Fatal("flush timed out")
	}
	for _, e := range logs.All() {
		t.Fatalf("unexpected warning %q %v (notifications were disabled by a start error)", e.Message, e.ContextMap())
	}
}
