package orders

import (
	"context"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// The direct exchange calls need no approval, so a paired key has a level floor and a budget of its own.
func TestPairedKeyExchangeCallsAreBounded(t *testing.T) {
	h := &Orders{}
	as := func(key string, level mcp.Level) context.Context {
		return op.WithPrincipal(context.Background(), op.Principal{KeyID: key, Level: level})
	}
	for name, calls := range map[string]int{"refresh_wallet": 6, "start_trade_download": 10} {
		for i := range calls {
			if err := h.limitKey(as("tk_a", mcp.Operate), name); err != nil {
				t.Fatalf("%s call %d: %v", name, i, err)
			}
		}
		if h.limitKey(as("tk_a", mcp.Operate), name) == nil {
			t.Fatalf("%s is not limited", name)
		}
		if err := h.limitKey(as("tk_b", mcp.Operate), name); err != nil {
			t.Fatalf("another key: %v", err)
		}
		if err := h.limitKey(as("", mcp.Read), name); err != nil {
			t.Fatalf("a person: %v", err)
		}
	}
	for _, name := range []string{"refresh_wallet", "start_trade_download", "get_trade_download"} {
		if h.limitKey(as("tk_c", mcp.Read), name) == nil {
			t.Fatalf("a read key may call %s", name)
		}
	}
}
