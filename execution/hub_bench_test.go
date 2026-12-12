package execution

import (
	"context"
	"testing"
)

// Hub call cost per path: the in-process port (direct call on deep copies) and the Unix socket.
func benchHubCalls(b *testing.B, pick func(h *portHub) HubPort) {
	h := newPortHub(b, nil)
	port := pick(h)
	ctx := context.Background()
	b.Run("snapshot", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := port.Snapshot(ctx, h.key); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("quote", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := port.VisibleQuote(ctx, h.key, "BTC"); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("command", func(b *testing.B) {
		// a stale writer sequence: refused by the owner's order check, the full request/failure path
		command := PendingCommand{ID: "bench", Strategy: "a", Lot: "missing", Action: PendingCancelEntry, StrategyEpoch: 1, StrategySequence: 1}
		b.ReportAllocs()
		for b.Loop() {
			_, _ = port.ApplyPendingCommand(ctx, h.key, command)
		}
	})
}

func BenchmarkHubLocalPort(b *testing.B) {
	benchHubCalls(b, func(h *portHub) HubPort { return h.local })
}
func BenchmarkHubSocket(b *testing.B) { benchHubCalls(b, func(h *portHub) HubPort { return h.socket }) }
