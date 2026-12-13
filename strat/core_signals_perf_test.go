package strat

import (
	"testing"

	"github.com/banbox/banbot/core"
)

// The live callback hand-off into the order manager, with no recorder bound.
func BenchmarkCoreSignalsLiveRequests(b *testing.B) {
	state := NewState()
	job := &StratJob{}
	job.Eng().BindRuntimeState(state, core.NewStateWith(core.WithMode(core.ModeLive)), nil)
	entry := &EnterReq{Tag: "benchmark"}
	exit := &ExitReq{Tag: "benchmark"}
	job.Entrys = make([]*EnterReq, 0, 1)
	job.Exits = make([]*ExitReq, 0, 1)
	for b.Loop() {
		if !job.enqueueEntry(entry) || !job.enqueueExit(exit) {
			b.Fatal("request rejected")
		}
		entries, exits := job.Eng().DrainOrderRequests()
		job.Entrys = entries[:0]
		job.Exits = exits[:0]
		job.OrderNum = 0
	}
}
