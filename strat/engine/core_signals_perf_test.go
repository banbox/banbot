package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
)

// The live callback hand-off into the order manager, with no recorder bound.
func BenchmarkCoreSignalsLiveRequests(b *testing.B) {
	state := NewState()
	job := &strat.StratJob{}
	Of(job).BindRuntimeState(state, core.NewStateWith(core.WithMode(core.ModeLive)), nil)
	entry := &strat.EnterReq{Tag: "benchmark"}
	exit := &strat.ExitReq{Tag: "benchmark"}
	job.Entrys = make([]*strat.EnterReq, 0, 1)
	job.Exits = make([]*strat.ExitReq, 0, 1)
	for b.Loop() {
		if !Of(job).Eng().EnqueueEntry(entry) || !Of(job).Eng().EnqueueExit(exit) {
			b.Fatal("request rejected")
		}
		entries, exits := Of(job).DrainOrderRequests()
		job.Entrys = entries[:0]
		job.Exits = exits[:0]
		job.OrderNum = 0
	}
}
