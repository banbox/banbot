package strat

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

func BenchmarkLiveStrategyInitBar(b *testing.B) {
	job := &StratJob{
		Env:         &ta.BarEnv{},
		Ins:         &orm.Instrument{Symbol: "fixture"},
		runtimeCore: &core.State{LiveMode: true},
	}
	job.InitBar(nil)
	b.ReportAllocs()
	for b.Loop() {
		job.Env.TimeStop += 60_000
		job.InitBar(nil)
	}
}
