package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

func BenchmarkLiveStrategyInitBar(b *testing.B) {
	job := jobWith(&strat.StratJob{
		Env: &ta.BarEnv{},
		Ins: &orm.Instrument{Symbol: "fixture"},
	}, strat.Runtime{Core: core.NewStateWith(core.WithMode(core.ModeLive))})
	Of(job).Eng().InitBar(nil)
	b.ReportAllocs()
	for b.Loop() {
		job.Env.TimeStop += 60_000
		Of(job).Eng().InitBar(nil)
	}
}
