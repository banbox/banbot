package strat

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ta "github.com/banbox/banta"
)

func BenchmarkLiveStrategyInitBar(b *testing.B) {
	job := &StratJob{rt: &jobRuntime{core: core.NewStateWith(core.WithMode(core.ModeLive))},
		Env: &ta.BarEnv{},
		Ins: &orm.Instrument{Symbol: "fixture"},
	}
	job.Eng().InitBar(nil)
	b.ReportAllocs()
	for b.Loop() {
		job.Env.TimeStop += 60_000
		job.Eng().InitBar(nil)
	}
}
