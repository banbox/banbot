package opt

import (
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// PrepareData downloads and verifies the history the run needs, without replaying it. It is the runtime data plan
// of the run: the jobs of the configured policies are built exactly as Init builds them (pair selection, strategy
// jobs, the warm-up window of each timeframe, third-party series) with downloads allowed, then the pair refresh
// schedule of dynamic pair lists is walked so every pair that will be selected during the run has its data. No bar
// reaches a strategy.
func (b *BackTest) PrepareData() *errs.Error {
	if b == nil || b.BackTestLite == nil || b.dp == nil {
		return errs.NewMsg(core.ErrRunTime, "backtest data provider is required to prepare data")
	}
	b.dp.SetAllowDownload(true)
	if err := b.initRefreshCron(); err != nil {
		return err
	}
	if err := b.Init(); err != nil {
		return err
	}
	runRange := b.runTimeRange()
	deps := b.RuntimeDependencies()
	for b.nextRefresh > 0 && b.schedule != nil && runRange != nil && b.nextRefresh < runRange.EndMS {
		refreshMS := b.nextRefresh
		b.nextRefresh = b.schedule.Next(time.UnixMilli(refreshMS)).UnixMilli()
		b.SetTimeMS(refreshMS)
		if err := refreshPairJobs(b.dp, b.symbols, deps, false, false, nil); err != nil {
			return err
		}
		if _, err := b.syncThirdPartySeriesRange(); err != nil {
			return err
		}
	}
	return nil
}
