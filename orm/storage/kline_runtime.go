package storage

import (
	"context"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// KlineRuntimeOptions contains the low-frequency policy needed by K-line
// loading. Explicit runners bind it once from their Runtime state; the bar
// processing path only reads these concrete fields.
type KlineRuntimeOptions struct {
	Backtest           bool
	Live               bool
	StrictReplay       bool
	NoDownload         bool
	NetDisable         bool
	HistoricalCoverage *config.HistoricalCoverageConfig
	TimeRangeEndMS     int64
	ConcurNum          int
	NowMS              int64
	// ClockValid distinguishes an instance clock from a caller-supplied
	// timestamp. Explicit ORM operations must not treat a zero/missing clock as
	// Unix epoch data or silently borrow the process clock.
	ClockValid bool
	Storage    *Storage
	Sleep      func(time.Duration) bool
	// DownloadContext is the task context of downloads: NewKlineRuntimeOptions binds the runtime core's context;
	// callers without a core may set their own.
	DownloadContext context.Context
	// OnWriteRecords can run on several workers and reports accepted base rows, including partial batches.
	OnWriteRecords func(int64)
}

// NewKlineRuntimeOptions binds K-line policy from explicit runtime fields.
func NewKlineRuntimeOptions(runtimeCore *core.State, cfg *config.Config, nowMS int64, storage *Storage) KlineRuntimeOptions {
	options := KlineRuntimeOptions{
		Storage:    storage,
		NowMS:      nowMS,
		ClockValid: nowMS > 0,
		ConcurNum:  2,
	}
	if runtimeCore != nil {
		options.Backtest = runtimeCore.IsBacktest()
		options.Live = runtimeCore.IsLive()
		options.NetDisable = runtimeCore.NetDisabled()
		if runtimeCore.ConcurNum() > 0 {
			options.ConcurNum = runtimeCore.ConcurNum()
		}
		options.Sleep = runtimeCore.Sleep
		// downloads and reads of this runtime end with it
		options.DownloadContext = runtimeCore.Context()
	}
	if cfg != nil {
		options.NoDownload = cfg.BTNoKlineDownload
		options.HistoricalCoverage = cfg.HistoricalCoverage
		options.StrictReplay = runtimeCore != nil && runtimeCore.IsBacktest() && cfg.BTStrict &&
			cfg.BTNoKlineDownload && cfg.HistoricalCoverage != nil
		options.TimeRangeEndMS = TimeRangeEnd(cfg.TimeRange)
		if cfg.ConcurNum > 0 && runtimeCore == nil {
			options.ConcurNum = cfg.ConcurNum
		}
	}
	return options
}

func TimeRangeEnd(timeRange *config.TimeTuple) int64 {
	if timeRange == nil {
		return 0
	}
	return timeRange.EndMS
}

func (o KlineRuntimeOptions) AllowDownload() bool {
	return !o.Backtest || !o.NoDownload
}

func ValidateKlineRuntimeOptions(options KlineRuntimeOptions) *errs.Error {
	if !options.ClockValid || options.NowMS <= 0 {
		return errs.NewMsg(core.ErrBadConfig, "explicit K-line runtime requires a runtime clock")
	}
	return nil
}

func (o KlineRuntimeOptions) Now() int64 {
	return o.NowMS
}

// DownloadNow is the time up to which a venue has closed bars to serve. The clock of a backtest stands at the replayed
// moment, which says nothing about what can be downloaded: the replay needs the bars ahead of it.
func (o KlineRuntimeOptions) DownloadNow() int64 {
	if o.Backtest {
		return max(o.NowMS, btime.UTCStamp())
	}
	return o.NowMS
}

func (o KlineRuntimeOptions) StrictHistoricalReplay() bool {
	return o.StrictReplay && o.HistoricalCoverage != nil
}

func (o KlineRuntimeOptions) Concurrency() int {
	if o.ConcurNum > 0 {
		return o.ConcurNum
	}
	return 2
}

func (o KlineRuntimeOptions) Pause(delay time.Duration) bool {
	if o.Sleep != nil {
		return o.Sleep(delay)
	}
	time.Sleep(delay)
	return true
}
