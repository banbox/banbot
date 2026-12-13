package storagetest

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// HCEnv is the replay runtime of one coverage test: run mode, network switch and configuration. Its options
// follow the configuration the way a run derives them (strict replay = back-test + bt_strict +
// bt_no_kline_download); tests change the fields between calls.
type HCEnv struct {
	t          *testing.T
	Backtest   bool
	NetDisable bool
	Cfg        config.Config
}

func NewHCEnv(t *testing.T, backtest bool, cfg config.Config) *HCEnv {
	return &HCEnv{t: t, Backtest: backtest, Cfg: cfg}
}

func (e *HCEnv) Opts() storage.KlineRuntimeOptions {
	return storage.KlineRuntimeOptions{
		Backtest:           e.Backtest,
		StrictReplay:       e.Backtest && e.Cfg.BTStrict && e.Cfg.BTNoKlineDownload,
		NoDownload:         e.Cfg.BTNoKlineDownload,
		NetDisable:         e.NetDisable,
		HistoricalCoverage: e.Cfg.HistoricalCoverage,
		TimeRangeEndMS:     storage.TimeRangeEnd(e.Cfg.TimeRange),
		ConcurNum:          2,
		NowMS:              ormtest.HcTestNowMS,
		ClockValid:         true,
	}
}

// queries is a database-less query handle bound to the current options.
func (e *HCEnv) Queries() *storage.Queries {
	st := TestStorage(e.t, false)
	return st.NewQueries(nil).WithKlineRuntimeOptions(e.Opts()).WithExchange(&ormtest.KlineSyncFactoryExchange{})
}
