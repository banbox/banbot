package series

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	ormStorage "github.com/banbox/banbot/orm/storage"
)

// hcEnv is the replay runtime of one coverage test: run mode, network switch and configuration. Its options
// follow the configuration the way a run derives them (strict replay = back-test + bt_strict +
// bt_no_kline_download); tests change the fields between calls.
type hcEnv struct {
	t          *testing.T
	Backtest   bool
	NetDisable bool
	Cfg        config.Config
}

func NewHCEnv(t *testing.T, backtest bool, cfg config.Config) *hcEnv {
	return &hcEnv{t: t, Backtest: backtest, Cfg: cfg}
}

func (e *hcEnv) Opts() ormStorage.KlineRuntimeOptions {
	return ormStorage.KlineRuntimeOptions{
		Backtest:           e.Backtest,
		StrictReplay:       e.Backtest && e.Cfg.BTStrict && e.Cfg.BTNoKlineDownload,
		NoDownload:         e.Cfg.BTNoKlineDownload,
		NetDisable:         e.NetDisable,
		HistoricalCoverage: e.Cfg.HistoricalCoverage,
		TimeRangeEndMS:     ormStorage.TimeRangeEnd(e.Cfg.TimeRange),
		ConcurNum:          2,
		NowMS:              orm.HcTestNowMS,
		ClockValid:         true,
	}
}

func (e *hcEnv) cov() coverageQueryOptions { return coverageQueryOptionsFromKline(e.Opts()) }

// queries is a database-less query handle bound to the current options.
func (e *hcEnv) Queries() *ormStorage.Queries {
	storage := ormStorage.TestStorage(e.t, false)
	return storage.NewQueries(nil).WithKlineRuntimeOptions(e.Opts()).WithExchange(&orm.KlineSyncFactoryExchange{})
}
