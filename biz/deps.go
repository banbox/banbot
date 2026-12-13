package biz

import (
	"context"
	"strings"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/notify"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/sched"
	"github.com/banbox/banexg/errs"
)

// RuntimeDeps is the mutable runtime state consumed directly by Trader.
// Each explicit trader owns its strategy, order, trading, market, and clock
// state. A trader without *RuntimeDeps has no state: its entry points fail.
type RuntimeDeps struct {
	// ExecBinding is the runtime's execution composition (local, shared account or Hub); its fields are
	// promoted (deps.SharedExecution, deps.HubOrderBridge, deps.SharedOrderBridge).
	ExecBinding
	// Env is the runtime's shared handles (Core, Clock, Config, Symbols, Storage, Markets).
	*rtenv.Env
	// Data is the data-side dependency set the runtime built from the same Env (see DataDeps).
	Data       *data.RuntimeDeps
	Market     *marketstate.MarketState
	Batch      *engine.BatchState
	Strategies *engine.State
	Orders     *ormo.OrderState
	Trading    *TradingState
	// Accounts is the execution-facing account book owned by the runtime root: the cloned account
	// configurations and the lock of their mutable fields (StakePctAmt). Trader, wallet and strategy state
	// share this pointer; Config remains immutable input.
	Accounts  *rtenv.AccountBook
	Catalog   *datasource.DataSourceCatalog
	Callbacks data.CallbackTracker
	// CorpActions reads the stored corporate actions of an instrument with ex time in [startMS, endMS); nil reads
	// Storage. The embedded Hub account uses it to catch up ex-dates that passed while the process was stopped.
	CorpActions func(ctx context.Context, sid int32, startMS, endMS int64) ([]*orm.CorpAction, error)
	Scheduler   sched.Scheduler
	// Notifications delivers runtime notifications (nil drops them). The runtime assembly injects the
	// rpc session; biz never imports rpc.
	Notifications notify.Notifier
	// ScriptCommands binds the script provider of the bot command table (nil: no bot commands).
	ScriptCommands notify.ScriptBinder
	// NotificationTester runs the settings-page delivery test of the configured channels (nil: unsupported).
	NotificationTester NotificationTester
	Dump               *orm.DumpSink
	DefaultAccount     string
	// Forker derives independent runtimes from this one (nil: the runtime cannot be forked).
	Forker Forker
}

// ConfigView returns the immutable configuration owned by this runtime. A
// nil result is intentional for an explicitly constructed runtime without a
// configuration; callers must not substitute the process-wide config there.
func (d *RuntimeDeps) ConfigView() *config.Config {
	if d == nil || d.Config == nil {
		return nil
	}
	return d.Config.View()
}

// StrictBacktest reports the execution policy bound to this runtime (false
// without runtime dependencies).
func (d *RuntimeDeps) StrictBacktest() bool {
	if d == nil {
		return false
	}
	cfg := d.ConfigView()
	return d.Core != nil && d.Core.IsBacktest() && cfg != nil && cfg.BTStrict
}

// OrderedBacktest reports whether this runtime is a backtest, in which every fill-relevant iteration uses a stable
// order regardless of `bt_strict` (see config.OrderedBacktest).
func (d *RuntimeDeps) OrderedBacktest() bool {
	if d == nil {
		return false
	}
	return d.Core != nil && d.Core.IsBacktest()
}

// StrictHistoricalReplay reports the legacy order-metric compatibility mode
// using only this runtime's configuration snapshot.
func (d *RuntimeDeps) StrictHistoricalReplay() bool {
	if d == nil {
		return false
	}
	cfg := d.ConfigView()
	return d.StrictBacktest() && cfg != nil && cfg.BTNoKlineDownload && cfg.HistoricalCoverage != nil
}

// AccountConfigs returns the execution accounts owned by this runtime.
func (d *RuntimeDeps) AccountConfigs() map[string]*config.AccountConfig {
	if d == nil {
		return nil
	}
	return d.Accounts.Map()
}

func ValidateTraderRuntimeDeps(deps *RuntimeDeps) *errs.Error {
	if err := ValidateRuntimeStateBindings(deps); err != nil {
		return err
	}
	missing := make([]string, 0, 6)
	if deps.Batch == nil {
		missing = append(missing, "batch state")
	}
	if deps.Trading == nil {
		missing = append(missing, "trading state")
	}
	if deps.Config == nil || deps.Config.View() == nil {
		missing = append(missing, "config")
	}
	if deps.Accounts == nil {
		missing = append(missing, "accounts")
	}
	if deps.Markets.Len() == 0 {
		missing = append(missing, "markets")
	}
	if deps.DefaultAccount == "" {
		missing = append(missing, "default account")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime trader requires %s", strings.Join(missing, ", "))
	}
	return nil
}

// requireRuntimeDeps is for explicit constructors that cannot return an
// error. A missing dependency is a composition error, so continuing would
// otherwise create a manager backed by an incomplete copy of RuntimeDeps.
func RequireRuntimeDeps(deps *RuntimeDeps) {
	if err := ValidateTraderRuntimeDeps(deps); err != nil {
		panic(err)
	}
}

func ValidateRuntimeStateBindings(deps *RuntimeDeps) *errs.Error {
	missing := make([]string, 0, 6)
	if deps.Core == nil {
		missing = append(missing, "core")
	}
	if deps.Clock == nil {
		missing = append(missing, "clock")
	}
	if deps.Market == nil || deps.Market.Prices == nil {
		missing = append(missing, "market prices")
	}
	if deps.Strategies == nil {
		missing = append(missing, "strategy state")
	}
	if deps.Orders == nil {
		missing = append(missing, "order state")
	}
	if deps.Symbols == nil {
		missing = append(missing, "symbol state")
	}
	if len(missing) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "runtime state binding requires %s", strings.Join(missing, ", "))
	}
	return nil
}

// onRuntimeVenue reports whether a venue of the runtime's markets lists the instrument. A runtime without
// markets has no venue to check against.
func (d *RuntimeDeps) OnRuntimeVenue(exs *orm.Instrument) bool {
	if d == nil || d.Symbols == nil || d.Markets.Len() == 0 {
		return true
	}
	for _, venue := range d.Markets.Venues() {
		if d.Symbols.OnVenue(exs, venue.ID) {
			return true
		}
	}
	return false
}

// outsideMarkets reports whether an instrument with a market type belongs to no market of the runtime: it is
// reference data (never traded, never part of back-test accounting).
func (d *RuntimeDeps) OutsideMarkets(exs *orm.Instrument) bool {
	if d == nil || d.Symbols == nil || exs == nil || exs.Kind == "" || d.Symbols.Markets().Len() == 0 {
		return false
	}
	return d.Symbols.MarketOf(exs) == nil
}
