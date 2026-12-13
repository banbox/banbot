package live

import (
	"context"

	"github.com/banbox/banbot/orm/catalog"

	"github.com/banbox/banbot/data"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormDownload "github.com/banbox/banbot/orm/download"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// rollSyncDelayMS is how long after the close of a trading day the venue's daily bars are awaited.
const rollSyncDelayMS = int64(10 * 60_000)

// syncRollTables runs the sync of every route whose latest closed trading day was not synced yet.
func (p *LiveProvider) syncRollTables() {
	for _, route := range p.cont.snapshot() {
		syncRoute(p.Deps, route, p.Deps.TimeMS())
	}
}

// catchUpRollTable runs the sync of a continuous instrument once, before its feeder warms up, so that an instrument
// whose table lags the stored daily bars (the process was down over a close) starts from the right table.
func catchUpRollTable(deps *data.RuntimeDeps, cont *orm.Instrument) {
	if deps == nil || deps.Symbols == nil || cont == nil || !cont.Combined || !deps.IsLive() {
		return
	}
	syncRoute(deps, &contRoute{cont: cont}, deps.TimeMS())
}

func syncRoute(deps *data.RuntimeDeps, route *contRoute, nowMS int64) {
	cont := route.cont
	rule := deps.Symbols.RollRuleOf(cont)
	day, ok := ormDownload.LastClosedRollDay(cont.Calendar(), nowMS, rollSyncDelayMS)
	if !ok || day.Date == route.syncedDay {
		return
	}
	sess, conn, err := deps.Conn()
	if err != nil {
		deps.Logger().Warn("roll sync: no storage connection", zap.String("pair", cont.Symbol), zap.Error(err))
		return
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(deps.Symbols)
	ctx := deps.Context()
	gaps, gapErr := ormDownload.On(sess).RollInputGaps(ctx, cont, day.LabelMS)
	if gapErr != nil {
		deps.Logger().Warn("roll sync: check the daily bars fail", zap.String("pair", cont.Symbol), zap.Error(gapErr))
		return
	}
	deadline := nowMS
	if cal := cont.Calendar(); cal != nil {
		if open, found := cal.NextOpen(day.CloseMS); found {
			deadline = open - 60_000
		} else {
			deadline = day.CloseMS + 24*3600_000
		}
	}
	var missing []string
	for _, ins := range gaps {
		if !downloadRollDay(deps, sess, ins, day) {
			missing = append(missing, ins.Symbol)
		}
	}
	if len(missing) > 0 && nowMS < deadline {
		return // wait for the next tick
	}
	if len(missing) > 0 {
		deps.Logger().Warn("roll sync: running without the daily bar of contracts", zap.String("pair", cont.Symbol),
			zap.Int32("day", day.Date), zap.Strings("missing", missing))
	}
	res, syncErr := syncRollTable(ctx, deps, sess, cont, rule)
	if syncErr != nil {
		deps.Logger().Warn("roll sync fail", zap.String("pair", cont.Symbol), zap.String("error", syncErr.Short()))
		return
	}
	route.syncedDay = day.Date
	if len(res.Added) > 0 {
		deps.Logger().Info("roll table extended", zap.String("pair", cont.Symbol), zap.Int("added", len(res.Added)),
			zap.Int32("day", day.Date))
	}
}

// syncRollTable runs the sync the rule of cont names: the local derivation, or for the venue rule the main
// contract of the market's data venue (a venue that cannot list a contract chain is an error, the sync is retried).
func syncRollTable(ctx context.Context, deps *data.RuntimeDeps, sess *ormStorage.Queries, cont *orm.Instrument, rule orm.RollRule) (*ormDownload.RollSyncResult, *errs.Error) {
	if kind, _ := orm.ParseRollKind(rule.Kind); kind != orm.RollKindVenue {
		return ormDownload.On(sess).SyncRollTable(ctx, cont, rule)
	}
	scoped := deps.For(cont)
	fetcher, err := exgvenue.Require[banexg.ContractChainFetcher](scoped.Venue())
	if err != nil {
		return nil, errs.NewMsg(err.Code, "roll rule venue of %s: %s", cont.Symbol, err.Message())
	}
	return ormDownload.On(sess).SyncRollTableFromVenue(ctx, cont, fetcher, deps.ServingMarket(cont).Params(nil))
}

// downloadRollDay fetches the daily bar of the trading day for a contract the provider does not have it for, and
// reports whether the contract is settled for that day: its bar is stored, or the venue answered and has none (the
// contract did not trade).
func downloadRollDay(deps *data.RuntimeDeps, sess *ormStorage.Queries, ins *orm.Instrument, day ormDownload.RollDay) bool {
	exchange := deps.For(ins).Venue()
	if exchange == nil {
		return false
	}
	if _, err := ormDownload.On(sess).DownOHLCV2DB(exchange, ins, "1d", day.LabelMS, day.CloseMS, nil); err != nil {
		deps.Logger().Warn("roll sync: download the daily bar fail", zap.String("pair", ins.Symbol), zap.Int32("day", day.Date), zap.Error(err))
		return false
	}
	return true
}
