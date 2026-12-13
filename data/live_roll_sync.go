package data

import (
	"context"

	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

// Daily roll-table sync of a live continuous instrument.
//
// The roll table is derived from the daily bars of ALL contracts of the product (orm.SyncRollTable, the very
// function the back-test and the download hook use), so the live driver only decides when it may run: after the
// last session of trading day D closed, plus rollSyncDelayMS for the venue to publish the daily bars, and once the
// daily bar of D is stored for every contract that traded. The provider watches only the contracts in effect, so
// the others' daily bars are downloaded here (the same download the spider does for a watched contract). A
// contract whose daily bar the venue does not return after a successful download did not trade that day and is
// accepted as absent. At the deadline (the next open) the sync runs with what is there and says which contracts
// were missing: a contract's missing bar can only delay a lead switch, never invent one.
//
// Restart safety needs no state: SyncRollTable writes nothing when the stored table already holds what the data
// derives, a table point is only ever appended, and the first tick after a start runs the sync for the newest
// closed day again.

// rollSyncDelayMS is how long after the close of a trading day the venue's daily bars are awaited.
const rollSyncDelayMS = int64(10 * 60_000)

// syncRollTables runs the sync of every route whose latest closed trading day was not synced yet.
func (p *LiveProvider) syncRollTables() {
	for _, route := range p.cont.snapshot() {
		syncRoute(p.deps, route, p.deps.timeMS())
	}
}

// catchUpRollTable runs the sync of a continuous instrument once, before its feeder warms up, so that an instrument
// whose table lags the stored daily bars (the process was down over a close) starts from the right table.
func catchUpRollTable(deps *RuntimeDeps, cont *orm.Instrument) {
	if deps == nil || deps.Symbols == nil || cont == nil || !cont.Combined || !deps.isLive() {
		return
	}
	syncRoute(deps, &contRoute{cont: cont}, deps.timeMS())
}

func syncRoute(deps *RuntimeDeps, route *contRoute, nowMS int64) {
	cont := route.cont
	rule := deps.Symbols.RollRuleOf(cont)
	day, ok := download.LastClosedRollDay(cont.Calendar(), nowMS, rollSyncDelayMS)
	if !ok || day.Date == route.syncedDay {
		return
	}
	sess, conn, err := deps.conn()
	if err != nil {
		deps.logger().Warn("roll sync: no storage connection", zap.String("pair", cont.Symbol), zap.Error(err))
		return
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(deps.Symbols)
	ctx := deps.context()
	gaps, gapErr := download.On(sess).RollInputGaps(ctx, cont, day.LabelMS)
	if gapErr != nil {
		deps.logger().Warn("roll sync: check the daily bars fail", zap.String("pair", cont.Symbol), zap.Error(gapErr))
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
		deps.logger().Warn("roll sync: running without the daily bar of contracts", zap.String("pair", cont.Symbol),
			zap.Int32("day", day.Date), zap.Strings("missing", missing))
	}
	res, syncErr := syncRollTable(ctx, deps, sess, cont, rule)
	if syncErr != nil {
		deps.logger().Warn("roll sync fail", zap.String("pair", cont.Symbol), zap.String("err", syncErr.Short()))
		return
	}
	route.syncedDay = day.Date
	if len(res.Added) > 0 {
		deps.logger().Info("roll table extended", zap.String("pair", cont.Symbol), zap.Int("added", len(res.Added)),
			zap.Int32("day", day.Date))
	}
}

// syncRollTable runs the sync the rule of cont names: the local derivation, or for the venue rule the main
// contract of the market's data venue (a venue that cannot list a contract chain is an error, the sync is retried).
func syncRollTable(ctx context.Context, deps *RuntimeDeps, sess *storage.Queries, cont *orm.Instrument, rule orm.RollRule) (*download.RollSyncResult, *errs.Error) {
	if kind, _ := orm.ParseRollKind(rule.Kind); kind != orm.RollKindVenue {
		return download.On(sess).SyncRollTable(ctx, cont, rule)
	}
	scoped := deps.For(cont)
	fetcher, err := exg.Require[banexg.ContractChainFetcher](scoped.exchange())
	if err != nil {
		return nil, errs.NewMsg(err.Code, "roll rule venue of %s: %s", cont.Symbol, err.Message())
	}
	return download.On(sess).SyncRollTableFromVenue(ctx, cont, fetcher, deps.marketOf(cont).Params(nil))
}

// downloadRollDay fetches the daily bar of the trading day for a contract the provider does not have it for, and
// reports whether the contract is settled for that day: its bar is stored, or the venue answered and has none (the
// contract did not trade).
func downloadRollDay(deps *RuntimeDeps, sess *storage.Queries, ins *orm.Instrument, day download.RollDay) bool {
	exchange := deps.For(ins).exchange()
	if exchange == nil {
		return false
	}
	if _, err := download.On(sess).DownOHLCV2DB(exchange, ins, "1d", day.LabelMS, day.CloseMS, nil); err != nil {
		deps.logger().Warn("roll sync: download the daily bar fail", zap.String("pair", ins.Symbol), zap.Int32("day", day.Date), zap.Error(err))
		return false
	}
	return true
}
