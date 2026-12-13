package fundamentals

import (
	"context"

	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/data"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
)

// finSyncWorkers bounds how many instruments are synced at once; the venue's own rate limit still applies.
const finSyncWorkers = 4

// FundamentalsDownloadAllowed reports whether the runtime may download fundamentals: the switches of the K-line
// history path apply (the runtime's NetDisable, and bt_no_kline_download in a back-test). A venue with its own
// NetDisable is skipped per instrument by EnsureFundamentals.
func FundamentalsDownloadAllowed(deps *data.RuntimeDeps) bool {
	if deps == nil {
		return false
	}
	if deps.Core != nil && deps.Core.NetDisabled() {
		return false
	}
	if cfg := deps.CfgView(); cfg != nil && cfg.BTNoKlineDownload && deps.IsBacktest() {
		return false
	}
	return true
}

// finSyncTarget is one instrument and the venue its fundamentals come from.
type finSyncTarget struct {
	ins      *orm.Instrument
	exchange banexg.Venue
}

// finSyncTargets resolves the data venue of each instrument's market and keeps the instruments whose venue
// serves fundamentals (the banexg.FundamentalsFetcher capability) and is online.
func finSyncTargets(deps *data.RuntimeDeps, instruments []*orm.Instrument) []finSyncTarget {
	seen := make(map[int32]bool, len(instruments))
	targets := make([]finSyncTarget, 0, len(instruments))
	for _, ins := range instruments {
		if ins == nil || ins.ID <= 0 || ins.Combined || seen[ins.ID] {
			continue
		}
		seen[ins.ID] = true
		exchange := deps.For(ins).Venue()
		if exchange == nil || !exgvenue.Supports[banexg.FundamentalsFetcher](exchange) || exchange.GetNetDisable() {
			continue
		}
		targets = append(targets, finSyncTarget{ins: ins, exchange: exchange})
	}
	return targets
}

// EnsureFundamentals brings the stored fundamentals of instruments up to date: each instrument is synced
// through the data venue of its market when that venue serves fundamentals and its statements are due
// (ormFin.SyncFundamentalsDue: at most once per ormFin.FinSyncIntervalMS per instrument, by the stored watermark).
// statements nil = all. nowMS is the wall-clock time of the sync. It returns how many instruments gained rows.
//
// It is best effort and never fails a run: nothing is downloaded when downloads are disabled
// (FundamentalsDownloadAllowed) or no venue serves fundamentals, and a failed sync is logged and repeated by the
// next call. It runs where fundamentals are needed (the first load of a run, the live schedule of
// FinScheduler, the fin-down tool), never on the bar download path.
func EnsureFundamentals(ctx context.Context, deps *data.RuntimeDeps, instruments []*orm.Instrument, statements []string, nowMS int64) int {
	return ensureFundamentals(ctx, deps, instruments, ormFin.FinSyncOptions{Statements: statements, NowMS: nowMS})
}

func ensureFundamentals(ctx context.Context, deps *data.RuntimeDeps, instruments []*orm.Instrument, opts ormFin.FinSyncOptions) int {
	if len(instruments) == 0 || !FundamentalsDownloadAllowed(deps) {
		return 0
	}
	storage := deps.Store()
	if storage == nil {
		return 0
	}
	targets := finSyncTargets(deps, instruments)
	if len(targets) == 0 {
		return 0
	}
	if ctx == nil {
		ctx = deps.Context()
	}
	var extended int
	var mu sync.Mutex
	jobs := make(chan finSyncTarget)
	var wg sync.WaitGroup
	for i := 0; i < min(finSyncWorkers, len(targets)); i++ {
		wg.Add(1)
		goroutine.Go(ctx, "fundamentals.ensureFundamentals", func() {
			defer wg.Done()
			sess, conn, err := storage.Conn(ctx)
			if err != nil {
				deps.Logger().Warn("sync fundamentals: no storage connection", zap.String("error", err.Short()))
				for range jobs {
				}
				return
			}
			defer conn.Release()
			for target := range jobs {
				if ctx.Err() != nil {
					continue
				}
				if ormFin.SyncFundamentalsDue(ctx, sess, target.exchange, target.ins, opts) {
					mu.Lock()
					extended++
					mu.Unlock()
				}
			}
		})
	}
	for _, target := range targets {
		jobs <- target
	}
	close(jobs)
	wg.Wait()
	return extended
}

// finDemandGroups groups demands that read the same statements, so each group is one EnsureFundamentals call.
func finDemandGroups(demands []series.FinDemand) map[string][]*orm.Instrument {
	groups := make(map[string][]*orm.Instrument)
	for _, d := range demands {
		if d.Ins == nil || len(d.Statements) == 0 {
			continue
		}
		statements := slices.Clone(d.Statements)
		sort.Strings(statements)
		key := strings.Join(statements, ",")
		groups[key] = append(groups[key], d.Ins)
	}
	return groups
}

// InstallFundamentals connects the strategy state of deps to the data layer, once per state: timelines are
// read from the runtime's storage, and before the state loads the fundamentals of instruments it has not read
// yet they are synced (EnsureFundamentals). In a live runtime the first such load also starts the FinScheduler
// that keeps them current. The providers call it when they are created; a runtime without fundamentals
// subscriptions never reaches the hook.
func InstallFundamentals(deps *data.RuntimeDeps) {
	if deps == nil || deps.Strategies == nil || deps.IsolatedSubscriptions || deps.Strategies.HasFinSync() {
		return
	}
	if storage := deps.Store(); storage != nil {
		deps.Strategies.SetFinLoader(series.FinStorageLoader(storage))
	}
	var startScheduler sync.Once
	deps.Strategies.SetFinSync(func(ctx context.Context, demands []series.FinDemand) {
		nowMS := btime.UTCStamp()
		for key, instruments := range finDemandGroups(demands) {
			EnsureFundamentals(ctx, deps, instruments, strings.Split(key, ","), nowMS)
		}
		if deps.IsLive() {
			startScheduler.Do(func() {
				goroutine.Go(deps.Context(), "fundamentals.InstallFundamentals", func() { NewFinScheduler(deps).Run(deps.Context()) })
			})
		}
	})
}
