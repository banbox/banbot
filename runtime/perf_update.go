package runtime

import (
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormo"
	"go.uber.org/zap"
)

// Strategy performance (strat_perf) on execution-backed runtimes.
//
// The in-process order manager recomputes a job's score with
// strat.CalcJobScores after every finished order, reading the job's
// last max_od_num closed orders from OrderState.HistoricalOrders(). The
// execution-backed managers never populate that history, so closed orders are
// kept here: a bounded per-job ring fed from the manager order callback. The
// scoring itself is the unchanged function, run against a private
// OrderState holding exactly the ring.
//
// Everything is inert unless strat_perf is enabled for the closed order's job:
// no tracker, goroutine, ring or database read exists before then. The callback
// only clones the order and enqueues it; one worker computes, so the managers'
// locks and order path never wait for scoring.

const (
	perfQueueSize = 256
	// perfDefaultRing bounds a job's history when max_od_num is not positive
	// (unlimited in the in-process order manager).
	perfDefaultRing = 1000
	perfPrivateTask = int64(1)
)

type perfEntry struct {
	key string
	od  *ormo.InOutOrder
}

type perfJobHist struct {
	seeded bool
	nextID int64
	ring   []perfEntry
}

type perfItem struct {
	od    *ormo.InOutOrder
	flush chan struct{}
}

type perfTracker struct {
	r     *Runtime
	queue chan perfItem
	stop  chan struct{}
	once  sync.Once
	jobs  map[string]*perfJobHist // worker goroutine only
	calcs atomic.Int64            // completed score updates
}

func lookupPerfTracker(r *Runtime) *perfTracker {
	r.svc.mu.Lock()
	defer r.svc.mu.Unlock()
	return r.svc.perf
}

func (r *Runtime) perfTracker() *perfTracker {
	r.svc.mu.Lock()
	if t := r.svc.perf; t != nil {
		r.svc.mu.Unlock()
		return t
	}
	t := &perfTracker{r: r, queue: make(chan perfItem, perfQueueSize), stop: make(chan struct{}), jobs: map[string]*perfJobHist{}}
	r.svc.perf = t
	r.svc.mu.Unlock()
	goroutine.Detached("runtime.Runtime.perfTracker", func() { t.run() })
	// Registered outside the lock: OnClose runs at once on a stopped runtime.
	r.OnClose(func() {
		t.once.Do(func() { close(t.stop) })
		r.svc.mu.Lock()
		if r.svc.perf == t {
			r.svc.perf = nil
		}
		r.svc.mu.Unlock()
	})
	return t
}

// observeClosedOrder is called for every manager fill callback. It is a no-op
// unless od is the final exit fill of a lot whose job enables strat_perf.
func (r *Runtime) observeClosedOrder(od *ormo.InOutOrder, isEnter bool) {
	defer func() { _ = recover() }()
	if isEnter || od == nil || od.IOrder == nil || od.Enter == nil || od.Exit == nil {
		return
	}
	// Partial reductions are not finished orders.
	if od.Status != ormo.InOutStatusFullExit || od.Enter.Filled == 0 || r.Strategies == nil {
		return
	}
	cfg := r.Strategies.GetStratPerf(int32(od.Sid), od.Strategy)
	if cfg == nil || !cfg.Enable {
		return
	}
	t := r.perfTracker()
	select {
	case t.queue <- perfItem{od: od.Clone()}:
	default:
		r.Core.Log().Warn("strat_perf update dropped: queue full", zap.String("key", od.Key()))
	}
}

func (t *perfTracker) flush(wait time.Duration) bool {
	marker := make(chan struct{})
	select {
	case t.queue <- perfItem{flush: marker}:
	case <-time.After(wait):
		return false
	}
	select {
	case <-marker:
		return true
	case <-time.After(wait):
		return false
	}
}

func (t *perfTracker) run() {
	for {
		select {
		case <-t.stop:
			return
		case it := <-t.queue:
			if it.od != nil {
				t.safeHandle(it.od)
			}
			if it.flush != nil {
				close(it.flush)
			}
		}
	}
}

func (t *perfTracker) safeHandle(od *ormo.InOutOrder) {
	defer func() {
		if rec := recover(); rec != nil {
			t.r.Core.Log().Error("strat_perf update panic", zap.Any("panic", rec))
		}
	}()
	t.handle(od)
}

// perfScope is whose score file the runtime uses: its bot, environment and account.
func perfScope(deps *biz.RuntimeDeps) core.PerfScope {
	scope := core.PerfScope{Env: deps.Core.EnvKind().String(), Account: deps.DefaultAccount}
	if cfg := deps.ConfigView(); cfg != nil {
		scope.Bot = cfg.Name
	}
	return scope
}

// perfOrderKey is the stable identity of a closed lot within its job: the lot
// ID shared by both managers' views (and the suffix of the Hub archive key).
func perfOrderKey(od *ormo.InOutOrder) string {
	if lot, _ := od.Info["shared_lot"].(string); lot != "" {
		return lot
	}
	return "id:" + strconv.FormatInt(od.ID, 10) + "@" + strconv.FormatInt(od.EnterAt, 10)
}

// perfWithRate mirrors the archive rule: projections carry realized profit but
// not its rate (the in-process order manager sets it through UpdateProfits).
func perfWithRate(od *ormo.InOutOrder) {
	if od.ProfitRate == 0 {
		// Entry price as in InOutOrder.UpdateProfits; the Shared projection
		// carries no average entry price, only the intended one.
		price := od.InitPrice
		if od.Enter.Average > 0 {
			price = od.Enter.Average
		} else if od.Enter.Price > 0 {
			price = od.Enter.Price
		}
		if notional := od.Notional(price, od.Enter.Filled); notional > 0 {
			od.ProfitRate = od.Profit / notional
		}
	}
}

func (t *perfTracker) handle(od *ormo.InOutOrder) {
	deps := t.r.BizDeps()
	if deps.Strategies == nil || deps.Core == nil || deps.Orders == nil {
		return
	}
	cfg := deps.Strategies.GetStratPerf(int32(od.Sid), od.Strategy)
	if cfg == nil || !cfg.Enable {
		return
	}
	limit := cfg.MaxOdNum
	if limit <= 0 {
		limit = perfDefaultRing
	}
	jk := core.KeyStratSidTf(od.Strategy, int32(od.Sid), od.Timeframe)
	job := t.jobs[jk]
	if job == nil {
		job = &perfJobHist{}
		t.jobs[jk] = job
	}
	if !job.seeded {
		job.seeded = true
		t.seed(deps, job, od, limit)
	}
	key := perfOrderKey(od)
	for _, e := range job.ring {
		if e.key == key {
			return // redelivery or replay of an already counted close
		}
	}
	perfWithRate(od)
	job.add(key, od, limit)

	// Private history holding exactly the ring: the scoring function filters by
	// task/strategy/timeframe/pair and takes the newest max_od_num by ID.
	state := ormo.NewOrderState()
	state.SetTask(deps.DefaultAccount, &ormo.BotTask{ID: perfPrivateTask})
	for _, e := range job.ring {
		state.AddHistoricalOrder(e.od)
	}
	if err := deps.Strategies.CalcJobScores(state, deps.DefaultAccount, int32(od.Sid), od.Timeframe, od.Strategy); err != nil {
		deps.Logger().Error("calc job performance fail", zap.Error(err),
			zap.Strings("job", []string{od.Symbol, od.Timeframe, od.Strategy}))
		return
	}
	t.calcs.Add(1)
	// bindLiveHooks loads this file at the next start.
	if deps.Core.IsLive() && deps.Config != nil && deps.Config.DataDir() != "" {
		deps.Core.DumpScopedPerfs(deps.Config.DataDir(), perfScope(deps))
	}
}

func (j *perfJobHist) add(key string, od *ormo.InOutOrder, limit int) {
	j.nextID++
	od.ID, od.TaskID = j.nextID, perfPrivateTask
	j.ring = append(j.ring, perfEntry{key: key, od: od})
	if over := len(j.ring) - limit; over > 0 {
		clear(j.ring[:over])
		j.ring = append([]perfEntry(nil), j.ring[over:]...)
	}
}

// seed loads the job's earlier closed orders from the trades database (written
// by the Hub archive) so a restart continues from the previous history. It runs
// once per job; a missing task or database leaves the ring to fill from
// callbacks only (Shared does not archive).
//
// A task the dry-run accounts once shared holds rows of several, so a dry run
// skips the rows archived for another account (GetOrdersArgs.Account). Only the account
// name is compared: a venue or settlement change keeps the history. Rows
// without an archive key are kept.
func (t *perfTracker) seed(deps *biz.RuntimeDeps, job *perfJobHist, od *ormo.InOutOrder, limit int) {
	taskID := deps.Orders.GetTaskID(deps.DefaultAccount)
	if taskID <= 0 {
		return
	}
	ctx := deps.Context()
	sess, conn, err := deps.Orders.Conn(ctx, false)
	if err != nil {
		deps.Logger().Warn("strat_perf history unavailable", zap.Error(err))
		return
	}
	defer conn.Close()
	args := ormo.GetOrdersArgs{
		TaskID: taskID, Status: 2, Strategy: od.Strategy, Pairs: []string{od.Symbol},
		TimeFrame: od.Timeframe, Limit: limit, OrderBy: "id desc",
	}
	if owner, ok := deps.OwnerAccount(); ok && !deps.Core.IsReal() {
		args.Account = owner.Account
	}
	rows, err := sess.GetOrders(ctx, args)
	if err != nil {
		deps.Logger().Warn("strat_perf history load failed", zap.Error(err))
		return
	}
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if row == nil || row.IOrder == nil || row.Enter == nil {
			continue
		}
		key := "db:" + strconv.FormatInt(row.ID, 10)
		if ak := row.GetInfoString(ormo.OdInfoArchiveKey); ak != "" {
			key = ak[strings.LastIndex(ak, "|")+1:]
		}
		perfWithRate(row)
		job.add(key, row, limit)
	}
}
