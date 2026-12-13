package data

import (
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// Live data of a locally stitched continuous futures instrument.
//
// The venue delivers no series for such an instrument (orm.Instrument.Combined with a roll table that names
// contracts, see orm/roll_rule.go): its live bars are the bars of the actual contract the roll table names for the
// bar's time. The provider therefore never watches the continuous instrument itself. For every continuous
// instrument that has a feeder it watches the contracts of the roll table that are or will be in effect, routes the
// bars of a contract to the feeder of the continuous instrument when the roll table says that contract trades at
// the bar's time (everything else is dropped: the old contract after its roll, the new one before it), and
// relabels them onto the continuous instrument. From there the feeder is the one of every other instrument:
// onNewData adjusts the raw bars with the line (FactorLine, the same one the back-test reads), re-anchors when the
// roll point of the table is in effect for an incoming bar (AdjEvent with PrevSubIns/SubIns, levels rescaled,
// warm-up replayed, EvtContractRoll, the order managers' roll handler) and aggregates. Warm-up history comes from
// storage already stitched by the same line.
//
// Switching: the roll table is decided from the data of trading day D and takes effect at the first session of day
// D+1 (the night session included). The loop (contTick) reloads the table and watches the new contract as soon
// as the point is stored, long before it is in effect; the old contract stays watched for contGraceMS after the
// switch so that its last bars are not lost; routing is by bar time, so the switch happens at the first bar
// whose time is at or after the point, and it is the same switch the back-test makes. A restart changes
// nothing: the table is stored, the watch set is derived from it and the clock.

// contGraceMS is how long the contract that left the roll table stays watched after its last bar time.
const contGraceMS = int64(10 * 60_000)

// contTickEvery is the period of the continuous maintenance loop (roll table reload, watch set, roll sync).
const contTickEvery = 20 * time.Second

// contRoute is the live state of one continuous instrument.
type contRoute struct {
	cont *orm.Instrument
	tf   string // timeframe of the watch jobs: the smallest of the feeder
	line *orm.FactorLine
	// watched are the contracts watched on behalf of this route
	watched map[int32]*orm.Instrument
	// roll sync state, see live_roll_sync.go
	syncedDay int32
	syncTried int64
}

// contRoutes is the registry of continuous instruments of a LiveProvider.
type contRoutes struct {
	mu     sync.RWMutex
	byCont map[int32]*contRoute
	// byContract maps the sid of a contract to the routes that may take its bars
	byContract map[int32][]*contRoute
	loop       sync.Once
	stop       chan struct{}
	done       chan struct{}
}

func (r *contRoutes) get(cont int32) *contRoute {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byCont[cont]
}

func (r *contRoutes) forContract(contract int32) []*contRoute {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.byContract[contract]
}

func (r *contRoutes) snapshot() []*contRoute {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*contRoute, 0, len(r.byCont))
	for _, route := range r.byCont {
		out = append(out, route)
	}
	slices.SortFunc(out, func(a, b *contRoute) int { return int(a.cont.ID) - int(b.cont.ID) })
	return out
}

// reindex rebuilds byContract from the lines of the routes. Callers hold mu.
func (r *contRoutes) reindex() {
	r.byContract = make(map[int32][]*contRoute)
	for _, route := range r.byCont {
		for sid := range route.contractSet() {
			r.byContract[sid] = append(r.byContract[sid], route)
		}
	}
}

// contractSet is every contract the line names: rows of a contract the table never names are never routed.
func (c *contRoute) contractSet() map[int32]bool {
	set := make(map[int32]bool)
	if c.line == nil {
		return set
	}
	for _, p := range c.line.Points {
		if p.SubID != 0 {
			set[p.SubID] = true
		}
	}
	return set
}

// contractAt is the contract the roll table has in effect at ms, 0 when the table does not name one.
func (c *contRoute) contractAt(ms int64) int32 {
	if c.line == nil {
		return 0
	}
	return c.line.At(ms).SubID
}

// wanted are the contracts to watch at nowMS: the one in effect, every contract of a point that is not in effect
// yet, and the one that just left (contGraceMS).
func (c *contRoute) wanted(nowMS int64) map[int32]bool {
	out := make(map[int32]bool)
	if c.line == nil {
		return out
	}
	pts := c.line.Points
	cur := -1
	for i, p := range pts {
		if p.StartMS <= nowMS {
			cur = i
		}
	}
	for i, p := range pts {
		if p.SubID == 0 {
			continue
		}
		switch {
		case i == cur || i > cur:
			out[p.SubID] = true
		case i == cur-1 && cur >= 0 && nowMS-pts[cur].StartMS < contGraceMS:
			out[p.SubID] = true
		}
	}
	return out
}

// relabel returns the rows of the contract that the roll table has in effect at their time, as rows of the
// continuous instrument: raw prices, Sid and Ins of the continuous instrument, no segment (the feeder's line
// attaches it when it adjusts). Rows of a time at which another contract is in effect are left out.
func (c *contRoute) relabel(contract int32, rows []*orm.DataSeries) []*orm.DataSeries {
	var out []*orm.DataSeries
	for _, row := range rows {
		if row == nil || c.contractAt(row.TimeMS) != contract {
			continue
		}
		cp := *row
		cp.Sid, cp.Ins, cp.Adj = c.cont.ID, c.cont, nil
		out = append(out, &cp)
	}
	return out
}

// locallyStitched reports whether the live bars of ins come from its contracts: a continuous futures
// instrument whose stored roll table names contracts. A continuous instrument without such a table is read from
// the venue as every instrument is.
func (p *LiveProvider) locallyStitched(ins *orm.Instrument) (*orm.FactorLine, bool) {
	if ins == nil || !ins.Combined || p.deps == nil {
		return nil, false
	}
	line, err := p.loadRollLine(ins)
	if err != nil {
		p.deps.logger().Warn("load roll table fail", zap.String("pair", ins.Symbol), zap.Error(err))
		return nil, false
	}
	return line, line.Continuous()
}

func (p *LiveProvider) loadRollLine(cont *orm.Instrument) (*orm.FactorLine, *errs.Error) {
	sess, conn, err := p.deps.conn()
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	if p.symbols != nil {
		sess = catalog.On(sess).WithSeriesCatalog(p.symbols)
	}
	return adjust.On(sess).GetFactorLine(p.deps.context(), cont.ID)
}

// continuousJobs installs the route of the continuous instrument ins (a new holder whose feeder watches tf) and
// returns the watch jobs of the contracts to watch now, in place of a job for ins itself.
func (p *LiveProvider) continuousJobs(ins *orm.Instrument, line *orm.FactorLine, tf string, since int64) []WatchJob {
	routes := &p.cont
	routes.mu.Lock()
	if routes.byCont == nil {
		routes.byCont = make(map[int32]*contRoute)
	}
	route := routes.byCont[ins.ID]
	if route == nil {
		route = &contRoute{cont: ins, watched: make(map[int32]*orm.Instrument)}
		routes.byCont[ins.ID] = route
	}
	route.tf, route.line = tf, line
	routes.reindex()
	routes.mu.Unlock()
	p.startContinuousLoop()
	return p.contractWatch(route, since)
}

// contractWatch returns the jobs for the contracts the route wants and has not watched yet, and marks them
// watched. The caller sends them with WatchJobs (an error undoes the mark through unmarkWatch).
func (p *LiveProvider) contractWatch(route *contRoute, since int64) []WatchJob {
	var jobs []WatchJob
	routes := &p.cont
	for sid := range route.wanted(p.deps.timeMS()) {
		routes.mu.Lock()
		_, done := route.watched[sid]
		contract := p.symbols.BySID(sid)
		if !done && contract != nil {
			route.watched[sid] = contract
		}
		routes.mu.Unlock()
		if done {
			continue
		}
		if contract == nil {
			p.deps.logger().Warn("roll table names a contract that is not in the catalog",
				zap.String("pair", route.cont.Symbol), zap.Int32("contract", sid))
			continue
		}
		tfSecs := utils2.TFToSecs(route.tf)
		if tfSecs >= 3600 {
			p.symbols.AddHourSymbol(contract)
			continue
		}
		p.symbols.Sub1mSymbol(contract)
		jobs = append(jobs, WatchJob{Ins: contract, Symbol: contract.Symbol, TimeFrame: route.tf, Since: since})
	}
	slices.SortFunc(jobs, func(a, b WatchJob) int { return int(a.Ins.ID) - int(b.Ins.ID) })
	return jobs
}

func (p *LiveProvider) unmarkWatch(route *contRoute, jobs []WatchJob) {
	p.cont.mu.Lock()
	for _, job := range jobs {
		delete(route.watched, job.Ins.ID)
	}
	p.cont.mu.Unlock()
}

// contractsInUse are the contracts that something still needs: a direct holder or another route's watch.
func (p *LiveProvider) contractsInUse(except *contRoute) map[int32]bool {
	use := make(map[int32]bool)
	for sid := range p.holderSnapshot() {
		use[sid] = true
	}
	p.cont.mu.RLock()
	for _, route := range p.cont.byCont {
		if route == except {
			continue
		}
		for sid := range route.watched {
			use[sid] = true
		}
	}
	p.cont.mu.RUnlock()
	return use
}

// dropContinuous removes the route of a continuous instrument that lost its holder and returns the contracts to
// stop watching.
func (p *LiveProvider) dropContinuous(cont int32) []int32 {
	routes := &p.cont
	routes.mu.Lock()
	route := routes.byCont[cont]
	if route == nil {
		routes.mu.Unlock()
		return nil
	}
	delete(routes.byCont, cont)
	routes.reindex()
	routes.mu.Unlock()
	use := p.contractsInUse(nil)
	var out []int32
	for sid := range route.watched {
		if !use[sid] {
			out = append(out, sid)
		}
	}
	slices.Sort(out)
	return out
}

// watchTargets maps an instrument to what is watched on its behalf: its contracts for a continuous instrument
// with a route, itself otherwise. Used for the subscriptions of other message kinds (websocket series).
func (p *LiveProvider) watchTargets(ins *orm.Instrument) []*orm.Instrument {
	if ins == nil || !ins.Combined {
		return []*orm.Instrument{ins}
	}
	route := p.cont.get(ins.ID)
	if route == nil {
		return []*orm.Instrument{ins}
	}
	p.cont.mu.RLock()
	defer p.cont.mu.RUnlock()
	out := make([]*orm.Instrument, 0, len(route.watched))
	for _, c := range route.watched {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b *orm.Instrument) int { return int(a.ID) - int(b.ID) })
	return out
}

// seriesTarget is where a spider message goes: a feeder and the message as that feeder sees it.
type seriesTarget struct {
	ins  *orm.Instrument
	msg  *SeriesMsg
	hold IDataFeeder
}

// seriesTargets resolves the feeders a message of the instrument exs is for: the feeder of exs itself, and the
// feeder of every continuous instrument whose roll table has exs in effect for some of the rows (relabelled).
func (p *LiveProvider) seriesTargets(exs *orm.Instrument, msg *SeriesMsg) []seriesTarget {
	var out []seriesTarget
	if hold, ok := p.getHolder(exs.ID); ok {
		out = append(out, seriesTarget{ins: exs, msg: msg, hold: hold})
	}
	for _, route := range p.cont.forContract(exs.ID) {
		hold, ok := p.getHolder(route.cont.ID)
		if !ok {
			continue
		}
		p.cont.mu.RLock()
		rows := route.relabel(exs.ID, msg.Rows)
		p.cont.mu.RUnlock()
		if len(rows) == 0 {
			continue
		}
		cp := *msg
		cp.Rows, cp.Sid, cp.Market = rows, route.cont.ID, p.marketLabel(route.cont)
		out = append(out, seriesTarget{ins: route.cont, msg: &cp, hold: hold})
	}
	return out
}

// adoptLine gives the feeder of a continuous instrument the roll table the route has loaded, so that a point
// stored since the feeder's own periodic reload is in effect for the very bar that needs it. Called under the
// feeder's ingress lock, the only place its adjustment state is touched.
func (p *LiveProvider) adoptLine(hold IDataFeeder, cont *orm.Instrument) {
	route := p.cont.get(cont.ID)
	feeder, ok := hold.(*SeriesFeeder)
	if route == nil || !ok {
		return
	}
	p.cont.mu.RLock()
	line := route.line
	p.cont.mu.RUnlock()
	feeder.adoptLine(line)
}

// adoptLine replaces the feeder's line by a newer one of the same instrument. Factor lines are append-only: a
// line with fewer points than the current one is a stale read and is ignored.
func (f *SeriesFeeder) adoptLine(line *orm.FactorLine) {
	a := &f.adjust
	if line.Empty() || (!a.line.Empty() && len(line.Points) < len(a.line.Points)) {
		return
	}
	a.line = line
}

func (p *LiveProvider) startContinuousLoop() {
	routes := &p.cont
	routes.loop.Do(func() {
		stop, done := make(chan struct{}), make(chan struct{})
		routes.mu.Lock()
		routes.stop, routes.done = stop, done
		routes.mu.Unlock()
		go func() {
			defer close(done)
			ticker := time.NewTicker(contTickEvery)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-p.deps.context().Done():
					return
				case <-ticker.C:
					p.contTick()
				}
			}
		}()
	})
}

// stopContinuousLoop tells the maintenance loop to end; joinContinuousLoop waits for it. A loop that was never
// started never will be: the first call settles the once.
func (p *LiveProvider) stopContinuousLoop() {
	routes := &p.cont
	routes.loop.Do(func() {})
	routes.mu.Lock()
	if routes.stop != nil {
		select {
		case <-routes.stop:
		default:
			close(routes.stop)
		}
	}
	routes.mu.Unlock()
}

func (p *LiveProvider) joinContinuousLoop() {
	routes := &p.cont
	routes.mu.RLock()
	done := routes.done
	routes.mu.RUnlock()
	if done != nil {
		<-done
	}
}

// contTick is one round of the continuous maintenance: reload the roll tables, run the roll sync of trading days
// that closed, and watch / stop watching contracts as the tables say. Every step is idempotent and best effort: a
// failure is logged and the next tick retries.
func (p *LiveProvider) contTick() {
	if p == nil || p.deps == nil || len(p.cont.snapshot()) == 0 {
		return
	}
	p.syncRollTables()
	p.opMu.Lock()
	defer p.opMu.Unlock()
	for _, route := range p.cont.snapshot() {
		p.refreshRoute(route)
	}
}

// refreshRoute reloads the roll table of the route and applies the change of its watch set.
func (p *LiveProvider) refreshRoute(route *contRoute) {
	line, err := p.loadRollLine(route.cont)
	if err != nil {
		p.deps.logger().Warn("reload roll table fail", zap.String("pair", route.cont.Symbol), zap.Error(err))
		return
	}
	p.cont.mu.Lock()
	// roll tables are append-only: a shorter answer is a read that cannot be trusted
	if line.Continuous() && (route.line == nil || len(line.Points) >= len(route.line.Points)) {
		route.line = line
		p.cont.reindex()
	}
	p.cont.mu.Unlock()
	if p.SeriesWatcher == nil {
		return
	}
	since := p.deps.timeMS()
	if jobs := p.contractWatch(route, since); len(jobs) > 0 {
		if err := p.WatchJobs("", "", "ohlcv", jobs...); err != nil {
			p.unmarkWatch(route, jobs)
			p.deps.logger().Warn("watch contracts of a continuous instrument fail", zap.String("pair", route.cont.Symbol), zap.Error(err))
		}
	}
	// contracts that left the table: stop watching them when nothing else needs them
	wanted := route.wanted(p.deps.timeMS())
	use := p.contractsInUse(route)
	var drop []int32
	p.cont.mu.Lock()
	for sid := range route.watched {
		if !wanted[sid] && !use[sid] {
			drop = append(drop, sid)
			delete(route.watched, sid)
		}
	}
	p.cont.mu.Unlock()
	if len(drop) > 0 {
		slices.Sort(drop)
		if err := p.UnWatchJobs("", "", "ohlcv", drop); err != nil {
			p.deps.logger().Warn("stop watching contracts of a continuous instrument fail", zap.String("pair", route.cont.Symbol), zap.Error(err))
		}
	}
}
