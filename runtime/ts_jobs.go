package runtime

import (
	"errors"
	"maps"
	"slices"

	"github.com/banbox/banbot/biz/orders"
	trd "github.com/banbox/banbot/biz/trader"
	"github.com/banbox/banbot/series"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

func (r *Runtime) FactorTSSubscriptions() []*series.DataSub {
	return append([]*series.DataSub(nil), r.factorTSSubs...)
}

// BindFactorTSJobs restores the real TS facade and publishes configured
// jobs into the same Trader registry used by ordinary runtime callbacks.
func (r *Runtime) BindFactorTSJobs(jobs []*strat.StratJob, subs []*series.DataSub) error {
	bridge := r.execBridge()
	if bridge == nil || len(jobs) == 0 || len(subs) == 0 {
		return errors.New("runtime: explicit TS bridge/jobs/subscriptions required")
	}
	subs = slices.Clone(subs)
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil || sub.TimeFrame == "" {
			return errors.New("runtime: invalid TS live subscription")
		}
		if sub.Source == "" {
			sub.Source = orm.SeriesSourceKline
		}
	}
	groups := map[strat.EnvKey]map[string]*strat.StratJob{}
	var plain []*strat.StratJob
	claimed := map[string]bool{}
	infos := map[string]map[strat.JobKey]*strat.StratJob{}
	for _, job := range jobs {
		if err := r.checkTSJob(job, subs, bridge); err != nil {
			return err
		}
		engine.Of(job).BindRuntimeState(r.Strategies, r.Core, r.Clock)
		engine.Of(job).BindRuntimeMarket(r.Market.Prices, r.Clock)
		key := strat.Key(job.Ins, job.TimeFrame)
		if groups[key] == nil {
			groups[key] = map[string]*strat.StratJob{}
		}
		if groups[key][job.Strat.Name] != nil {
			return errors.New("runtime: duplicate TS job")
		}
		groups[key][job.Strat.Name] = job
		if job.Env != nil {
			r.Strategies.SetEnv(key, job.Env)
		}
		if job.DataHub == nil {
			job.DataHub = strat.NewDataHub()
		}
		if job.Strat.OnDataSubs == nil {
			plain = append(plain, job)
			continue
		}
		jobSubs, err := expandTSJobSubs(job, &subs)
		if err != nil {
			return err
		}
		for _, sub := range jobSubs {
			if sub != nil && sub.Ins != nil {
				claimed[series.DataSubKey(sub.Source, sub.Ins.ID, sub.TimeFrame)] = true
			}
		}
		if err := r.configureTSJobData(job, jobSubs); err != nil {
			return err
		}
		if err := registerTSJobSubs(infos, job, jobSubs, subs); err != nil {
			return err
		}
	}
	// Without OnDataSubs a job reads its own instrument only, as in a backtest: its K-line of the job
	// timeframe (delivered through the job map, so it needs no side-input registration) plus the other
	// streams an explicit binding lists for it that no job declared for itself.
	for _, job := range plain {
		var own, side []*series.DataSub
		for _, sub := range subs {
			if sub.Ins.ID != job.Ins.ID {
				continue
			}
			if orm.NormalizeSeriesSource(sub.Source) == orm.SeriesSourceKline {
				if sub.TimeFrame == job.TimeFrame {
					own = append(own, sub)
				}
			} else if !claimed[series.DataSubKey(sub.Source, sub.Ins.ID, sub.TimeFrame)] {
				own, side = append(own, sub), append(side, sub)
			}
		}
		if err := r.configureTSJobData(job, own); err != nil {
			return err
		}
		if err := registerTSJobSubs(infos, job, side, subs); err != nil {
			return err
		}
	}
	for key, jobs := range groups {
		r.Strategies.SetJobMap(r.defaultAccount, key, jobs)
	}
	for key, jobs := range infos {
		r.Strategies.SetInfoJobMap(r.defaultAccount, key, slices.Collect(maps.Values(jobs))...)
	}
	return r.activateTSManager(jobs, subs)
}

// configureTSJobData binds the derived declarations of a job and configures its data hub for them.
func (r *Runtime) configureTSJobData(job *strat.StratJob, jobSubs []*series.DataSub) error {
	if !engine.Of(job).Eng().HasDerivedSubscriptions() {
		if err := r.Strategies.ConfigureDerivedJob(r.defaultAccount, job, jobSubs); err != nil {
			return err
		}
	}
	job.DataHub.Configure(jobSubs)
	return nil
}

// checkTSJob validates one configured job against the runtime, its bridge and the live subscriptions.
func (r *Runtime) checkTSJob(job *strat.StratJob, subs []*series.DataSub, bridge *biz.SharedOrderBridgeConfig) error {
	if job == nil || job.Strat == nil || job.Ins == nil || job.Account != r.defaultAccount || job.TimeFrame == "" {
		return errors.New("runtime: incomplete TS live job")
	}
	for _, sub := range subs {
		if sub.Source == orm.SeriesSourceKline && sub.Ins.ID == job.Ins.ID && sub.TimeFrame == job.TimeFrame && job.Strat.OnBar != nil && job.Env == nil {
			return errors.New("runtime: primary TS kline job requires configured environment")
		}
	}
	if _, ok := bridge.Strategies[job.Strat.Name]; !ok {
		return errors.New("runtime: unknown TS strategy binding")
	}
	symbol := r.Symbols.BySID(job.Ins.ID)
	if symbol == nil || symbol.Symbol != job.Ins.Symbol {
		return errors.New("runtime: TS job symbol not bound")
	}
	return nil
}

// expandTSJobSubs asks the strategy for its data subscriptions and normalizes them as a backtest does
// (strat.CollectDataSubs): push streams and point-in-time views have no feed, and a subscription without
// an instrument is of the job's own. Derived ones are bound; their legs are appended to the shared live
// subscriptions until the job holds derived ones.
func expandTSJobSubs(job *strat.StratJob, subs *[]*series.DataSub) ([]*series.DataSub, error) {
	var expanded []*series.DataSub
	for _, sub := range job.Strat.OnDataSubs(job) {
		if sub == nil {
			expanded = append(expanded, sub)
			continue
		}
		if _, push := strat.WsSubKind(sub); push || ormFin.IsFinSource(sub.Source) {
			continue
		}
		if sub.Source == orm.SeriesSourceDerived {
			bound, legs, err := engine.Of(job).Eng().ExpandDerivedSub(sub)
			if err != nil {
				return nil, err
			}
			if !engine.Of(job).Eng().HasDerivedSubscriptions() {
				*subs = append(*subs, legs...)
			}
			expanded = append(expanded, bound)
			continue
		}
		if sub.Ins == nil || sub.Source == "" {
			clone := *sub
			if clone.Ins == nil {
				clone.Ins = job.Ins
			}
			clone.Source = orm.NormalizeSeriesSource(clone.Source)
			sub = &clone
		}
		expanded = append(expanded, sub)
	}
	return expanded, nil
}

// registerTSJobSubs checks that each visible job subscription is part of the live binding and
// registers the job as a consumer of it.
func registerTSJobSubs(infos map[string]map[strat.JobKey]*strat.StratJob, job *strat.StratJob, jobSubs, live []*series.DataSub) error {
	for _, sub := range jobSubs {
		if sub == nil || sub.Ins == nil || sub.TimeFrame == "" {
			return errors.New("runtime: invalid TS job subscription")
		}
		if sub.Source == orm.SeriesSourceDerived || sub.Hidden {
			continue
		}
		declared := slices.ContainsFunc(live, func(l *series.DataSub) bool {
			return orm.NormalizeSeriesSource(l.Source) == orm.NormalizeSeriesSource(sub.Source) && l.Ins.ID == sub.Ins.ID && l.TimeFrame == sub.TimeFrame
		})
		if !declared {
			return errors.New("runtime: TS job subscription omitted from live binding")
		}
		key := series.DataSubKey(sub.Source, sub.Ins.ID, sub.TimeFrame)
		if infos[key] == nil {
			infos[key] = map[strat.JobKey]*strat.StratJob{}
		}
		// A reference stream can be shared by jobs of the same strategy at
		// different primary timeframes; the job registers once per strategy and instrument.
		infos[key][engine.Of(job).JobKey()] = job
	}
	return nil
}

// activateTSManager starts the order task and bridge order manager and binds the jobs to it.
func (r *Runtime) activateTSManager(jobs []*strat.StratJob, subs []*series.DataSub) error {
	orders.EnsureTimeSeriesOrderTask(r.BizDeps())
	// Fill notifications (rpc_channels) for execution-backed robots; the callback
	// only enqueues, see Runtime.OrderNotifyCallback.
	orders.InitBridgeOrderMgr(r.BizDeps(), r.OrderNotifyCallback())
	manager, ok := biz.GetOdMgr(r.Trading, r.defaultAccount).(interface{ BindJobs([]*strat.StratJob) error })
	if !ok {
		return errors.New("runtime: TS shared facade unavailable")
	}
	if remote, ok := manager.(*orders.TSOrderMgr); ok && r.factorTSTrader == nil {
		r.OnCloseWait(func() { _ = remote.CleanUp() })
	}
	if err := manager.BindJobs(jobs); err != nil {
		return err
	}
	trader, err := trd.NewTrader(r.BizDeps())
	if err != nil {
		return err
	}
	r.factorTSTrader = &trader
	r.factorTSSubs = append([]*series.DataSub(nil), subs...)
	r.bindLiveHooks(jobs)
	return nil
}

func (r *Runtime) feedFactorTS(row *orm.DataSeries) error {
	if r.factorTSTrader == nil || row == nil {
		return nil
	}
	var matched *series.DataSub
	for _, sub := range r.factorTSSubs {
		if sub.Source == row.Source && sub.Ins.ID == row.Sid && sub.TimeFrame == row.TimeFrame {
			matched = sub
			break
		}
	}
	if matched == nil {
		return nil
	}
	if r.Strategies.DerivedSubscriptions() != nil {
		h := r.liveHooks()
		h.derivedDispatch.Lock()
		defer h.derivedDispatch.Unlock()
	}
	// Dashboard feed and batch firing, as LiveShell.feedDataSeries does before
	// handing the row to the trader; neither can fail or block the feed.
	r.publishSeries(matched, row)
	r.batchFeed(matched, row)
	if !row.IsWarmUp {
		manager := biz.GetOdMgr(r.Trading, r.defaultAccount)
		if err := manager.UpdateByDataSeries(nil, row); err != nil {
			return err
		}
	}
	if err := r.factorTSTrader.FeedDataSeries(row); err != nil {
		return err
	}
	if !row.IsWarmUp && row.Closed && r.Strategies.DerivedSubscriptions() != nil {
		r.startDerivedClock()
	}
	return nil
}
