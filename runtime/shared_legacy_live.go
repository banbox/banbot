package runtime

import (
	"errors"
	"slices"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
)

func (r *Runtime) FactorLegacySubscriptions() []*strat.DataSub {
	return append([]*strat.DataSub(nil), r.factorLegacySubs...)
}

// BindFactorLegacyJobs restores the real TS facade and publishes configured
// jobs into the same Trader registry used by ordinary runtime callbacks.
func (r *Runtime) BindFactorLegacyJobs(jobs []*strat.StratJob, subs []*strat.DataSub) error {
	if r.sharedOrderBridge == nil || len(jobs) == 0 || len(subs) == 0 {
		return errors.New("runtime: explicit legacy bridge/jobs/subscriptions required")
	}
	subs = slices.Clone(subs)
	for _, sub := range subs {
		if sub == nil || sub.ExSymbol == nil || sub.TimeFrame == "" {
			return errors.New("runtime: invalid legacy live subscription")
		}
		if sub.Source == "" {
			sub.Source = orm.SeriesSourceKline
		}
	}
	groups := map[string]map[string]*strat.StratJob{}
	infos := map[string]map[string]*strat.StratJob{}
	for _, job := range jobs {
		if job == nil || job.Strat == nil || job.Symbol == nil || job.Account != r.defaultAccount || job.TimeFrame == "" {
			return errors.New("runtime: incomplete legacy live job")
		}
		for _, sub := range subs {
			if sub.Source == orm.SeriesSourceKline && sub.ExSymbol.ID == job.Symbol.ID && sub.TimeFrame == job.TimeFrame && job.Strat.OnBar != nil && job.Env == nil {
				return errors.New("runtime: primary legacy kline job requires configured environment")
			}
		}
		if _, ok := r.sharedOrderBridge.Strategies[job.Strat.Name]; !ok {
			return errors.New("runtime: unknown legacy strategy binding")
		}
		symbol := r.Symbols.GetSymbolByID(job.Symbol.ID)
		if symbol == nil || symbol.Symbol != job.Symbol.Symbol {
			return errors.New("runtime: legacy job symbol not bound")
		}
		job.BindRuntimeState(r.Strategies, r.Core, r.Clock)
		job.BindRuntimeMarket(r.Market.Prices, r.Clock)
		key := job.Symbol.Symbol + "_" + job.TimeFrame
		if groups[key] == nil {
			groups[key] = map[string]*strat.StratJob{}
		}
		if groups[key][job.Strat.Name] != nil {
			return errors.New("runtime: duplicate legacy job")
		}
		groups[key][job.Strat.Name] = job
		if job.Env != nil {
			r.Strategies.SetEnv(key, job.Env)
		}
		if job.DataHub == nil {
			job.DataHub = strat.NewDataHub()
		}
		jobSubs := subs
		if job.Strat.OnDataSubs != nil {
			jobSubs = job.Strat.OnDataSubs(job)
			var expanded []*strat.DataSub
			for _, sub := range jobSubs {
				if sub == nil || sub.Source != orm.SeriesSourceDerived {
					expanded = append(expanded, sub)
					continue
				}
				bound, legs, err := job.ExpandDerivedSub(sub)
				if err != nil {
					return err
				}
				if !job.HasDerivedSubscriptions() {
					subs = append(subs, legs...)
				}
				expanded = append(expanded, bound)
			}
			jobSubs = expanded
		}
		observerKey := strat.DataSubKey(job.Strat.Name, job.Symbol.ID, job.TimeFrame)
		if !job.HasDerivedSubscriptions() {
			if err := r.Strategies.ConfigureDerivedJob(r.defaultAccount, observerKey, job, jobSubs); err != nil {
				return err
			}
		}
		job.DataHub.Configure(jobSubs)
		for _, sub := range jobSubs {
			if sub == nil || sub.ExSymbol == nil || sub.TimeFrame == "" {
				return errors.New("runtime: invalid legacy job subscription")
			}
			if sub.Source == orm.SeriesSourceDerived || sub.Hidden {
				continue
			}
			declared := false
			for _, live := range subs {
				if orm.NormalizeSeriesSource(live.Source) == orm.NormalizeSeriesSource(sub.Source) && live.ExSymbol.ID == sub.ExSymbol.ID && live.TimeFrame == sub.TimeFrame {
					declared = true
					break
				}
			}
			if !declared {
				return errors.New("runtime: legacy job subscription omitted from live binding")
			}
			key := strat.DataSubKey(sub.Source, sub.ExSymbol.ID, sub.TimeFrame)
			if infos[key] == nil {
				infos[key] = map[string]*strat.StratJob{}
			}
			// A reference stream can be shared by jobs of the same strategy at
			// different primary timeframes; retain each observer's own identity.
			infos[key][observerKey] = job
		}
	}
	for key, jobs := range groups {
		r.Strategies.SetJobMap(r.defaultAccount, key, jobs)
	}
	for key, jobs := range infos {
		r.Strategies.SetInfoJobMap(r.defaultAccount, key, jobs)
	}
	biz.EnsureTimeSeriesOrderTask(r.BizDeps())
	// Fill notifications (rpc_channels) for execution-backed robots; the callback
	// only enqueues, see Runtime.OrderNotifyCallback.
	biz.InitLocalOrderMgrWithRuntimeDeps(r.BizDeps(), r.OrderNotifyCallback(), false)
	manager, ok := biz.GetOdMgrWithState(r.Trading, r.defaultAccount).(interface{ BindJobs([]*strat.StratJob) error })
	if !ok {
		return errors.New("runtime: legacy shared facade unavailable")
	}
	if remote, ok := manager.(*biz.HubOrderMgr); ok && r.factorLegacyTrader == nil {
		r.OnCloseWait(func() { _ = remote.CleanUp() })
	}
	if err := manager.BindJobs(jobs); err != nil {
		return err
	}
	trader, err := biz.NewTraderWithRuntimeDeps(r.BizDeps())
	if err != nil {
		return err
	}
	r.factorLegacyTrader = &trader
	r.factorLegacySubs = append([]*strat.DataSub(nil), subs...)
	r.bindLiveHooks(jobs)
	return nil
}

func (r *Runtime) feedFactorLegacy(series *orm.DataSeries) error {
	if r.factorLegacyTrader == nil || series == nil {
		return nil
	}
	var matched *strat.DataSub
	for _, sub := range r.factorLegacySubs {
		if sub.Source == series.Source && sub.ExSymbol.ID == series.Sid && sub.TimeFrame == series.TimeFrame {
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
	// Dashboard feed and batch firing, as CryptoTrader.feedDataSeries does before
	// handing the row to the trader; neither can fail or block the feed.
	r.publishSeries(matched, series)
	r.batchFeed(matched, series)
	if !series.IsWarmUp {
		manager := biz.GetOdMgrWithState(r.Trading, r.defaultAccount)
		if err := manager.UpdateByDataSeries(nil, series); err != nil {
			return err
		}
	}
	if err := r.factorLegacyTrader.FeedDataSeries(series); err != nil {
		return err
	}
	if !series.IsWarmUp && series.Closed && r.Strategies.DerivedSubscriptions() != nil {
		r.startDerivedClock()
	}
	return nil
}
