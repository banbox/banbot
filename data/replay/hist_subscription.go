package replay

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// SetSubscriptions installs one static plan of klines and side sources without
// jobs, before replay. If initialization fails, discard the provider; a second
// installation is rejected so a partial plan cannot become a dynamic update.
func (p *HistProvider) SetSubscriptions(subs []source.Subscription) (result *errs.Error) {
	if p.genericSubscriptionsSet || p.replayStarted {
		return errs.NewMsg(core.ErrBadConfig, "generic subscriptions can only be installed once before replay")
	}
	items, err := p.catalog.NormalizeSubscriptions(subs)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if p.compiledSubscriptions == nil {
		timeRange := p.Deps.TimeRange()
		ctx := p.Deps.Context()
		options := source.SubscriptionPlanOptions{PageRows: p.seriesBatchRows, PrefetchRows: p.seriesPrefetchBudget, PageBytes: p.seriesPageBytes}
		if timeRange != nil {
			options.AnchorMS, options.EndMS = timeRange.StartMS, timeRange.EndMS
		}
		requests := make([]source.SubscriptionRequest, 0, len(items))
		for _, sub := range items {
			requests = append(requests, source.SubscriptionRequest{Subscription: sub, Consumer: "historical", Required: true})
		}
		plan, err := p.catalog.CompileSubscriptionPlan(ctx, requests, options)
		if err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
		p.compiledSubscriptions = plan
	}
	pageRows := p.compiledSubscriptions.Options().PageRows
	if pageRows == 0 {
		pageRows = 20_000
	}
	if p.seriesPrefetchBudget > 0 && len(items) > 0 {
		if len(items) > p.seriesPrefetchBudget {
			return errs.NewMsg(core.ErrBadConfig, "series prefetch budget cannot hold one row per subscription")
		}
		pageRows = min(pageRows, p.seriesPrefetchBudget/len(items))
	}
	p.genericSubscriptionsSet = true
	defer func() { p.genericSubscriptionsReady = result == nil }()
	p.genericPageRows = pageRows
	p.genericKlineSubs = make(map[int32][]source.Subscription)
	warms := make(map[int32]map[string]int)
	for _, sub := range items {
		if sub.Source != orm.SeriesSourceKline {
			continue
		}
		if sub.Ins == nil || sub.Ins.Symbol == "" {
			return errs.NewMsg(core.ErrBadConfig, "kline subscription symbol is required")
		}
		pair := sub.Ins.ID
		p.genericKlineSubs[pair] = append(p.genericKlineSubs[pair], sub)
		if warms[pair] == nil {
			warms[pair] = make(map[string]int)
		}
		warms[pair][sub.TimeFrame] = sub.WarmupNum
	}
	for pair, subs := range p.genericKlineSubs {
		if hold, exists := p.GetHolder(pair); exists {
			feeder, ok := hold.(*data.DBSeriesFeeder)
			if !ok {
				return errs.NewMsg(core.ErrBadConfig, "generic kline subscription requires DBSeriesFeeder")
			}
			configureKlineSubscriptions(feeder, subs, pageRows, p.seriesPageBytes)
		}
	}
	if len(warms) > 0 {
		if err := p.SubWarmPairs(warms, false); err != nil {
			return err
		}
	}
	return p.SetSeriesSubs(source.LegacySubscriptions(items))
}

func configureKlineSubscriptions(feeder *data.DBSeriesFeeder, subs []source.Subscription, pageRows int, pageBytes ...int64) {
	if len(subs) == 0 {
		return
	}
	feeder.SeriesFeeder.SetKlineSubscriptionFields(subs)
	fields := feeder.Feeder.SubscriptionFields
	feeder.TfSeriesLoader.SubscriptionFields = fields
	feeder.TfSeriesLoader.BatchRows = pageRows
	if len(pageBytes) > 0 {
		feeder.TfSeriesLoader.BatchBytes = pageBytes[0]
	}
	if feeder.Hour != nil {
		feeder.Hour.SubscriptionFields = fields
		feeder.Hour.BatchRows = pageRows
		feeder.Hour.BatchBytes = feeder.TfSeriesLoader.BatchBytes
	}
}
