package live

import (
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// SetKlineSubscriptions installs typed kline projections before startup warmup.
// Existing feeder projections and timeframes are retained for other consumers.
// Side-source subscriptions are owned by the caller's source catalog runtime.
func (p *LiveProvider) SetKlineSubscriptions(subs []source.Subscription) *errs.Error {
	if p == nil || p.catalog == nil || p.klineSubscriptionsSet {
		return errs.NewMsg(core.ErrBadConfig, "live kline subscriptions require one startup plan and catalog")
	}
	items, err := p.catalog.NormalizeSubscriptions(subs)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	byPair := make(map[int32][]source.Subscription)
	warms := make(map[int32]map[string]int)
	for _, sub := range items {
		if sub.Source != orm.SeriesSourceKline {
			return errs.NewMsg(core.ErrBadConfig, "live kline installer cannot subscribe source %s", sub.Source)
		}
		pair := sub.Ins.ID
		byPair[pair] = append(byPair[pair], sub)
		if warms[pair] == nil {
			warms[pair] = make(map[string]int)
		}
		warms[pair][sub.TimeFrame] = max(warms[pair][sub.TimeFrame], sub.WarmupNum)
	}
	if len(items) > 0 && p.NewFeeder == nil {
		return errs.NewMsg(core.ErrBadConfig, "live kline feeder factory is unavailable")
	}
	if len(items) == 0 {
		p.klineSubscriptionsSet = true
		return nil
	}
	configure := func(feeder data.IDataFeeder, subs []source.Subscription) *errs.Error {
		projected, ok := feeder.(interface{ SetKlineSubscriptionFields([]source.Subscription) })
		if !ok {
			return errs.NewMsg(core.ErrBadConfig, "live kline projection requires SeriesFeeder")
		}
		projected.SetKlineSubscriptionFields(subs)
		return nil
	}
	for pair, subs := range byPair {
		if feeder, ok := p.GetHolder(pair); ok {
			if err := configure(feeder, subs); err != nil {
				return err
			}
		}
	}
	newFeeder := p.NewFeeder
	p.NewFeeder = func(ins *orm.Instrument, tfs []string) (data.IDataFeeder, *errs.Error) {
		feeder, err := newFeeder(ins, tfs)
		if err != nil {
			return nil, err
		}
		if err := configure(feeder, byPair[ins.ID]); err != nil {
			return nil, err
		}
		return feeder, nil
	}
	p.klineSubscriptionsSet = true
	return p.SubWarmPairs(warms, false)
}
