package source

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/errs"
)

// Subscription describes a data dependency without creating a strategy job.
// Fields retain their source types; SeriesFields selects only numeric views.
type Subscription = orm.Subscription

// NormalizeSubscriptions validates, unions fields and takes the maximum warmup
// for each source/SID/timeframe. It never changes the caller's subscriptions.
func (c *DataSourceCatalog) NormalizeSubscriptions(subs []Subscription) ([]Subscription, error) {
	seen := make(map[string]*orm.Subscription)
	for _, sub := range subs {
		normalized, err := validateBootstrapSubWithCatalog(c, &sub)
		if err != nil {
			return nil, err
		}
		if normalized.Source != orm.SeriesSourceKline {
			src := c.GetDataSource(normalized.Source)
			if src == nil {
				return nil, fmt.Errorf("data source %q is not registered", normalized.Source)
			}
			if _, tfErr := ResolveSourceSeriesInfo(src, normalized.TimeFrame); tfErr != nil {
				return nil, fmt.Errorf("%s", tfErr.Short())
			}
		}
		if normalized.Frequency != orm.FrequencyEvent {
			if _, err := ThirdPartyWarmupStart([]*orm.Subscription{normalized}, 0); err != nil {
				return nil, err
			}
		}
		MergeDataSub(seen, normalized)
	}
	var result []Subscription
	for _, sub := range SortedDataSubs(seen) {
		result = append(result, Subscription(*sub))
	}
	return result, nil
}

func LegacySubscriptions(subs []Subscription) []*orm.Subscription {
	result := make([]*orm.Subscription, 0, len(subs))
	for _, sub := range subs {
		cp := sub
		result = append(result, &cp)
	}
	return result
}

// EnsureSubscriptionsRange reuses the existing source/coverage path.
func (c *DataSourceCatalog) EnsureSubscriptionsRange(ctx context.Context, repo series.SeriesRepo, subs []Subscription, startMS, endMS int64) *errs.Error {
	items, err := c.NormalizeSubscriptions(subs)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return c.EnsureSeriesSubsRange(ctx, repo, LegacySubscriptions(items), startMS, endMS)
}
