package replay

import (
	"context"
	"fmt"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
)

func (p *HistProvider) InstallSubscriptionPlan(ctx context.Context, plan *source.SubscriptionPlan) error {
	if p == nil {
		return fmt.Errorf("historical provider is required")
	}
	if err := plan.ValidateFor(p.catalog); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.SetSeriesPrefetch(plan.Options().PageRows, plan.Options().PrefetchRows); err != nil {
		return err
	}
	if err := p.SetSeriesPageBytes(plan.Options().PageBytes); err != nil {
		return err
	}
	p.compiledSubscriptions = plan
	if err := p.SetSubscriptions(plan.Subscriptions()); err != nil {
		p.compiledSubscriptions = nil
		return err
	}
	return nil
}

func (p *HistProvider) subscriptionWarmupStart(ctx context.Context, sub *orm.Subscription, anchorMS int64) (int64, error) {
	if plan := p.compiledSubscriptions; plan != nil && plan.Options().AnchorMS == anchorMS {
		for _, stream := range plan.Streams() {
			if stream.Subscription.Key() == sub.Key() {
				return stream.WarmupStartMS, nil
			}
		}
	}
	return p.catalog.SubscriptionWarmupStart(ctx, []*orm.Subscription{sub}, anchorMS)
}
