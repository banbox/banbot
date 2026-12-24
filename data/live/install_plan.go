package live

import (
	"context"
	"fmt"

	"slices"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
)

// InstallLivePlan prepares every group before starting producers. Managed
// sources report startup success synchronously. Legacy SubscribeLive adapters
// run under a cancellable context and must join their own producers before
// returning, or implement ManagedLiveSource for an explicit lifetime handle.
func InstallLivePlan(ctx context.Context, c *source.DataSourceCatalog, plan *source.SubscriptionPlan, sink source.DataSink) (*SubscriptionInstallation, error) {
	installation, err := prepareLivePlan(ctx, c, plan, sink, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := warmupLive(plan, installation); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	if err := installation.verify(plan); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	if err := installation.activate(); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	return installation, nil
}

// PrepareLivePlan owns and warms a side-source candidate while retaining its
// bounded startup queue. It emits no live callbacks until Activate. Kline
// feeder replacement requires a provider-specific generation contract.
func PrepareLivePlan(ctx context.Context, c *source.DataSourceCatalog, plan *source.SubscriptionPlan, sink source.DataSink) (*SubscriptionInstallation, error) {
	if plan == nil {
		return nil, fmt.Errorf("subscription plan is required")
	}
	for _, stream := range plan.Streams() {
		if stream.Subscription.Source == orm.SeriesSourceKline {
			return nil, fmt.Errorf("prepared replacement requires side sources; kline generation replacement is unavailable")
		}
	}
	installation, err := prepareLivePlan(ctx, c, plan, sink, nil, nil)
	if err == nil {
		err = warmupLive(plan, installation)
	}
	if err == nil {
		err = installation.verify(plan)
	}
	if err != nil {
		if installation != nil {
			installation.Stop()
			_ = installation.Join()
		}
		return nil, err
	}
	return installation, nil
}

func prepareLivePlan(ctx context.Context, c *source.DataSourceCatalog, plan *source.SubscriptionPlan, sink source.DataSink, stopProvider, joinProvider func()) (*SubscriptionInstallation, error) {
	if sink == nil {
		return nil, fmt.Errorf("subscription sink is required")
	}
	if plan == nil || plan.Catalog() != c {
		return nil, fmt.Errorf("subscription plan belongs to another source catalog")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ownedCtx, cancel := context.WithCancel(ctx)
	installation := &SubscriptionInstallation{ctx: ownedCtx, cancel: cancel, sink: sink, errors: make(chan error, 1), ready: make(chan struct{}), groups: make(map[string]*liveSourceGroup), degraded: slices.Clone(plan.Degraded())}
	installation.stopProvider, installation.joinProvider = stopProvider, joinProvider
	installation.startupBudget = plan.Options().PrefetchRows
	if installation.startupBudget == 0 {
		installation.startupBudget = plan.Options().PageRows * max(1, len(plan.Streams()))
	}
	groups := make(map[string][]*orm.Subscription)
	for _, stream := range plan.Streams() {
		sub := stream.Subscription
		if sub.Source != orm.SeriesSourceKline {
			cp := sub
			groups[sub.Source] = append(groups[sub.Source], &cp)
			group := installation.groups[sub.Source]
			if group == nil {
				groupCtx, groupCancel := context.WithCancel(ownedCtx)
				group = &liveSourceGroup{installation: installation, name: sub.Source, ctx: groupCtx, cancel: groupCancel, streams: make(map[orm.StreamKey]bool)}
				installation.groups[sub.Source] = group
			}
			group.required = group.required || source.StreamRequired(stream)
			group.streams[sub.Key()] = true
			for _, consumer := range stream.Consumers {
				group.consumers = source.MergeSubscriptionConsumer(group.consumers, consumer)
			}
		}
	}
	for _, stream := range plan.Streams() {
		if group := installation.groups[stream.Subscription.Source]; group != nil && !group.required && group.restart == nil {
			group.restart = &sourceRestart{catalog: c, subs: groups[group.name], version: stream.SourceVersion, schema: stream.SchemaHash}
		}
	}
	var legacy []string
	for _, stream := range plan.Streams() {
		name := stream.Subscription.Source
		if name == orm.SeriesSourceKline {
			continue
		}
		version, schema, err := source.SourcePlanIdentity(c.GetDataSource(name))
		if err == nil && (version != stream.SourceVersion || schema != stream.SchemaHash) {
			err = fmt.Errorf("source %s changed after plan compilation", name)
		}
		if err != nil {
			group := installation.groups[name]
			if group.required {
				cancel()
				return nil, err
			}
			installation.reportGroup(group, err)
		}
	}
	if plan.Options().RequireManagedLive {
		for name := range groups {
			if _, ok := c.GetDataSource(name).(ManagedLiveSource); !ok {
				err := fmt.Errorf("source %s requires an explicit managed readiness and join contract", name)
				group := installation.groups[name]
				if group.required {
					cancel()
					return nil, err
				}
				group.restart = nil
				installation.reportGroup(group, err)
			}
		}
	}
	goroutine.Go(ownedCtx, "live.prepareLivePlan", func() { <-ownedCtx.Done(); installation.Stop() })
	installation.begin()
	for _, name := range source.SortedSourceNames(groups) {
		group := installation.groups[name]
		installation.mu.Lock()
		disabled := group.disabled
		installation.mu.Unlock()
		if disabled {
			continue
		}
		source := c.GetDataSource(name)
		if managed, ok := source.(ManagedLiveSource); ok {
			handle, err := managed.SubscribeManaged(group.ctx, groups[name], group)
			if handle != nil {
				installation.addManaged(group, handle)
			}
			if err == nil && handle == nil {
				err = fmt.Errorf("source %s did not return an owned subscription", name)
			}
			if err != nil {
				err = fmt.Errorf("source %s startup: %w", name, err)
				if !group.required {
					installation.reportGroup(group, err)
					_ = group.join()
					continue
				}
				installation.Stop()
				_ = installation.Join()
				return nil, err
			}
		} else {
			legacy = append(legacy, name)
		}
	}
	installation.producers.Add(len(legacy))
	for _, name := range legacy {
		group := installation.groups[name]
		goroutine.Go(ctx, "live.prepareLivePlan#2", func() {
			defer installation.producers.Done()
			err := c.GetDataSource(name).SubscribeLive(group.ctx, groups[name], group)
			if err != nil && group.ctx.Err() == nil {
				installation.reportGroup(group, fmt.Errorf("source %s subscription: %w", name, err))
			}
		})
	}
	return installation, nil
}
