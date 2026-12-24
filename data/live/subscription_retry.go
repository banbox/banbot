package live

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// An optional source that failed is subscribed again: after sourceRetryFirst, doubling to sourceRetryMax, and
// from sourceRetryFirst again once a subscription held for sourceRetryMax. Rows missed meanwhile are not
// replayed.
var (
	sourceRetryFirst = 5 * time.Second
	sourceRetryMax   = 5 * time.Minute
)

// sourceRestart subscribes one optional group of a plan again.
type sourceRestart struct {
	catalog *source.DataSourceCatalog
	subs    []*orm.Subscription
	version string
	schema  string
	// warm reads and delivers the history the source warms from before it is subscribed again; nil once it has
	// been delivered, or when the start-up warm-up succeeded.
	warm func(context.Context) (final bool, err error)
}

// retryGroupLocked schedules the replacement of a failed optional group (s.mu held).
func (s *SubscriptionInstallation) retryGroupLocked(failed *liveSourceGroup, cause error) {
	if s.state == installClosed || s.ctx.Err() != nil {
		return
	}
	if failed.restart == nil {
		botstatus.Set(botstatus.SourceDown, failed.name, fmt.Sprintf("data source %s is off until the bot restarts: its data is missing", failed.name),
			map[string]any{"source": failed.name, "retrying": false})
		log.Warn("optional data source failed and stays off until restart", zap.String("source", failed.name), zap.Error(cause))
		return
	}
	delay := failed.retryDelay * 2
	if delay == 0 {
		delay = sourceRetryFirst
	}
	delay = min(delay, sourceRetryMax)
	botstatus.Set(botstatus.SourceDown, failed.name, fmt.Sprintf("data source %s is down and retried: its data is missing", failed.name),
		map[string]any{"source": failed.name, "retrying": true})
	log.Warn("optional data source failed; subscribing again", zap.String("source", failed.name), zap.Duration("in", delay), zap.Error(cause))
	s.producers.Add(1)
	goroutine.Go(s.ctx, "live.SubscriptionInstallation.retryGroup", func() {
		defer s.producers.Done()
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(delay):
		}
		select {
		case <-s.ctx.Done():
			return
		case <-s.ready:
		}
		s.restartGroup(failed, delay)
	})
}

// restartGroup replaces failed by a fresh group of the same streams and subscribes it.
func (s *SubscriptionInstallation) restartGroup(failed *liveSourceGroup, delay time.Duration) {
	ctx, cancel := context.WithCancel(s.ctx)
	group := &liveSourceGroup{installation: s, name: failed.name, ctx: ctx, cancel: cancel, streams: failed.streams,
		consumers: failed.consumers, restart: failed.restart, retryDelay: delay}
	s.mu.Lock()
	if s.state == installClosed {
		s.mu.Unlock()
		cancel()
		return
	}
	s.groups[group.name] = group
	s.mu.Unlock()
	restart := group.restart
	current := restart.catalog.GetDataSource(group.name)
	version, schema, err := source.SourcePlanIdentity(current)
	if err == nil && (version != restart.version || schema != restart.schema) {
		log.Error("optional data source changed after plan compilation; it stays off until restart", zap.String("source", group.name))
		cancel()
		return
	}
	if err != nil {
		s.reportGroup(group, err)
		return
	}
	if restart.warm != nil {
		final, err := restart.warm(group.ctx)
		if err != nil {
			if final {
				s.mu.Lock()
				group.restart = nil
				s.mu.Unlock()
			}
			s.reportGroup(group, err)
			return
		}
		restart.warm = nil
	}
	if managed, ok := current.(ManagedLiveSource); ok {
		handle, err := managed.SubscribeManaged(group.ctx, restart.subs, group)
		if handle != nil {
			s.addManaged(group, handle)
		}
		if err == nil && handle == nil {
			err = fmt.Errorf("source %s did not return an owned subscription", group.name)
		}
		if err != nil {
			s.reportGroup(group, fmt.Errorf("source %s subscription: %w", group.name, err))
			return
		}
		s.restored(group)
		return
	}
	// a legacy producer says nothing until it fails or emits
	s.restored(group)
	if err := current.SubscribeLive(group.ctx, restart.subs, group); err != nil && group.ctx.Err() == nil {
		s.reportGroup(group, fmt.Errorf("source %s subscription: %w", group.name, err))
	}
}

func (s *SubscriptionInstallation) restored(group *liveSourceGroup) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if group.disabled || s.state == installClosed {
		return
	}
	// held long enough, a later failure starts from the short delay again
	time.AfterFunc(sourceRetryMax, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		group.retryDelay = 0
	})
	s.degraded = slices.DeleteFunc(s.degraded, func(d source.SubscriptionDegradation) bool { return d.Source == group.name })
	botstatus.Clear(botstatus.SourceDown, group.name)
	log.Info("optional data source subscribed again", zap.String("source", group.name))
}
