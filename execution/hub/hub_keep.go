package hub

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// A Hub holds its accounts in memory: after a restart it refuses every command of a running robot until the account
// is registered again. The ledger (orders, lots, stops, writer claims, lease bindings, policies) is on disk, so the
// registration is all a robot has to send again; its unsent commands are resent under their own identities.

var (
	// HubKeepInterval is how often a kept client asks the Hub whether it still holds the account.
	HubKeepInterval = 2 * time.Second
	// HubKeepGrace is how long the Hub may stay lost before the condition is reported: a restart that is answered
	// at once is not an event.
	HubKeepGrace = 5 * time.Second
)

// hubKeepMaxWait bounds the wait between two registration attempts.
const hubKeepMaxWait = 10 * time.Second

type hubKeeper struct {
	lost   atomic.Bool
	wake   chan struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

// noteFailure marks the Hub of a kept client as lost when err says it is, and marks err accordingly. unsent: the
// request never reached the Hub. accountpkg.ErrHubUnavailable marks only a command that did nothing (unsent, or
// refused because the Hub does not hold the account).
func (c *HubClient) noteFailure(err error, unsent bool) error {
	k := c.keeper.Load()
	if k == nil || !errors.Is(err, ErrHubRequestFailed) && !errors.Is(err, accountpkg.ErrHubAccountNotRegistered) {
		return err
	}
	if k.lost.CompareAndSwap(false, true) {
		select {
		case k.wake <- struct{}{}:
		default:
		}
	}
	if !unsent && !errors.Is(err, accountpkg.ErrHubAccountNotRegistered) {
		return err
	}
	return fmt.Errorf("%w (%w)", err, accountpkg.ErrHubUnavailable)
}

// Keep keeps account registered until Close or the end of ctx. register sends everything the run registered at its
// start and must be idempotent; it is only called by one goroutine of the client at a time. While the Hub cannot be
// reached or does not take the registration, the open condition botstatus.HubUnavailable says so. A second call
// for the same client does nothing.
func (c *HubClient) Keep(ctx context.Context, account ledger.AccountKey, register func(context.Context) error) {
	if c.local != nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	k := &hubKeeper{wake: make(chan struct{}, 1), cancel: cancel, done: make(chan struct{})}
	if !c.keeper.CompareAndSwap(nil, k) {
		cancel()
		return
	}
	goroutine.Go(ctx, "hub.HubClient.Keep", func() {
		defer close(k.done)
		c.keep(ctx, k, account, register)
	})
}

func (c *HubClient) stopKeeping() {
	if k := c.keeper.Load(); k != nil {
		k.cancel()
		<-k.done
	}
}

// stopwatch returns the wall-clock time elapsed since this call.
func stopwatch() func() time.Duration {
	start := time.Now()
	return func() time.Duration { return time.Since(start) }
}

func (c *HubClient) keep(ctx context.Context, k *hubKeeper, account ledger.AccountKey, register func(context.Context) error) {
	wait, backoff := HubKeepInterval, time.Second
	// lostFor is how long the account has been lost; nil while it is held
	var lostFor func() time.Duration
	reported := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-k.wake:
		case <-time.After(wait):
		}
		// a robot another process took over must not register the account under its old configuration
		if botlease.Process().Superseded() {
			wait = HubKeepInterval
			continue
		}
		if !k.lost.Load() {
			// any account command shows whether the Hub still holds the account; its failure marks the loss
			_, _ = c.OrderHaltStatus(ctx, account)
			if !k.lost.Load() {
				wait = HubKeepInterval
				continue
			}
		}
		if lostFor == nil {
			lostFor = stopwatch()
			log.Warn("account hub lost: registering the account again", zap.String("account", account.Account))
		}
		err := register(ctx)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			k.lost.Store(false)
			log.Info("account registered with the hub again", zap.String("account", account.Account), zap.Duration("after", lostFor()))
			if reported {
				botstatus.Clear(botstatus.HubUnavailable, account.Account)
			}
			lostFor, reported = nil, false
			wait, backoff = HubKeepInterval, time.Second
			continue
		}
		what := "registration"
		if errors.Is(err, ErrHubRequestFailed) {
			what = "unreachable"
		}
		if reported || lostFor() >= HubKeepGrace {
			botstatus.Set(botstatus.HubUnavailable, account.Account,
				"account hub unavailable: exits and stops cannot be placed and new entries are held",
				map[string]any{"what": what})
			if !reported {
				reported = true
				log.Error("account hub unavailable: exits and stops cannot be placed and new entries are held",
					zap.String("account", account.Account), zap.String("reason", what), zap.Error(err))
			}
		}
		wait, backoff = backoff, min(backoff*2, hubKeepMaxWait)
	}
}

// Lost reports that a kept client's Hub did not answer, or no longer holds the account, and the registration has not
// been taken again.
func (c *HubClient) Lost() bool {
	k := c.keeper.Load()
	return k != nil && k.lost.Load()
}
