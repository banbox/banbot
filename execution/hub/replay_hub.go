package hub

import (
	"context"
	"encoding/json"
	"errors"

	accountpkg "github.com/banbox/banbot/execution/account"
)

// ReplayHub exposes the SharedAccount of a backtest (mixed factor + time-series replay) through an in-process
// Hub, so the replay trades through the same order manager as a live robot (biz/orders TSOrderMgr with its replay
// committer). Unlike EmbeddedHub it is driven entirely by the simulated clock: the owner takes its decision
// times from clock, no ticker or other goroutine runs, and pending execution advances only when the manager
// asks (AdvancePending), so a replay stays deterministic and single-threaded. It never owns the account.
type ReplayHub struct {
	hub  *Hub
	port *LocalHubPort
}

// NewReplayHub registers account on a fresh Hub that reads time from clock (milliseconds).
func NewReplayHub(parent context.Context, account *accountpkg.SharedAccount, clock func() int64) (*ReplayHub, error) {
	if parent == nil || account == nil || clock == nil {
		return nil, errors.New("execution: replay hub needs a context, an account and a clock")
	}
	hub, err := NewHub(func(context.Context, HubAccountRegistration) (HubAccountBinding, error) {
		return HubAccountBinding{Account: account, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		return nil, err
	}
	account.SetPendingPruning(true)
	hub.SetClock(clock)
	hub.SetPendingFeedAdmission(func(context.Context, HubPendingFeed) error { return nil })
	if err := hub.Register(parent, HubAccountRegistration{Account: account.AccountKey(), Env: "dry_run", Configuration: json.RawMessage(`{"replay":true}`)}); err != nil {
		return nil, errors.Join(err, hub.Close())
	}
	return &ReplayHub{hub: hub, port: NewLocalHubPort(hub)}, nil
}

// Port is the robot-side command surface of the replay account.
func (r *ReplayHub) Port() *LocalHubPort { return r.port }

// Close stops the Hub; the account stays with its builder.
func (r *ReplayHub) Close() error {
	r.port.Close()
	return r.hub.Close()
}
