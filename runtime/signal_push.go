package runtime

import (
	"slices"
	"sync"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rpc"
	"go.uber.org/zap"
)

var (
	signalPushMu sync.Mutex
	signalPush   = map[*Runtime]*rpc.SignalPusher{}
	// signalPushSink replaces the bansite connection; tests only.
	signalPushSink = map[*Runtime]func(*rpc.SignalOrderMsg) error{}
)

// signalPushConfig returns the active signal_push config, or nil when the
// runtime is not a real-money live runtime or the push is disabled/incomplete.
func (r *Runtime) signalPushConfig() *config.SignalPushConfig {
	if r == nil || r.Config == nil || r.Core == nil || !r.Core.IsReal() {
		return nil
	}
	view := r.Config.View()
	if view == nil || view.SignalPush == nil {
		return nil
	}
	cfg := view.SignalPush
	if !cfg.Enable || cfg.Secret == "" {
		return nil
	}
	if len(cfg.Accounts) > 0 && !slices.Contains(cfg.Accounts, r.defaultAccount) {
		return nil
	}
	return cfg
}

// signalPusher returns the runtime's pusher, creating it on first use. The
// connection itself is dialed by the pusher's worker, never by the caller.
func (r *Runtime) signalPusher(cfg *config.SignalPushConfig) *rpc.SignalPusher {
	signalPushMu.Lock()
	if p := signalPush[r]; p != nil {
		signalPushMu.Unlock()
		return p
	}
	logger := func() *zap.Logger { return r.Core.Log() }
	var p *rpc.SignalPusher
	if sink := signalPushSink[r]; sink != nil {
		p = rpc.NewSignalPusher(sink, 0, logger)
	} else {
		p = rpc.StartSignalPush(r.Core, cfg, r.Config.View().Name, "", logger)
	}
	signalPush[r] = p
	signalPushMu.Unlock()
	// Registered outside the lock: OnClose may run the callback at once.
	r.OnClose(func() {
		p.Stop()
		signalPushMu.Lock()
		delete(signalPush, r)
		delete(signalPushSink, r)
		signalPushMu.Unlock()
	})
	return p
}

// signalMaxDelay resolves the follow delay of one order leg.
func (r *Runtime) signalMaxDelay(od *ormo.InOutOrder, cfg *config.SignalPushConfig) int32 {
	var stratSecs int32
	if r.Strategies != nil {
		if stgy := r.Strategies.Get(int32(od.Sid), od.Strategy); stgy != nil {
			stratSecs = stgy.SignalMaxDelaySecs
		}
	}
	return ords.ResolveSignalMaxDelay(od, stratSecs, cfg.MaxDelaySecs)
}

// buildSignalMsg returns the message to push for a filled leg, or nil.
func (r *Runtime) buildSignalMsg(od *ormo.InOutOrder, isEnter bool, cfg *config.SignalPushConfig) *rpc.SignalOrderMsg {
	if od == nil || cfg == nil {
		return nil
	}
	if len(cfg.Strategies) > 0 && !slices.Contains(cfg.Strategies, od.Strategy) {
		return nil
	}
	msg, ok := ords.NewSignalOrderMsg(od, isEnter, cfg.Secret, r.signalMaxDelay(od, cfg), true)
	if !ok {
		return nil
	}
	return msg
}

// pushSignalOrder enqueues the filled leg for bansite. It is called under the
// order managers' locks, so it only builds the message and enqueues it.
func (r *Runtime) pushSignalOrder(od *ormo.InOutOrder, isEnter bool, account string) {
	cfg := r.signalPushConfig()
	if cfg == nil {
		return
	}
	msg := r.buildSignalMsg(od, isEnter, cfg)
	if msg == nil {
		return
	}
	if p := r.signalPusher(cfg); p == nil || !p.Enqueue(msg) {
		r.Core.Log().Warn("signal push dropped", zap.String("account", account), zap.String("local_id", msg.LocalID))
	}
}

// resendOpenSignalEntries re-sends the entry legs of orders still open after a
// restart; bansite upserts by local_id, so already known legs are harmless.
func (r *Runtime) resendOpenSignalEntries() {
	cfg := r.signalPushConfig()
	if cfg == nil || r.Orders == nil {
		return
	}
	odMap, lock := r.Orders.GetOpenODs(r.defaultAccount)
	lock.Lock()
	var msgs []*rpc.SignalOrderMsg
	for _, od := range odMap {
		if msg := r.buildSignalMsg(od, true, cfg); msg != nil {
			msgs = append(msgs, msg)
		}
	}
	lock.Unlock()
	if len(msgs) == 0 {
		return
	}
	p := r.signalPusher(cfg)
	for _, msg := range msgs {
		p.Enqueue(msg)
	}
}
