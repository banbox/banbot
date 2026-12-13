package runtime

import (
	"slices"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/config"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/orm/ormo"
	"go.uber.org/zap"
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
	r.svc.mu.Lock()
	if p := r.svc.signalPusher; p != nil {
		r.svc.mu.Unlock()
		return p
	}
	logger := func() *zap.Logger { return r.Core.Log() }
	var p *rpc.SignalPusher
	if sink := r.svc.signalSink; sink != nil {
		p = rpc.NewSignalPusher(sink, 0, logger)
	} else {
		p = rpc.StartSignalPush(r.Core, cfg, r.Config.View().Name, "", logger)
	}
	r.svc.signalPusher = p
	r.svc.mu.Unlock()
	// Registered outside the lock: OnClose may run the callback at once.
	r.OnClose(func() {
		p.Stop()
		r.svc.mu.Lock()
		if r.svc.signalPusher == p {
			r.svc.signalPusher = nil
		}
		r.svc.signalSink = nil
		r.svc.mu.Unlock()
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
	if r.Symbols != nil {
		ins := r.Symbols.BySID(int32(od.Sid))
		market, venue := "", ""
		if m := r.Symbols.MarketFor(ins); ins != nil && m != nil {
			market, venue = m.Label, m.TradeVenueID()
		}
		ords.ApplySignalInstrument(msg, ins, market, venue)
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
