package entry

import (
	"context"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/notify/channel"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// shutdownNotifyWait bounds how long process exit may wait for the "bot stop"
// message to be handed to the notification channels.
const shutdownNotifyWait = 3 * time.Second

// attachRuntimeNotifications wires the notification session of an
// execution-backed robot runtime: it starts the rpc channels in the background
// (so Telegram commands work from startup) and adds the exception-alert log
// core to the runtime logger, as configureRuntimeLogger does on the
// paths. The returned function sends the shutdown status message (bounded wait)
// and must be deferred after the runtime's Close/Join defer so it runs first.
// Nothing here can fail the robot.
func attachRuntimeNotifications(rt *runtimepkg.Runtime) func() {
	if rt == nil || rt.Notifications == nil || rt.Core == nil {
		return func() {}
	}
	if core := rt.ExcNotifyCore(); core != nil {
		rt.Core.SetLogger(rt.Core.Log().WithOptions(zap.WrapCore(func(base zapcore.Core) zapcore.Core {
			return zapcore.NewTee(base, core)
		})))
	}
	// the execution account logs on the process logger: its operator alerts are forwarded from there
	restore := func() {}
	if core := rt.ExcNotifyCore(); core != nil {
		previous := log.L()
		install := func(logger *zap.Logger) {
			log.ReplaceGlobals(logger, &log.ZapProperties{Core: logger.Core(), Level: zap.NewAtomicLevelAt(logger.Level())})
		}
		install(previous.WithOptions(zap.WrapCore(func(base zapcore.Core) zapcore.Core {
			return zapcore.NewTee(base, alertOnly{core})
		})))
		restore = func() { install(previous) }
	}
	return func() {
		rt.NotifyShutdown(shutdownNotifyWait)
		restore()
	}
}

// alertOnly passes to its core only the error entries marked account.AlertKey.
type alertOnly struct{ zapcore.Core }

func (c alertOnly) With(fields []zapcore.Field) zapcore.Core { return alertOnly{c.Core.With(fields)} }

func (c alertOnly) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c alertOnly) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	for _, field := range fields {
		if field.Key == account.AlertKey {
			return c.Core.Write(ent, fields)
		}
	}
	return nil
}

// freezePollInterval is how often a live robot looks whether its account was frozen.
const freezePollInterval = 15 * time.Second

// watchRiskFreeze notifies every risk freeze of the robot's account once, one in force at start included: a
// frozen account keeps running and trades nothing, which nobody would notice from the outside.
func watchRiskFreeze(ctx context.Context, every time.Duration, read func(context.Context) *account.RiskFreeze, post func(account.RiskFreeze)) {
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	var notified int64
	for {
		if freeze := read(ctx); freeze != nil && freeze.SinceMS != notified {
			notified = freeze.SinceMS
			post(*freeze)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// startFreezeWatch runs watchRiskFreeze for a started robot; the returned function stops it.
func startFreezeWatch(ctx context.Context, rt *runtimepkg.Runtime, name string) func() {
	if rt == nil || rt.Notifications == nil || rt.Notifier() == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	read := func(ctx context.Context) *account.RiskFreeze {
		bound := rt.BizDeps().DashboardLedger(false).Read(ctx)
		if bound.Snapshot == nil || !bound.Snapshot.RiskFrozen {
			return nil
		}
		return bound.RiskFreeze(ctx)
	}
	goroutine.Go(ctx, "entry.watchRiskFreeze", func() {
		defer close(done)
		watchRiskFreeze(ctx, freezePollInterval, read, func(freeze account.RiskFreeze) {
			rt.Notifier().Post(map[string]interface{}{
				"type": channel.MsgTypeException, "account": name,
				"status": "the account is frozen and trades nothing until it is repaired on the risk page: " + freeze.Reason,
			})
		})
	})
	return func() { cancel(); <-done }
}
