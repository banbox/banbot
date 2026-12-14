package entry

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/notify"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// scriptShared is the process-wide script store and registry. All live
// runtimes of one process share it, so activate/rollback reaches the strategy
// adapter, the signal runner, ScriptFilter and the MCP tools at once.
type scriptShared struct {
	dir     string
	store   script.Store
	reg     *script.Registry
	backend *scriptmcp.Backend
	// host is the strategy-side wiring every Runtime of the process borrows (Process.SetScriptHost).
	host *stratjs.Host
	// preauth is the pre-authorization store of the data dir, opened by the first live runtime and bound
	// to every runtime's TradingState (nil until then). Guarded by preauthMu.
	preauth   *control.ScriptPreAuthGuard
	preauthMu sync.Mutex
	// deps is the runtime bound into read-only providers (MCP script_run, ScriptFilter). Live processes run one
	// runtime per account, the latest started one serves research reads.
	deps atomic.Pointer[biz.RuntimeDeps]
	// allowReal mirrors api_server.mcp.allow_real_account of the latest started runtime (default false:
	// real-account script trade stays off).
	allowReal atomic.Pointer[func() bool]
}

// attach hands the script wiring to a runtime Process: the strategy adapter host and the ScriptFilter host that
// every Runtime it creates afterwards carries.
func (sh *scriptShared) attach(process *runtimepkg.Process) {
	if sh == nil || process == nil {
		return
	}
	process.SetScriptHost(sh.host)
	process.SetScriptFilterHost(scriptFilterHost{sh: sh})
}

// installScriptHost builds the Root's shared script store (once per data dir) and its strategy adapter,
// ScriptFilter and notification wiring, so backtests, the dev server and live runtimes of the Root all resolve
// `js:` strategies and ScriptFilter from the same registry (scriptShared.attach hands it to a runtime Process).
// Idempotent; an empty dataDir is a no-op.
func (r *Root) installScriptHost(dataDir string) (*scriptShared, error) {
	if r == nil || dataDir == "" {
		return nil, nil
	}
	r.scriptHostMu.Lock()
	defer r.scriptHostMu.Unlock()
	dir := filepath.Join(dataDir, "scripts")
	if r.scriptHost != nil && r.scriptHost.dir == dir {
		return r.scriptHost, nil
	}
	store, reg, loadErr := r.scripts.Get(dir)
	if loadErr != nil {
		// A corrupt script must not stop trading: log and continue with
		// whatever loaded; the failing name stays inactive.
		log.Warn("script registry: some scripts failed to load", zap.Error(loadErr))
	}
	backend := scriptmcp.NewBackend(store, reg)
	stratjs.Register()
	host := stratjs.NewHost()
	host.SetSource(stratjs.NewRegistrySource(reg))
	sh := &scriptShared{dir: dir, store: store, reg: reg, backend: backend, host: host}
	host.SetNotifier(sh.stratNotifier)
	r.scriptHost = sh
	return sh, nil
}

// readProviders returns read-only providers over the installed runtime
// (empty providers when none is installed yet).
func (sh *scriptShared) readProviders(asOfMS int64) script.Providers {
	deps := sh.deps.Load()
	if deps == nil {
		return script.Providers{}
	}
	dr := hosts.NewDataReader(hosts.DataDeps{Runtime: deps.DataDeps()}, hosts.DataOptions{})
	return script.Providers{Data: dr}
}

// startScriptHost wires one live runtime: shared store, read providers and the
// signal runner. It must run BEFORE trader.StartWebAPI so the MCP registry sees
// the script environment. Returns a plain error (no typed nil).
func (r *Root) startScriptHost(trader *runtimepkg.LiveShell) error {
	deps := trader.RuntimeDependencies()
	if deps == nil || deps.Config == nil || deps.Config.DataDir() == "" {
		return nil // not runtime-bound (no runtime binding): scripts stay disabled
	}
	sh, err := r.installScriptHost(deps.Config.DataDir())
	if err != nil || sh == nil {
		return err
	}
	if err := installScriptPreAuth(r.kill, sh, deps, sh.host); err != nil {
		return err
	}
	scriptmcp.BindLiveEnv(deps.Trading, &scriptmcp.Env{
		Kind: "live", Store: sh.backend, Registry: sh.backend,
		Providers: func(context.Context) script.Providers { return sh.readProviders(0) },
	})
	sh.deps.Store(deps)
	if _, sErr := runtimepkg.StartScriptSignal(trader, runtimepkg.ScriptSignalOptions{Registry: sh.reg, Store: sh.store}); sErr != nil {
		return sErr
	}
	return nil
}

// stratNotifier delivers ctx.notify of strategy-slot scripts through the
// runtime notification channels.
func (sh *scriptShared) stratNotifier(ctx context.Context, name string, job *strat.StratJob, n script.Notice) error {
	deps := sh.deps.Load()
	if deps == nil {
		return nil // no live runtime: nothing to deliver through
	}
	msg := notify.Message{Type: notify.MsgTypeScriptNotify, Fields: map[string]any{
		"script": name, "level": n.Level, "text": n.Message,
	}}
	if job != nil {
		msg.Account = job.Account
		msg.Fields["timeframe"] = job.TimeFrame
		if job.Ins != nil {
			msg.Fields["symbol"] = job.Ins.Symbol
		}
	}
	notify.Send(ctx, deps.Notifications, msg)
	return nil
}

// scriptFilterHost binds goods.ScriptFilter to the shared registry.
type scriptFilterHost struct{ sh *scriptShared }

func (h scriptFilterHost) Program(name string) (*script.Program, bool) {
	p := h.sh.reg.Get(name)
	return p, p != nil
}

func (h scriptFilterHost) Providers(deps *goods.FilterContext, timeMS int64) script.Providers {
	return h.sh.readProviders(timeMS)
}

// installScriptPreAuth opens the pre-authorization store under the data dir
// (once per process), binds it to this runtime's TradingState and its
// notifier, binds allow_real_account and injects the strategy-slot
// authorizer. The signal-slot path reaches the same guard through the remote
// command service.
func installScriptPreAuth(kill *core.KillSwitch, sh *scriptShared, deps *biz.RuntimeDeps, host *stratjs.Host) error {
	cfg := deps.Config
	allow := func() bool {
		v := deps.ConfigView()
		return v != nil && v.APIServer != nil && v.APIServer.MCP.AllowRealAccount
	}
	sh.allowReal.Store(&allow)
	sh.preauthMu.Lock()
	defer sh.preauthMu.Unlock()
	g := sh.preauth
	if g == nil {
		dir, err := filepath.Abs(filepath.Join(cfg.DataDir(), "scripts"))
		if err != nil {
			return err
		}
		if g, err = control.OpenScriptPreAuthGuard(kill, dir); err != nil {
			return err
		}
		g.AllowRealAccount = func() bool {
			if fn := sh.allowReal.Load(); fn != nil {
				return (*fn)()
			}
			return false
		}
		sh.preauth = g
	}
	g.SetNotifier(deps.Notifications)
	control.BindScriptPreAuth(deps.Trading, g)
	host.SetTradeAuthorizer(scriptTradeAuthorizer(g))
	return nil
}

// scriptTradeAuthorizer is the strategy-slot entry of the guard's intent check.
// Paper and dry_run accounts only honor the kill-switch pause; a refusal is
// an error the strategy adapter logs without counting a script failure.
func scriptTradeAuthorizer(g *control.ScriptPreAuthGuard) func(stratjs.TradeRequest) (func(), error) {
	return func(req stratjs.TradeRequest) (func(), error) {
		if !req.Real {
			if why := g.KillSwitchPaused(); why != "" {
				return nil, errors.New("script trade paused: " + why)
			}
			return nil, nil
		}
		in := req.Intent
		if in.Symbol == "" {
			in.Symbol = req.Symbol
		}
		resv, err := g.CheckIntent(in, req.Account, req.Script, req.Hash, req.Notional, req.Carrier)
		if err != nil {
			return nil, err
		}
		return resv.Release, nil
	}
}
