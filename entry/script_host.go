package entry

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/rpc"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/scriptmcp"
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
}

var (
	scriptSharedMu sync.Mutex
	scriptSharedV  *scriptShared
	// scriptDeps is the runtime bound into read-only providers (MCP script_run,
	// ScriptFilter). Live processes run one runtime per account, the latest
	// installed one serves research reads.
	scriptDeps struct {
		sync.RWMutex
		deps *biz.RuntimeDeps
	}
)

// installScriptHost builds the shared script store (once per data dir) and
// injects it into the strategy adapter, ScriptFilter and notifications, so
// backtests, the dev server and live runtimes all resolve `js:` strategies and
// ScriptFilter from the same registry. Idempotent; an empty dataDir is a no-op.
func installScriptHost(dataDir string) (*scriptShared, error) {
	if dataDir == "" {
		return nil, nil
	}
	scriptSharedMu.Lock()
	defer scriptSharedMu.Unlock()
	dir := filepath.Join(dataDir, "scripts")
	if scriptSharedV != nil && scriptSharedV.dir == dir {
		return scriptSharedV, nil
	}
	store, reg, loadErr := script.Shared(dir)
	if loadErr != nil {
		// A corrupt script must not stop trading: log and continue with
		// whatever loaded; the failing name stays inactive.
		zap.L().Warn("script registry: some scripts failed to load", zap.Error(loadErr))
	}
	backend := scriptmcp.NewBackend(store, reg)
	sh := &scriptShared{dir: dir, store: store, reg: reg, backend: backend}

	strat.SetScriptSource(strat.NewScriptRegistrySource(reg))
	strat.SetScriptNotifier(scriptStratNotifier)
	goods.SetScriptFilterHost(scriptFilterHost{reg: reg})

	scriptSharedV = sh
	return sh, nil
}

// scriptReadProviders returns read-only providers over the installed runtime
// (empty providers when none is installed yet).
func scriptReadProviders(asOfMS int64) script.Providers {
	scriptDeps.RLock()
	deps := scriptDeps.deps
	scriptDeps.RUnlock()
	if deps == nil {
		return script.Providers{}
	}
	dr := hosts.NewDataReader(hosts.DataDeps{Runtime: deps.DataDeps()}, hosts.DataOptions{})
	return script.Providers{Data: dr}
}

// startScriptHost wires one live runtime: shared store, read providers and the
// signal runner. It must run BEFORE trader.StartWebAPI so the MCP registry sees
// the script environment. Returns a plain error (no typed nil).
func startScriptHost(trader *live.CryptoTrader) error {
	deps := trader.RuntimeDependencies()
	if deps == nil || deps.Config == nil || deps.Config.DataDir == "" {
		return nil // not runtime-bound (legacy path): scripts stay disabled
	}
	sh, err := installScriptHost(deps.Config.DataDir)
	if err != nil || sh == nil {
		return err
	}
	scriptmcp.SetLiveEnv(&scriptmcp.Env{
		Kind: "live", Store: sh.backend, Registry: sh.backend,
		Providers: func(context.Context) script.Providers { return scriptReadProviders(0) },
	})
	scriptDeps.Lock()
	scriptDeps.deps = deps
	scriptDeps.Unlock()
	if _, sErr := live.StartScriptSignal(trader, live.ScriptSignalOptions{Registry: sh.reg, Store: sh.store}); sErr != nil {
		return sErr
	}
	return nil
}

// scriptStratNotifier delivers ctx.notify of strategy-slot scripts through the
// runtime notification channels.
func scriptStratNotifier(_ context.Context, name string, job *strat.StratJob, n script.Notice) error {
	msg := map[string]interface{}{
		"type": rpc.MsgTypeScriptNotify, "script": name, "level": n.Level, "text": n.Message,
	}
	if job != nil {
		msg["account"] = job.Account
		msg["timeframe"] = job.TimeFrame
		if job.Symbol != nil {
			msg["symbol"] = job.Symbol.Symbol
		}
	}
	rpc.SendMsg(msg)
	return nil
}

// scriptFilterHost binds goods.ScriptFilter to the shared registry.
type scriptFilterHost struct{ reg *script.Registry }

func (h scriptFilterHost) Program(name string) (*script.Program, bool) {
	p := h.reg.Get(name)
	return p, p != nil
}

func (h scriptFilterHost) Providers(deps *goods.RuntimeDeps, timeMS int64) script.Providers {
	return scriptReadProviders(timeMS)
}
