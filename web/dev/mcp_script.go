package dev

import (
	"context"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

var devScriptEnvs sync.Map // *DevServer -> *scriptmcp.Env

func (s *DevServer) registerMCPScript(r *mcp.Registry) {
	scriptmcp.Register(r, s.scriptEnv)
}

// scriptEnv returns the host-installed environment, or a file-backed default
// under <data dir>/scripts. nil (tools report unavailable) without a data dir.
func (s *DevServer) scriptEnv() *scriptmcp.Env {
	if env := scriptmcp.DevEnv(); env != nil {
		return env
	}
	if cached, ok := devScriptEnvs.Load(s); ok {
		return cached.(*scriptmcp.Env)
	}
	dir := s.DataDir()
	if dir == "" {
		return nil
	}
	store, reg, _ := script.Shared(filepath.Join(dir, "scripts"))
	backend := scriptmcp.NewBackend(store, reg)
	env := &scriptmcp.Env{Kind: "dev", Store: backend, Registry: backend, DryRunEnv: true}
	// Same providers as task runs: data reads, and a Querier that reports
	// orders/positions/balance as unavailable on research hosts.
	env.Providers = func(context.Context) script.Providers { return s.defaultScriptProviders(0) }
	actual, _ := devScriptEnvs.LoadOrStore(s, env)
	return actual.(*scriptmcp.Env)
}
