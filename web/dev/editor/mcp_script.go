package editor

import (
	"context"
	"path/filepath"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

func (s *Handlers) RegisterMCPScript(r *mcp.Registry) {
	scriptmcp.Register(r, s.scriptEnv)
}

// scriptEnv returns this server's file-backed script environment under
// <data dir>/scripts, built on first use. nil (tools report unavailable)
// without a data dir.
func (s *Handlers) scriptEnv() *scriptmcp.Env {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.script != nil {
		return s.lazy.script
	}
	dir := s.DataDir()
	if dir == "" {
		return nil
	}
	store, reg, _ := script.Shared(filepath.Join(dir, "scripts"))
	backend := scriptmcp.NewBackend(store, reg)
	env := &scriptmcp.Env{Kind: "dev", Store: backend, Registry: backend, DryRunEnv: true,
		TaskSubmitter: s.submitScriptTask}
	// Same providers as task runs: data reads, and a Querier that reports
	// orders/positions/balance as unavailable on research hosts.
	env.Providers = func(context.Context) script.Providers { return s.defaultScriptProviders(0) }
	s.lazy.script = env
	return env
}
