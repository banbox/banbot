// Package deploy serves the developer Web deployment domain: managed paper deployments, deployable package
// builds, the project setup wizard and the MCP connection tokens.
package deploy

import (
	"context"
	"sync"

	"github.com/banbox/banbot/config"

	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/dev/research"
	"github.com/banbox/banbot/web/op"
	wdeploy "github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/pkg"
)

// Handlers serves the deployment domain over the shared core and the research domains it reads.
type Handlers struct {
	*common.Core
	bt         *backtest.Handlers
	research   *research.Handlers
	editor     *editor.Handlers
	deployment wdeploy.Paper
	packages   pkg.Service
	lazy       struct {
		mu      sync.Mutex
		connect *connect.Service
	}
}

// New binds the deployment domain: the package builder, and the managed paper deployment over the base
// configuration and the paper check of the embedding binary.
func New(c *common.Core, bt *backtest.Handlers, res *research.Handlers, ed *editor.Handlers, base *config.Spec,
	inspect func(context.Context, *config.Spec, []string) []wdeploy.Check) *Handlers {
	h := &Handlers{Core: c, bt: bt, research: res, editor: ed}
	h.packages.Deps = h.packageDeps()
	h.deployment.Wire(base, inspect, h.DataDir, h.StrategyDir, h.deployResearchInput)
	return h
}

// Close stops the managed deployment runs.
func (s *Handlers) Close() { s.deployment.Runs.Close() }

// EnableManaged turns the managed paper deployment on (loopback + password protected servers only): it
// loads the run history of the data directory.
func (s *Handlers) EnableManaged() {
	s.deployment.Enable(func(msg string) { s.Logger().Warn(msg) })
}

// ManagedEnabled reports whether the managed deployment is on.
func (s *Handlers) ManagedEnabled() bool { return s.deployment.Enabled }

// ManagedReady reports whether managed deployments can be controlled from this server.
func (s *Handlers) ManagedReady() bool { return s.deployment.Ready() }

// Deployment is the managed paper deployment of the server.
func (s *Handlers) Deployment() *wdeploy.Paper { return &s.deployment }

// routeMeta describes a route of the setup and deploy operations; noMCP marks the ones without an MCP tool,
// writes are POSTs.
func routeMeta(name, path, summary string, level op.Level, noMCP bool) op.Meta {
	m := op.Meta{Name: name, Path: path, Summary: summary, Level: level, NoStore: true, NoMCP: noMCP, Idempotent: level == op.Read}
	if level != op.Read {
		m.Method = "POST"
	}
	return m
}
