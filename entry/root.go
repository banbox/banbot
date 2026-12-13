package entry

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/script"
)

// Root is the process-level owner of one banbot run: the state that must be shared by every command, runtime
// and server of the process but by nothing outside it. The command line creates exactly one (cli.App) and hands
// it down through the command context and Process.Root; there is no package-level default, so independent
// Roots (tests, embedding hosts) share nothing:
//
//   - the kill switch every runtime of the process carries in its Env (a trip from any account stops every
//     Agent write of the Root);
//   - the registry of the runtime Processes it created, which signal handling and panic paths stop and join;
//   - the script store set and the script host wiring shared by the dev server, live runtimes, backtests and the
//     MCP tools (one registry per script directory, so an activation reaches every consumer);
//   - whether a command line owns the process display (log/banta display timezone fallback).
type Root struct {
	kill  *core.KillSwitch
	procs *runtime.ProcessSet
	// scripts holds the script store and registry of every script directory of this Root.
	scripts *script.SharedSet
	// scriptHost is the script wiring of the data directory the live runtimes installed last (scriptHostMu).
	scriptHostMu sync.Mutex
	scriptHost   *scriptShared
	ownsDisplay  atomic.Bool
}

// NewRoot creates a Root with an untripped kill switch and no processes.
func NewRoot() *Root {
	return &Root{kill: core.NewKillSwitch(), procs: runtime.NewProcessSet(), scripts: script.NewSharedSet()}
}

// KillSwitch is the kill switch shared by every runtime of the Root.
func (r *Root) KillSwitch() *core.KillSwitch { return r.kill }

// Scripts is the script store set shared by every host of the Root.
func (r *Root) Scripts() *script.SharedSet { return r.scripts }

// NewProcess creates a runtime Process that shares the Root's kill switch and is stopped by StopProcesses. A nil
// Root yields a stand-alone Process.
func (r *Root) NewProcess() *runtime.Process {
	if r == nil {
		return runtime.NewProcess()
	}
	return runtime.NewProcess(runtime.WithKillSwitch(r.kill), runtime.WithProcessSet(r.procs))
}

// OwnProcessDisplay marks the process as owned by a command-line run: the display timezone of every loaded
// configuration then becomes the process-wide fallback of library diagnostics. Only cli.App.RunCmd calls it.
func (r *Root) OwnProcessDisplay() { r.ownsDisplay.Store(true) }

// StopProcesses publishes cancellation to every runtime Process of the Root.
func (r *Root) StopProcesses() { r.procs.Stop() }

// StopAndWaitProcesses publishes cancellation and waits until every runtime Process of the Root has joined its
// runtimes. It is idempotent; signal handling and the command's exit paths call it.
func (r *Root) StopAndWaitProcesses() { r.procs.StopAndWait() }

type rootKey struct{}

// WithRoot returns a context carrying r; commands read it with RootFrom.
func WithRoot(ctx context.Context, r *Root) context.Context {
	return context.WithValue(ctx, rootKey{}, r)
}

// RootFrom returns the Root a command context carries (nil when none).
func RootFrom(ctx context.Context) *Root {
	if ctx == nil {
		return nil
	}
	r, _ := ctx.Value(rootKey{}).(*Root)
	return r
}

// root returns the Process's Root, creating a private one when the caller supplied none (tests, embedding
// hosts). It is called on the local copy at the first stage of a command, so every later stage of the run sees
// the same Root.
func (p *Process) root() *Root {
	if p.Root == nil {
		p.Root = NewRoot()
	}
	return p.Root
}
