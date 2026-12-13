// Package editor serves the developer Web source editor, strategy builds and script runs.
package editor

import (
	"sync"

	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/workspace/scriptrun"
)

// Handlers serves the editor domain over the shared core.
type Handlers struct {
	*common.Core
	data       *data.Handlers
	scriptRuns *scriptrun.Runner
	lazy       struct {
		mu     sync.Mutex
		script *scriptmcp.Env
	}
}

// New binds the editor domain; the script runner is created over the shared admission and task insertion.
func New(c *common.Core, d *data.Handlers) *Handlers {
	h := &Handlers{Core: c, data: d}
	h.scriptRuns = h.newScriptRunner()
	return h
}
