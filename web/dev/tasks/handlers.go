// Package tasks serves the developer Web task center: the unified task list, details and cancellation across
// backtests, optimizations, builds, script runs and data maintenance.
package tasks

import (
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/dev/editor"
)

// Handlers serves the task center over the shared core and the domains that own task kinds.
type Handlers struct {
	*common.Core
	data   *data.Handlers
	editor *editor.Handlers
}

// New binds the task center.
func New(c *common.Core, d *data.Handlers, e *editor.Handlers) *Handlers {
	return &Handlers{Core: c, data: d, editor: e}
}
