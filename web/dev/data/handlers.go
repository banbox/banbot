// Package data serves the developer Web data domain: symbols and series reads, downloads and maintenance
// tools, diagnostics and the command palette.
package data

import (
	"sync"

	ormSeries "github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/web/dev/common"
	wdata "github.com/banbox/banbot/web/workspace/data"
)

// Handlers serves the data domain over the shared core.
type Handlers struct {
	*common.Core
	maintenance DataToolsRunner
	// series is the repository series downloads write to; nil uses the runtime storage (tests inject a fake).
	series ormSeries.SeriesRepo
	lazy   struct {
		mu    sync.Mutex
		audit *wdata.AuditReader
	}
}

// New binds the data domain; maintenance runs the data tools (nil disables them).
func New(c *common.Core, maintenance DataToolsRunner) *Handlers {
	return &Handlers{Core: c, maintenance: maintenance}
}
