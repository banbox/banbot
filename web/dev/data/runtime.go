package data

import (
	"context"

	"github.com/banbox/banbot/data"
	wdata "github.com/banbox/banbot/web/workspace/data"
	wstrategy "github.com/banbox/banbot/web/workspace/strategy"
	wsymbols "github.com/banbox/banbot/web/workspace/symbols"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

type (
	// DataToolsRunner owns maintenance execution outside the web package.
	DataToolsRunner = wdata.ToolRunner
	// DataToolsArgs is one data maintenance request.
	DataToolsArgs = wdata.ToolArgs
	// TaskCenterMaintenance is the task center view of an import or download.
	TaskCenterMaintenance = tasks.Maintenance
	SeriesRangesOut       = wsymbols.CoverageRanges
	SeriesRangeRow        = wsymbols.SeriesRangeRow
)

// AvailableStrategies lists the strategies of this executable.
func AvailableStrategies(ctx context.Context) ([]string, error) { return wstrategy.Available(ctx) }

// Handlers is the wdata.ToolHost of the data tools; Core supplies the rest of the host.
var _ wdata.ToolHost = (*Handlers)(nil)

func (s *Handlers) Runtime() *data.RuntimeDeps    { return s.Data }
func (s *Handlers) BaseContext() context.Context  { return s.Ctx }
func (s *Handlers) Scheduler() *sched.Scheduler   { return s.Sched }
func (s *Handlers) Stopping() bool                { return s.Stopped.Load() }
func (s *Handlers) Maintenance() wdata.ToolRunner { return s.maintenance }
func (s *Handlers) ReleaseMaintenance()           { s.Tools.EndTask(); s.Wg.Done() }
