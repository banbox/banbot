package backtest

import (
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/devapi"
)

type btSnapshotIn struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0"`
	Config bool  `json:"config,omitempty" query:"config" jsonschema:"Include the configuration snapshot"`
}

type btGridIn struct {
	Configs  map[string]string     `json:"configs" validate:"required"`
	Paths    []string              `json:"paths,omitempty"`
	Separate bool                  `json:"separate,omitempty"`
	Grid     map[string][]*float64 `json:"grid" validate:"required"`
}

type btGridOut struct {
	BatchID string  `json:"batchId"`
	IDs     []int64 `json:"ids"`
}

type btBatchIn struct {
	BatchID string `json:"batch_id" query:"batch_id" validate:"required"`
}

type btBatchOut struct {
	IDs []int64 `json:"ids"`
}

type btCompareIn struct {
	IDs string `json:"ids" query:"ids" validate:"required" jsonschema:"Comma separated backtest task IDs, 2 to 8"`
}

// BtExtOps are the backtest batch, comparison and re-run operations of the web UI.
// download is the data download status route that precedes the backtest routes.
func (s *Handlers) BtExtOps(download op.Op) []op.Op {
	return []op.Op{
		download,
		devapi.Bind(s, devapi.ReadMeta("get_backtest_snapshot", "/backtest_snapshot", "Read the state and optionally the configuration snapshot of a backtest"), s.getBacktestSnapshot),
		devapi.Bind(s, devapi.WriteMeta("cancel_backtest", "/cancel_backtest", "Cancel a queued or running backtest", op.Run), s.handleCancelBacktest),
		devapi.Bind(s, devapi.WriteMeta("rerun_backtest_ui", "/rerun_backtest", "Queue a new backtest from a saved configuration snapshot", op.Run), s.handleRerunBacktest),
		devapi.Bind(s, devapi.WriteMeta("run_backtest_grid", "/run_backtest_grid", "Queue a parameter grid of backtests", op.Run), s.handleRunBacktestGrid),
		devapi.Bind(s, devapi.ReadMeta("get_backtest_batch_ui", "/backtest_batch", "Find the task IDs of a backtest batch"), s.getBacktestBatch),
		devapi.Bind(s, devapi.ReadMeta("compare_metrics", "/compare_metrics", "Compare the inputs and metrics of backtests"), s.getCompareMetrics),
	}
}
