package backtest

import (
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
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

// btExtOps are the backtest batch, comparison and re-run operations of the web UI.
func (s *Handlers) btExtOps() []op.Op {
	return []op.Op{
		common.Bind(s, common.ReadMeta("get_download_task", "/download_task", "Read the status of one data download task"), s.getDownloadTask),
		common.Bind(s, common.ReadMeta("get_backtest_snapshot", "/backtest_snapshot", "Read the state and optionally the configuration snapshot of a backtest"), s.getBacktestSnapshot),
		common.Bind(s, common.WriteMeta("cancel_backtest", "/cancel_backtest", "Cancel a queued or running backtest", op.Run), s.handleCancelBacktest),
		common.Bind(s, common.WriteMeta("rerun_backtest_ui", "/rerun_backtest", "Queue a new backtest from a saved configuration snapshot", op.Run), s.handleRerunBacktest),
		common.Bind(s, common.WriteMeta("run_backtest_grid", "/run_backtest_grid", "Queue a parameter grid of backtests", op.Run), s.handleRunBacktestGrid),
		common.Bind(s, common.ReadMeta("get_backtest_batch_ui", "/backtest_batch", "Find the task IDs of a backtest batch"), s.getBacktestBatch),
		common.Bind(s, common.ReadMeta("compare_metrics", "/compare_metrics", "Compare the inputs and metrics of backtests"), s.getCompareMetrics),
	}
}
