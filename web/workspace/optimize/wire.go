package optimize

import (
	"context"
	"encoding/json"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/op"
)

// Wire shapes of the optimization routes and tools.
type (
	// TaskIn names one optimization task.
	TaskIn struct {
		ID int64 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
	}
	// OptionsOut lists the samplers and selection objectives.
	OptionsOut struct {
		Samplers []string `json:"samplers"`
		Pickers  []string `json:"pickers"`
	}
	// TrialIn names one trial of an optimization task.
	TrialIn struct {
		ID    int64  `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
		Trial string `json:"trial" query:"trial" validate:"required,len=12" jsonschema:"Trial ID"`
	}
	// RunIn queues an optimization; SourceTaskID names the backtest whose saved draft supplies the configuration.
	RunIn struct {
		Request
		SourceTaskID int64 `json:"source_task_id,omitempty" jsonschema:"Backtest or trial task whose saved draft supplies the configuration"`
	}
	// RunOut is the queued or cancelled task.
	RunOut struct {
		TaskID int64 `json:"task_id"`
	}
	// TrialDetailOut is the stored detail of one trial.
	TrialDetailOut struct {
		Data json.RawMessage `json:"data"`
	}
	// TrialsIn pages the trials of one task.
	TrialsIn struct {
		TaskID int64 `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
		op.PageIn
	}
	// TrialDetailIn names one trial for the MCP tool.
	TrialDetailIn struct {
		TaskID int64  `json:"task_id" query:"task_id" validate:"required,gt=0" jsonschema:"Optimization task ID"`
		Trial  string `json:"trial" query:"trial" validate:"required,len=12,alphanum" jsonschema:"12 character trial ID from get_optimize_trials"`
	}
)

// Options lists the samplers and selection objectives.
func Options(context.Context, struct{}) (OptionsOut, error) {
	return OptionsOut{Samplers: Samplers(), Pickers: opt.OptPickerNames()}, nil
}
