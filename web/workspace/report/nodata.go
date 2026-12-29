package report

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/banbox/banbot/config"
	optreport "github.com/banbox/banbot/opt/report"
	"github.com/banbox/banbot/orm/ormu"
)

// NoDataOf is the no-data fact of a finished backtest task, read from the bar count stored with it; nil when the run
// processed candles, did not finish, or records no bar count (unified and separate parents).
func NoDataOf(task *ormu.Task) *optreport.NoData {
	if task == nil || task.Mode != "backtest" || task.Status != ormu.BtStatusDone {
		return nil
	}
	var info struct {
		BarNum *float64 `json:"barNum"`
	}
	if json.Unmarshal([]byte(task.Info), &info) != nil || info.BarNum == nil || *info.BarNum != 0 {
		return nil
	}
	return NewNoData(task, task.StartAt, task.StopAt)
}

// NewNoData builds the no-data fact of task, naming the pairs and timeframes its configuration declares (the task
// row's labels when the stored configuration cannot be read).
func NewNoData(task *ormu.Task, startMS, endMS int64) *optreport.NoData {
	var pairs, frames []string
	if spec, _, err := config.ParseStored([]byte(task.Config), "task", config.EnvDisabled()); err == nil {
		u := spec.View()
		pairs, frames = append(pairs, u.Pairs...), append(frames, u.RunTimeframes...)
		for _, policy := range u.Policies {
			pairs, frames = append(pairs, policy.Pairs...), append(frames, policy.RunTimeframes...)
		}
	}
	if len(pairs) == 0 && !strings.HasPrefix(task.Pairs, "num_") && !strings.HasPrefix(task.Pairs, "top_") {
		pairs = strings.Split(task.Pairs, ",")
	}
	if len(frames) == 0 {
		frames = strings.Split(task.Periods, ",")
	}
	return optreport.NewNoData(startMS, endMS, pairs, frames)
}

// RunFacts are the plain sizes of a finished backtest, so that a near-empty run can be told from a full one.
type RunFacts struct {
	BarsProcessed *int64   `json:"bars_processed"` // null when the report records no bar count
	OrderNum      int64    `json:"order_num"`
	PeriodDays    *float64 `json:"period_days"`
}

// RunFactsOf reads the run facts of a finished backtest task; nil for any other task.
func RunFactsOf(task *ormu.Task) *RunFacts {
	if task == nil || task.Mode != "backtest" || task.Status != ormu.BtStatusDone {
		return nil
	}
	var info struct {
		BarNum *float64 `json:"barNum"`
	}
	_ = json.Unmarshal([]byte(task.Info), &info)
	facts := &RunFacts{OrderNum: task.OrderNum}
	if info.BarNum != nil {
		n := int64(*info.BarNum)
		facts.BarsProcessed = &n
	}
	if task.StopAt > task.StartAt && task.StartAt > 0 {
		days := math.Round(float64(task.StopAt-task.StartAt)/86_400_000*100) / 100
		facts.PeriodDays = &days
	}
	return facts
}

// AppendOutcome adds the run facts of a finished backtest to a task view and, when nothing was processed, no_data
// with its reason.
func AppendOutcome(task *ormu.Task, values map[string]any) {
	if facts := RunFactsOf(task); facts != nil {
		values["run_facts"] = facts
	}
	if noData := NoDataOf(task); noData != nil {
		values["no_data"], values["no_data_reason"] = true, noData
	}
}
